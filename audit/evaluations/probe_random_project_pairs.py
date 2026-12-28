import json
import logging
import os
import random
import tempfile
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context

from _harness import run
from psycopg.conninfo import conninfo_to_dict

from migretti.config import load_config, load_hooks

PAIRS = int(os.environ.get("AUDIT_PAIRS", "2000"))
CHOICES = {
    "MG_DATABASE_URL": ["", "postgresql://u@h1/d1", "postgresql://u@h2/d1", "postgresql://u@h1:5432/d1", "postgresql://u@h1/${V1}", "${V2}", "postgresql://u@h1/${V3:-d9}"],
    "MG_ENV": ["", "dev", "production", "default"],
    "MG_LOCK_ID": ["5", "6"],
    "MG_DB_PORT": ["5432", "2222"],
    "PGPORT": ["5432", "2222"],
    "PG_POOL_SIZE": ["5", "9"],
    "PYTHON_DOTENV_DISABLED": ["", "0", "0", "1"],
}
OTHER_VARIABLES = ["MG_DB_HOST", "MG_DB_NAME", "MG_DB_USER", "PGHOST", "PGDATABASE", "V1", "V2", "V3"]
REFERENCES = ["${V1}", "${V2}", "${MG_DATABASE_URL}", "${MG_ENV}", "${MG_DB_HOST}", "${PGDATABASE}", "${PGPORT}"]
LIBPQ = {"host": "PGHOST", "dbname": "PGDATABASE", "port": "PGPORT", "user": "PGUSER"}


def variables(r, most):
    names = r.sample([*CHOICES, *OTHER_VARIABLES], r.randint(0, most))
    if names and r.random() < 0.15:
        names.append(r.choice(names))
    return [(n, r.choice(CHOICES.get(n, ["", "h1", "h2", "d1", "d2", "${V3}"]))) for n in names]


def level(r):
    result = {}
    if r.random() < 0.55:
        keys = [k for k in ("host", "dbname", "user", "password", "port") if r.random() < 0.4]
        section = {k: r.choice(["h1", "h2", "d1", "d2", "${V1}", "${V2}", "${MG_DB_HOST}", "${PGDATABASE}"]) for k in keys}
        if "port" in section:
            section["port"] = r.choice(["5432", "2222", "${V3}"])
        if r.random() < 0.25:
            section["conninfo"] = r.choice(["postgresql://u@h1/d1", "postgresql://u@h2/d2", "${V1}", "postgresql://u@h1/${V2}", "${MG_DATABASE_URL}"])
        result["database"] = section
    if r.random() < 0.2:
        result["history_schema"] = r.choice(["one", "two", "${V1}"])
    if r.random() < 0.15:
        result["lock_id"] = r.choice([5, 7, "${MG_LOCK_ID}"])
    if r.random() < 0.3:
        result["hooks"] = {"pre_apply": r.choice(["echo one", "echo two", "", f"echo {r.choice(REFERENCES)}"])}
    return result


def hooks(profile):
    try:
        return {name: str(hook) for name, hook in load_hooks(profile).items()}
    except RuntimeError as e:
        return str(e)


def describe(profile):
    try:
        config = load_config(profile)
        database = config["database"]
        if database.get("conninfo"):
            database = conninfo_to_dict(database["conninfo"])
    except Exception as e:
        return {"error": str(e)}
    if not database:
        return {"error": "no database"}
    name = profile or os.environ.get("MG_ENV") or ""
    target = {k: str(database.get(k) or os.environ.get(v) or "") for k, v in LIBPQ.items()}
    return {
        "named": bool(target["host"] or target["dbname"]),
        "target": {**target, "port": target["port"] or "5432", "dbname": target["dbname"] or target["user"]},
        "history": config.get("history_schema"),
        "production": name == "production",
        "hooks": hooks(profile),
    }


def evaluate(connection, environ, steps):
    logging.disable(logging.CRITICAL)
    os.environ.clear()
    os.environ.update(environ)
    for directory, profile in steps:
        os.chdir(directory)
        result = describe(profile)
    connection.send((result, dict(os.environ)))


def in_new_process(environ, *steps):
    context = get_context("fork")
    reader, writer = context.Pipe(False)
    process = context.Process(target=evaluate, args=(writer, environ, steps))
    process.start()
    writer.close()
    result = reader.recv()
    process.join()
    return result


def compare(seed):
    r = random.Random(seed)
    with tempfile.TemporaryDirectory(prefix="mgpair_") as root:
        layout = r.choice([("a", "b"), ("a", "b"), ("a", "a/b"), ("a/b", "a")])
        for name in dict.fromkeys([layout[0].split("/")[0], layout[1].split("/")[0]]):
            os.makedirs(f"{root}/{name}/.git")
        for name, most in zip(layout, (5, 3)):
            os.makedirs(f"{root}/{name}", exist_ok=True)
            with open(f"{root}/{name}/.env", "w", encoding="utf-8") as f:
                f.writelines(f"{k}={v}\n" for k, v in variables(r, most))
            project = level(r)
            if r.random() < 0.6:
                project["envs"] = {n: level(r) for n in ("dev", "production", "default") if r.random() < 0.75}
            with open(f"{root}/{name}/mg.yaml", "w", encoding="utf-8") as f:
                json.dump(project, f)
        environ = {k: v for k, v in variables(r, 2) if "$" not in v} if r.random() < 0.4 else {}
        first, second = (f"{root}/{layout[0]}", None), (f"{root}/{layout[1]}", r.choice([None, None, None, "production"]))

        alone, own = in_new_process(environ, second)
        together = in_new_process(environ, first, second)[0]
        unchecked = in_new_process(in_new_process(environ, first)[1], second)[0]

    if "target" not in alone:
        production = (second[1] or own.get("MG_ENV")) == "production"
        if production and not together.get("production", True):
            return f"other target, seed {seed}: no question for production"
        return "no database of its own"
    named = alone["named"]

    def same(result):
        if result.get("target") != alone["target"]:
            return False
        fails_alone = isinstance(alone["hooks"], str) and not isinstance(result["hooks"], str)
        return (
            (fails_alone or result["hooks"] == alone["hooks"])
            and result["history"] == alone["history"]
            and (result["production"] or not alone["production"])
        )

    stop = "was loaded from" in str(together.get("error", together.get("hooks")))
    if stop and "target" in unchecked and isinstance(alone["hooks"], str) and same(unchecked):
        return "stop, the hook cannot run in a new process"
    if stop:
        return f"stop without need, seed {seed}" if same(unchecked) else "stop"
    if "error" in together:
        return "other error"
    if same(together):
        return "same target"
    return f"other target, seed {seed}" if named else "no database of its own"


def check(p, expect):
    with ProcessPoolExecutor(8, mp_context=get_context("fork")) as pool:
        results = Counter(pool.map(compare, range(PAIRS), chunksize=50))
    wrong = [r for r in results if "seed" in r]
    print(f"       {dict((k, v) for k, v in results.items() if 'seed' not in k)}")
    expect("the comparison reaches stops and equal targets", results["stop"] > 50 and results["same target"] > 50, results)
    expect("no project works in another place than in a process of its own", not any("other target" in r for r in wrong), wrong[:20])
    expect("no project stops although its target is the same", not any("without need" in r for r in wrong), wrong[:20])


run("A second project works where a new process would work, or stops", check)
