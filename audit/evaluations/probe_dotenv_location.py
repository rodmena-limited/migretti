import os
import shutil
import subprocess
import tempfile

from _harness import MG, project, run


def check(p, expect):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MG_")}

    def execute(*command, cwd=None, **more):
        return subprocess.run(
            command,
            cwd=cwd or p.root,
            env={**env, **more},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )

    p.migration("0001_a.sql", "CREATE TABLE a (id int);")
    p.write(".env", f"MG_DATABASE_URL={p.url}\n")
    r = execute(MG, "apply")
    expect("the project's own .env is used", p.relation("a") == "a", r)

    p.write(".env", f"MG_DATABASE_URL={p.url}\nMG_ENV=prod\n")
    p.write("mg.yaml", "envs:\n  prod:\n    database:\n      host: unused\n")
    p.migration("0002_g.sql", "CREATE TABLE guarded (id int);")
    r = execute(MG, "apply")
    expect(
        "MG_ENV=prod from .env asks for confirmation",
        r.returncode != 0 and "yes/no" in r.stdout and not p.relation("guarded"),
        r,
    )
    for name in ("mg.yaml", ".env", "migrations/0002_g.sql"):
        os.remove(p.path(name))

    p.write("repo/.git/HEAD", "ref: refs/heads/main\n")
    p.write("repo/.env", f"MG_DATABASE_URL={p.url}\n")
    p.write("repo/backend/.env", "UNRELATED=1\n")
    p.write("repo/backend/migrations/0003_c.sql", "-- migrate: up\nCREATE TABLE c (id int);\n")
    r = execute(MG, "apply", cwd=p.path("repo/backend"))
    expect("a .env at the repository root serves a subdirectory", p.relation("c") == "c", r)
    p.write(".env", "MG_DATABASE_URL=postgresql://outside.invalid/x\n")
    os.remove(p.path("repo/.env"))
    r = execute(MG, "status", cwd=p.path("repo/backend"))
    expect(
        "a .env outside the repository is not used",
        r.returncode != 0 and "outside.invalid" not in r.stdout,
        r,
    )
    os.remove(p.path(".env"))
    p.query("DROP TABLE _migrations, _migrations_log, a, c")

    python = os.path.join(os.path.dirname(os.path.realpath(MG)), "python")
    where = subprocess.run(
        [python, "-c", "import migretti, os; print(os.path.dirname(migretti.__file__))"],
        cwd=tempfile.gettempdir(),
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    ).stdout.strip()
    with project() as other, tempfile.TemporaryDirectory() as installed:
        lib = os.path.join(installed, "lib")
        shutil.copytree(where, os.path.join(lib, "migretti"))
        with open(os.path.join(installed, ".env"), "w", encoding="utf-8") as f:
            f.write(f"MG_DATABASE_URL={other.url}\n")
        p.migration("0002_b.sql", "CREATE TABLE b (id int);")
        r = execute(python, "-m", "migretti", "apply", PYTHONPATH=lib)
        expect(
            "a .env above the installed package is not used",
            other.relation("a") is None,
            r,
        )
        expect("a warning names the file that is no longer read", installed in r.stdout, r)


run("Only the .env file of the current project selects the database", check)
