import os
import signal
import subprocess
import time

from _harness import MG, run

PROFILE = "envs:\n  prod:\n    database:\n      host: unused\n"


def check(p, expect):
    p.write("mg.yaml", PROFILE)
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.migration("0002_b.sql", "CREATE TABLE b (id int);", "DROP TABLE b;")

    def start(*args):
        return subprocess.Popen(
            [MG, *args],
            cwd=p.root,
            env=p.environ(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def finish(process, seconds):
        try:
            process.wait(timeout=seconds)
        except subprocess.TimeoutExpired:
            process.send_signal(signal.SIGKILL)
            return None, process.stdout.read()
        return process.returncode, process.stdout.read()

    began = time.monotonic()
    silent = start("apply", "--env", "prod")

    r = p.mg("apply", "--env", "prod", stdin="")
    expect(
        "an input without an answer stops the command",
        r.returncode == 1 and "--yes" in r.stdout,
        r,
    )
    r = p.mg("apply", "--env", "prod", stdin="no\n")
    expect(
        "the answer no stops the command", r.returncode == 1 and not p.relation("a"), r
    )

    late = start("up", "--env", "prod")
    time.sleep(2)
    late.stdin.write("ye")
    late.stdin.flush()
    time.sleep(1)
    late.stdin.write("s\n")
    late.stdin.flush()
    code, output = finish(late, 20)
    expect(
        "an answer that arrives late and in parts is used",
        code == 0 and p.relation("a") == "a",
        output,
    )

    r = p.mg("apply", "--env", "prod", stdin="yes\n")
    expect(
        "a piped yes runs the command", r.returncode == 0 and p.relation("b") == "b", r
    )

    both = start("rollback", "2", "--env", "prod")
    both.stdin.write("yes\nyes\n")
    both.stdin.flush()
    code, output = finish(both, 20)
    expect(
        "two piped answers reach two questions while the input stays open",
        code == 0 and not p.relation("a"),
        output,
    )

    r = subprocess.run(
        f'"{MG}" apply --env prod <&-',
        shell=True,
        cwd=p.root,
        env=p.environ(),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
        timeout=30,
    )
    expect(
        "a closed input is reported with the option --yes",
        r.returncode == 1 and "--yes" in r.stdout,
        r,
    )

    r = p.mg(
        "apply", "--env", "prod", stdin="yes\n", env={"PYTHONIOENCODING": "latin-1"}
    )
    expect(
        "the question works with an output that is not UTF-8",
        r.returncode == 0 and p.relation("a") == "a",
        r,
    )
    p.mg("rollback", "2", "--yes", "--env", "prod")

    code, output = finish(silent, 75 - (time.monotonic() - began))
    seconds = time.monotonic() - began
    expect(
        "an open input without an answer ends after about 60 seconds",
        code == 1 and "--yes" in output and 55 < seconds < 75,
        f"exit={code} after {seconds:.0f} s\n{output}",
    )
    expect(
        "nothing ran in that command",
        p.query("SELECT count(*) FROM _migrations") == [(0,)],
    )


if os.name != "posix":
    print("SKIP this probe needs a POSIX system")
    raise SystemExit(3)
run("A confirmation never waits without a limit when there is no terminal", check)
