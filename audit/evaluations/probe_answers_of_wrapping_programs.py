import subprocess
import sys

from _harness import run

BUFFERED = """
import sys
name = input("Environment? ")
sys.argv = ["mg", "apply", "--env", name]
from migretti.__main__ import main
main()
"""
REPLACED = """
import builtins, sys
asked = []
def answer(prompt=""):
    asked.append(prompt)
    return "yes"
builtins.input = answer
sys.argv = ["mg", "apply", "--env", "prod"]
from migretti.__main__ import main
try:
    main()
finally:
    print("asked", len(asked))
"""
SLOW = """
import builtins, sys, time
def answer(prompt=""):
    time.sleep(2)
    return "yes"
builtins.input = answer
sys.argv = ["mg", "apply", "--env", "prod"]
import migretti.safety
migretti.safety.ANSWER_TIMEOUT_SECONDS = 1
from migretti.__main__ import main
main()
"""
TIMER = """
import signal, sys
signal.signal(signal.SIGALRM, lambda *a: print("timer of the program"))
signal.setitimer(signal.ITIMER_REAL, 1.5)
sys.argv = ["mg", "apply", "--env", "prod"]
from migretti.__main__ import main
main()
import time
time.sleep(2)
"""


def check(p, expect):
    p.write("mg.yaml", "envs:\n  prod: {}\n")

    def python(code, stdin):
        return subprocess.run(
            [sys.executable, "-c", code],
            cwd=p.root,
            env=p.environ(),
            input=stdin,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            timeout=30,
        )

    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    r = python(BUFFERED, "prod\nyes\n")
    expect(
        "an answer that the program has read ahead is used",
        r.returncode == 0 and p.relation("a") == "a",
        r,
    )
    p.migration("0002_b.sql", "CREATE TABLE b (id int);", "DROP TABLE b;")
    r = python(REPLACED, "")
    expect(
        "a replaced input function gets the question",
        r.returncode == 0 and "asked 1" in r.stdout and p.relation("b") == "b",
        r,
    )
    p.migration("0003_d.sql", "CREATE TABLE d (id int);", "DROP TABLE d;")
    r = python(SLOW, "")
    expect("the time limit does not apply to a replaced input function", r.returncode == 0 and p.relation("d") == "d", r)
    p.migration("0004_c.sql", "CREATE TABLE c (id int);", "DROP TABLE c;")
    r = python(TIMER, "yes\n")
    expect(
        "a timer of the program still fires",
        r.returncode == 0 and "timer of the program" in r.stdout and p.relation("c") == "c",
        r,
    )


run("The question for production reaches the input of a wrapping program", check)
