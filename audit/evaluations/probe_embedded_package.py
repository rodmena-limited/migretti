import os
import shutil
import subprocess
import sys
import tempfile

from _harness import MG, run

WRAPPER = """import os, sys
from migretti.__main__ import main

for name in ("MG_ENV", "MG_LOCK_ID"):
    os.environ.pop(name, None)
os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.argv = ["mg"] + sys.argv[1:]
main()
"""


def check(p, expect):
    python = os.path.join(os.path.dirname(os.path.realpath(MG)), "python")
    if not os.path.exists(python):
        python = sys.executable
    where = subprocess.run(
        [python, "-c", "import migretti, os; print(os.path.dirname(migretti.__file__))"],
        cwd=tempfile.gettempdir(),
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    ).stdout.strip()
    packages = "shop/.venv/lib/python3/site-packages"
    shutil.copytree(where, p.path(packages, "migretti"))
    p.write(f"{packages}/guest/__init__.py", "")
    p.write(f"{packages}/guest/migrate.py", WRAPPER)
    p.write(
        f"{packages}/guest/migrations/0001_a.sql",
        "-- migrate: up\nCREATE TABLE a (id int);\n-- migrate: down\nDROP TABLE a;\n",
    )
    p.write("shop/.env", "MG_ENV=prod\nMG_LOCK_ID=none\n")
    path = {"PYTHONPATH": p.path(packages)}
    for start in ("shop", "migrations"):
        r = p.run_with(python, "-m", "guest.migrate", "status", cwd=p.path(start), env=path)
        expect(f"started from {start}: status works", r.returncode == 0, r)
    r = p.run_with(python, "-m", "guest.migrate", "apply", cwd=p.path("shop"), env=path)
    expect("apply works", r.returncode == 0 and p.relation("a") == "a", r)
    declared = {**path, "MG_ENV": "default", "MG_LOCK_ID": "7"}
    r = p.run_with(python, "-m", "migretti", "verify", cwd=p.path(packages, "guest"), env=declared)
    expect("no warning about variables that are set", ".env" not in r.stdout, r)
    p.write("shop/migrations/0002_b.sql", "-- migrate: up\nSELECT 1;\n")
    r = p.run_with(python, "-m", "migretti", "verify", cwd=p.path("shop"), env=path)
    expect(
        "control: the .env of the project is read in the project",
        r.returncode == 1 and "'prod' is not defined" in r.stdout,
        r,
    )


run("A package that wraps migretti does not get the .env of the project around it", check)
