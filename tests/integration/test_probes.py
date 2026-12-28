import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

PROBES = Path(__file__).resolve().parents[2] / "audit" / "evaluations"
DB_URL = os.environ.get(
    "MIGRETTI_TEST_DB_URL",
    "postgresql://postgres:postgres@localhost:5432/migretti_test",
)
MG = shutil.which("mg", path=str(Path(sys.executable).parent))


@pytest.mark.parametrize("probe", sorted(p.name for p in PROBES.glob("probe_*.py")))
def test_probe(probe):
    assert MG, "the mg command is not installed next to the Python interpreter"
    result = subprocess.run(
        [sys.executable, probe],
        cwd=PROBES,
        env={**os.environ, "AUDIT_DB_URL": DB_URL, "MG_BIN": MG},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
        timeout=300,
    )
    if result.returncode == 3:
        pytest.skip(result.stdout.strip())
    assert result.returncode == 0, result.stdout
