import glob
import os
import stat

from _harness import run


def check(p, expect):
    old = os.umask(0o022)
    try:
        r = p.mg("create", "first")
        path = glob.glob(p.path("migrations", "*.sql"))[0]
        mode = stat.S_IMODE(os.stat(path).st_mode)
        expect("a new migration follows the umask", mode == 0o644, f"{mode:o}\n{r.stdout}")
    finally:
        os.umask(old)


run("Created migration files can be read by the deployment user", check)
