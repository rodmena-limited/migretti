from _harness import run

URLS = (
    "postgresql://u:Topsecret@127.0.0.1:1/db",
    "postgresql://u:Top/secret@127.0.0.1:1/db",
    "postgresql://u:Top%zzsecret@127.0.0.1:1/db",
    "postgresql://u:Top?secret@127.0.0.1:1/db",
    "postgresql://u:Top@secret@127.0.0.1:1/db",
    "postgresql://u:Top#secret@127.0.0.1:1/db",
    "postgresql://u:Top:secret@127.0.0.1:1/db",
    "postgresql://u:[Topsecret@127.0.0.1:1/db",
    "host=127.0.0.1 port=1 password=Top secret",
    "host=127.0.0.1 port=1 password='Topsecret",
)


def check(p, expect):
    p.migration("0001_a.sql", "SELECT 1;")
    for url in URLS:
        r = p.mg("apply", url=url)
        text = r.stdout.replace("INFO", "")
        expect(f"{url}", r.returncode == 1 and "Top" not in text and "secret" not in text, r)


run("Connection errors never contain any part of the password", check)
