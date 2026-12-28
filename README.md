# MIGRETTI

Migretti applies schema migrations to PostgreSQL databases. You write each migration as a SQL file with an `up` and a `down` part. Migretti runs the files in order and records in the database which ones have been applied.

## 1. INSTALLATION

To install Migretti, use pip:

```bash
pip install migretti
```

Migretti needs Python 3.8 or later and depends on `psycopg` 3.2 or later, `pyyaml` and `python-dotenv`. It installs plain `psycopg` without extras, which loads the PostgreSQL client library `libpq` from your system. On Debian and Ubuntu that is the package `libpq5`.

If you upgrade from an earlier release, read [Upgrading to 0.11](#7-upgrading-to-011) first.

## 2. GETTING STARTED

Initialize a new migration project in your repository root:

```bash
mg init
```

This command creates a `migrations/` directory and a `mg.yaml` configuration file.

## 3. CONFIGURATION

Configuration is managed via the `mg.yaml` file. The tool also supports environment variable overrides and interpolation.

Example `mg.yaml`:

```yaml
database:
  host: localhost
  port: 5432
  user: postgres
  password: ${DB_PASSWORD}
  dbname: my_database

lock_id: 894321

envs:
  production:
    database:
      host: db.prod.example.com
      dbname: prod_db
    lock_id: 999999

hooks:
  pre_apply: echo "Backup starting..."
  post_apply: echo "Migration complete."
```

**Environment variables:**

| Variable | Effect |
|---|---|
| `MG_DATABASE_URL` | Replaces the whole `database` section, for example `postgresql://user:pass@host/db`. It wins over `--env`, and Migretti logs a warning when it overrides a profile you asked for. |
| `MG_DB_HOST`, `MG_DB_PORT`, `MG_DB_USER`, `MG_DB_PASSWORD`, `MG_DB_NAME` | Replace single connection settings. |
| `MG_ENV` | Selects the environment profile. |
| `MG_LOCK_ID` | Replaces `lock_id`, the number of the advisory lock. |

With `MG_DATABASE_URL` set you do not need an `mg.yaml` at all. Percent-encode special characters such as `@`, `/`, `#` or `?` in the password of a URL.

Migretti also reads `.env` files, from the current directory up to the root of the Git repository. Variables that are already set win, then the nearest file. Outside a Git repository the search goes up to the root of the file system. When Migretti runs inside `site-packages` or `dist-packages`, the search ends there. With `PYTHON_DOTENV_DISABLED=1` and python-dotenv 1.2.0 or later, Migretti reads no `.env` file.

If a `.env` file cannot be read, for example because it belongs to another user, the file may name another database. Migretti then continues with a warning only if the environment names the database. This is the case if one of these is set, in the environment or in a nearer `.env` file:

- `MG_DATABASE_URL`
- `MG_DB_HOST` and `MG_DB_NAME`, if the `database` section of `mg.yaml` has no `conninfo`
- the variables that `conninfo`, `host` or `dbname` in `mg.yaml` refer to

In all other cases, also if `mg.yaml` contains a fixed connection string, Migretti stops and names the file. It also stops if neither `--env` nor `MG_ENV` is given and the file may select a profile with another target. Such a profile has another `history_schema` or another database than the one in use.

A `.env` file can be a named pipe, as some password managers create it. Migretti reads it once and waits up to 10 seconds for its content. A pipe that delivers no data counts as a file that cannot be read.

If `--env` or `MG_ENV` names a profile that is missing under `envs:`, Migretti stops with an error.

The `database` section of a profile replaces the top-level one completely. Repeat every key that the profile needs, for example `options` or `sslmode`. Migretti logs a warning that names the keys it no longer uses.

In `mg.yaml`, `${VAR}` inserts the value of an environment variable exactly as it is, including characters that have a meaning in YAML. Migretti stops if a variable of the selected profile is not set. A bare `$` stays as it is, and `$${VAR}` gives the literal text `${VAR}`. The shell form `${VAR:-default}` is not supported and stays as text.

`lock_id` must be an integer that fits into 64 bits, and all runners of one database must use the same number.

Global flags (`--env`, `--json-log`, `--verbose`) may be placed before or after the subcommand: `mg --env prod apply` and `mg apply --env prod` are equivalent.

## 4. MIGRATION WORKFLOW

### 4.1. Creating Migrations

Generate a new migration script:

```bash
mg create add_users_table
```

This creates a file in `migrations/` with a unique ULID prefix. Edit the file to define the schema changes:

```sql
-- migration: Add Users Table
-- id: 01H...

-- migrate: up
CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT);

-- migrate: down
DROP TABLE users;
```

### 4.2. Applying Migrations

Apply all pending migrations:

```bash
mg apply
```

To apply only the next pending migration:

```bash
mg up
```

Each migration runs in its own transaction, together with its row in the history. Migretti commits it before it logs "Applied" and starts the next one.

Because Migretti controls that transaction, it refuses a migration that contains `COMMIT`, `ROLLBACK` or `PREPARE TRANSACTION`. One `BEGIN` and one `COMMIT` around the whole section are accepted. Savepoints work: `SAVEPOINT`, `RELEASE SAVEPOINT` and `ROLLBACK TO SAVEPOINT`.

After each migration Migretti resets the role and all settings of the session. A `SET search_path` or `SET ROLE` in one file has no effect on the next file. Roles and settings from the connection string stay in force, also behind a pooler in session mode, which applies them with `SET`. Parameters of your own with a dot in the name, such as `app.tenant`, are lost after the first migration if a pooler sets them.

The file may contain only the marker lines `-- migrate: up`, `-- migrate: down` and `-- migrate: no-transaction`. If a marker is misspelled, if it appears again after a section with SQL, or if SQL stands before the first marker, `mg apply` refuses the file before it changes anything.

If a pending migration sorts before an already-applied one (typically after merging a branch), `mg apply` stops and lists it. Review the ordering, then re-run with `--allow-out-of-order` to apply anyway.

### 4.3. Rolling Back

Rollback the last applied migration:

```bash
mg down
```

Rollback multiple steps:

```bash
mg rollback 3
```

The step count must be a positive integer. If you roll back more than one migration, Migretti asks for confirmation unless you pass `--yes`. It lists the migrations before it starts.

If a `down` section has no SQL, Migretti refuses the rollback, because it would delete the history of the migration and leave its schema changes in place. Pass `--allow-missing-down` to do it anyway.

A rollback runs the `down` SQL that is in the file now. If the file has changed since it was applied, Migretti logs a warning.

### 4.4. Status and Verification

View the status of all migrations:

```bash
mg status
mg list
```

Migrations that are in the history but have no file are listed as well.

In a deployment script, use the exit status of `mg status --check`:

| Status | Meaning |
|---|---|
| 0 | Every file is applied, and no migration is unfinished. |
| 3 | At least one migration is pending. |
| 4 | At least one migration failed or was interrupted. |
| 1 | The state could not be read. |

The line `Pending: 0` alone does not mean that a deployment may go on, because an unfinished migration is counted on a line of its own.

Check that the files of applied migrations have not changed:

```bash
mg verify
```

The command exits with status 1 if a file has changed or is missing. If it finds no history, it logs a warning that nothing was compared and exits with status 0. If you changed a file on purpose, for example a comment, record its new checksum with `mg fix <id> --applied`.

## 5. ADVANCED FEATURES

### 5.1. Non-Transactional Migrations

Certain operations, such as `CREATE INDEX CONCURRENTLY`, cannot run inside a transaction block. Use the `-- migrate: no-transaction` directive in your SQL file.

```sql
-- migrate: no-transaction
-- migrate: up
CREATE INDEX CONCURRENTLY idx_users ON users(name);
```

PostgreSQL cannot undo such a migration as a whole. Migretti therefore records the status `running` before the first statement and `applied` after the last one. If a statement fails, the status is `failed`. If the process is killed, the status stays `running`. Rollbacks of these migrations use the status `rolling_back`.

As long as a migration has one of these three statuses, `apply` and `rollback` stop and name it. Bring the database into a known state by hand, then correct the record:

```bash
mg fix <id> --applied   # the change is now completely in place
mg fix <id> --remove    # the change is completely undone, so it is pending again
```

Both actions are recorded in `_migrations_log`. They also work on a migration that is already applied, and Migretti then logs a warning.

### 5.2. Dry Run

Check the pending migrations without keeping their changes:

```bash
mg apply --dry-run
```

Migretti runs all pending migrations in order in one transaction and rolls it back. A migration can therefore use what an earlier one created. Deferred constraints are checked too, and hooks do not run.

Non-transactional migrations are printed and skipped. A later migration that depends on a skipped one fails in the dry run, and the error message names the skipped migrations.

**This is not a read-only operation.** The SQL really runs, and its locks are held until the last migration has been checked. Sequences keep the values they advanced to. For these reasons Migretti asks for confirmation in production here too.

### 5.3. Data Seeding

Manage data seeding scripts in the `seeds/` directory.

Create a seed file:

```bash
mg seed create initial_data
```

Run all seeds:

```bash
mg seed
```

Each seed file runs in its own transaction while Migretti holds the migration lock. The history does not record seeds. `mg seed` runs all of them again, and each file must cope with rows that already exist.

### 5.4. Hooks

Define shell commands to run before or after operations in `mg.yaml`:

```yaml
hooks:
  pre_apply: ./scripts/backup_db.sh
  post_rollback: ./scripts/notify_team.sh
```

Supported hooks: `pre_apply`, `post_apply`, `pre_rollback`, `post_rollback`. Migretti stops if `mg.yaml` contains another name.

A profile under `envs:` can have its own `hooks` section. Its hooks replace the ones with the same name at the top level.

If a hook fails, the command stops. A `post_apply` hook runs only when at least one migration was applied. In the log Migretti shows the command as it is written in `mg.yaml`, with `${VAR}` in place of the value.

### 5.5. Migration Squashing

Combine all pending migrations into one file:

```bash
mg squash release_v1
```

Migretti keeps the original files in `migrations/.squash_backup`. It refuses to squash non-transactional migrations. If a migration has no down SQL, pass `--allow-missing-down` to squash it anyway.

### 5.6. Production Safety

For environments named `prod`, `production` or `live`, Migretti asks for confirmation before `apply`, `up`, `rollback`, `down`, `fix`, `seed` and dry runs. Pass `--yes` to skip the question, and always do so in CI.

Without `--yes` Migretti reads the answer from the standard input. In a terminal it waits until you answer. Without a terminal it stops with an error if the input is empty or closed, or if no answer arrives within 60 seconds. The limit of 60 seconds does not exist on Windows, and not in a program that calls Migretti from another thread or uses the timer signal itself. In each of these cases, and if you answer "no", nothing runs and the exit status is 1.

Migretti recognises production only by the name of the environment. It does not look at the host or the database. If the connection comes from `MG_DATABASE_URL` and no environment is selected, `mg down` and `mg rollback 1` run without a question. To be asked, add a profile named `production` to `mg.yaml` and select it with `--env` or `MG_ENV`. The connection can still come from `MG_DATABASE_URL`.

### 5.7. Concurrency Control

A PostgreSQL advisory lock allows one Migretti process at a time per database. A second process waits, logs that it is waiting, and then continues with the state that the first one left. It waits without a limit. If your deployment needs one, run Migretti under `timeout`.

The lock belongs to the database session. Connect directly to PostgreSQL or through a pooler in session mode. Do not use transaction pooling, for example `pool_mode = transaction` in PgBouncer. The lock does not protect there: two processes can run at the same time, and others can wait forever.

With PostgreSQL 17 or older, do not put a `search_path` into the connection string of a PgBouncer. These servers do not report the setting, and in our test with PgBouncer 1.26 the second client with the same string got the default `search_path`. The next command then does not find the history. Set the `search_path` with `ALTER ROLE ... SET search_path`, or connect directly.

`status`, `list`, `head` and `verify` only read. They work with a read-only database user and do not wait for the lock.

### 5.8. History Tables

Migretti keeps its history in the tables `_migrations` and `_migrations_log`. By default they are in the first existing schema of the `search_path`, and the first command that writes creates them.

You can also name the schema in `mg.yaml`, which makes the location independent of the `search_path`:

```yaml
history_schema: public
```

The setting also works when the connection comes from `MG_DATABASE_URL`. There is no environment variable for it, because a variable would also reach other tools that run Migretti for their own tables.

Set it if several projects or tenants share a database, or if a migration creates a schema that comes first in the `search_path`. Otherwise Migretti would start a second, empty history in that schema and run your migrations again. To prevent this, it stops when it finds the history of your migrations in a later schema of the `search_path`, and the error names this setting. When the new schema is the one named after the database user and the recorded checksums match your files, Migretti continues with the existing history.

If `history_schema` names a schema that does not exist, Migretti creates it for a new project. If another schema already has the history of your migrations, the name is probably mistyped, and Migretti stops. For another tenant or service with a separate history, name the new schema in the `search_path` of the connection as well, or create it first. Migretti then starts the history and logs a warning.

Migretti logs the same warning whenever it starts a new history while another one lists the same migrations. Check the `search_path` when you see it. A migration that changes the `search_path` of the database user has this effect on the next run.

### 5.9. Logging

For machine-readable output, use the JSON logging flag:

```bash
mg apply --json-log
```

Migretti writes logs to stderr, and status tables and the paths of created files to stdout.

`--verbose` also shows the notices of the PostgreSQL server. Warnings of the server are always shown.

## 6. USE FROM PYTHON

```python
from migretti.core import apply_migrations, get_migration_status

apply_migrations()
print(get_migration_status())
```

The functions read `mg.yaml` and `migrations/` in the current directory and raise `RuntimeError`, `ValueError`, `OSError` or `psycopg.Error` when they fail. In an asynchronous program, call them from a thread, because they block.

The functions read `.env` files each time they load the configuration. If your program must not use the profile of the surrounding project, set `MG_ENV=default`. Removing `MG_ENV` is not enough, because a `.env` file can set it again.

The variables from a `.env` file stay in `os.environ` after the call. If a program then changes to the directory of another project, Migretti works out which database, role and history this project would use in a process of its own. It stops if these variables lead to another place, if they change a hook, or if they remove the question for a production profile. Run each project in a process of its own, or remove the variables before the next call.

If the new directory names no database, Migretti uses the variables that are already loaded. An `mg.yaml` as `mg init` creates it names a database, `my_database` on `localhost`. Delete its `database` section in a package that should use the database of the program.

The check covers the variables that Migretti itself has loaded. If your program loads the `.env` files, or if a test tool such as `monkeypatch` restores `os.environ`, Migretti takes the values as given by the caller and does not stop.

Migretti does not compare the other variables of the first project, for example `PGSSLMODE` or a variable that only a script in a hook reads. They also apply to the second project. If only the first project sets a variable that the `mg.yaml` of the second one refers to, for example in a hook, its value is inserted there.

Other programs import the names below. They stay, and so do their parameters:

| Module | Names |
|---|---|
| `migretti.core` | `apply_migrations`, `rollback_migrations`, `fix_migration`, `verify_checksums`, `get_migration_status`, `get_head`, `get_migration_files`, `parse_migration_sql`, `calculate_checksum`, `ensure_schema`, `tracking_tables_exist`, `get_applied_migrations`, `get_applied_migrations_details`, `check_failed_migrations` |
| `migretti.db` | `get_connection`, `get_lock_id`, `advisory_lock` |
| `migretti.files` | `get_migration_files`, `load_migration` |
| `migretti.runner` | `section_script`, `UP`, `DOWN` |
| `migretti.sql_split` | `has_statements`, `split_statements` |
| `migretti.hooks` | `execute_hook` |
| `migretti.__main__` | `main` |

To check in CI that Migretti will accept a file, without a database:

```python
from migretti.files import get_migration_files, load_migration
from migretti.runner import DOWN, UP, section_script

for entry in get_migration_files():
    migration = load_migration(entry)
    section_script(migration, UP)
    section_script(migration, DOWN)
```

This raises `ValueError` for a file that Migretti would refuse. It does not check whether the SQL is valid.

## 7. UPGRADING TO 0.11

The history tables of releases 0.9 and 0.10 stay valid, and applied migrations do not run again. Install 0.11 on all machines that share a database before you use it. Release 0.10 does not know the status `running` and would not stop at a migration that was interrupted.

Check these points before you upgrade:

- **libpq.** Releases up to 0.9.4 installed a copy of `libpq` with `psycopg[binary]`. Now the system must provide it.
- **sqlparse.** Migretti no longer installs `sqlparse`. If your own code imports it, add it to the dependencies of your project.
- **`.env`.** Migretti no longer reads a `.env` file outside your repository. Earlier releases looked above the directory where the package is installed. If such a file contains `MG_` variables, Migretti names it in a warning. The `.env` files of your own repository are now always read, so check whether one of them sets `MG_DATABASE_URL`, because that variable wins over `mg.yaml`. If one of them cannot be read and the environment does not name the database, Migretti stops, even if `mg.yaml` contains a fixed connection string. It also stops if the file may select a profile with another database or history and you pass neither `--env` nor `MG_ENV`. Releases before 0.11.0 often ignored such a file. In 0.11.0 and 0.11.1 it stopped every command.
- **Two projects in one process.** If a Python program runs the migrations of one project and then those of another, 0.11.2 stops when the `.env` file of the first one would change the target of the second one. Section 6 describes the rule. Earlier releases used the database of the first project.
- **Transaction commands.** A migration or seed with `COMMIT`, `ROLLBACK` or `PREPARE TRANSACTION` inside is refused. Earlier releases ran it and could leave it half applied. Savepoints still work. This concerns migrations that you still have to apply, the files from which you build a new database, and the `down` SQL of a rollback.
- **`history_schema`.** If the schema does not exist and another schema contains the history of the same migrations, 0.11.2 stops. Earlier releases created the schema and ran everything again. For a new tenant or service, create the schema first or name it in the `search_path`.
- **Session settings.** A `SET` in one migration no longer affects the ones after it. If your migrations rely on that, a new database will differ from your existing ones. Put the `SET` into the files that need it, or into the connection string.
- **Markers.** A misspelled `-- migrate:` line is an error, and so is a second `up` or `down` marker after a section that contains SQL. Earlier releases ignored both. A repeated marker after an empty section is accepted from 0.11.1 on.
- **NUL characters.** SQL that contains a NUL character is refused. Earlier releases ran only the part before it and recorded the whole migration as applied.
- **Exit status.** A missing `migrations/` directory and a declined confirmation now give status 1.
- **Configuration.** An unknown hook name or an invalid `lock_id` is an error. Earlier releases ignored the hook and used the default lock.

## 8. LICENSE

This software is released under the **Apache License 2.0**.
