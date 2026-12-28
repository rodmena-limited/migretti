# Audit of migretti 0.10.0

Date: 28 December 2026. Audited: the package `migretti` 0.10.0 as published on PyPI. The fixes are in 0.11.0, and the requirements are in `SPECS/32-audit-hardening-0-11.md`.

A probe in `audit/evaluations/` exists for every finding. A probe drives the `mg` command against a real PostgreSQL server in a database of its own. Against 0.10.0, 42 of the 48 probes fail, 5 pass, and `probe_upgrade_keeps_history` is skipped because it needs an older release to compare with. `probe_foreign_history_variable` and `probe_embedded_package` do not belong to a finding. They guard against faults of the first fixes. The second one passes on 0.10.0, and the first one fails there only because the setting `history_schema` does not exist there.

All findings below are confirmed. Each one was reproduced on the published 0.10.0.

## Severe: data loss, a wrong database, or an outage

| Finding | Probe |
|---|---|
| Ten runners start at the same time and a migration contains `CREATE INDEX CONCURRENTLY`. PostgreSQL reports a deadlock and all ten runners fail. The waiting runners hold a snapshot that the index build waits for. | `concurrent_apply` |
| `mg apply --dry-run` changes the database for good if the SQL contains `COMMIT`. `mg rollback --dry-run` drops tables in the same way. | `dry_run_embedded_commit` |
| A migration creates a schema with the name of the database user. The next `mg apply` finds no history and runs every migration a second time. | `history_survives_new_schema` |
| migretti looks for `.env` above the directory where the package is installed. It can find the file of another project and connect to the database of that project. The `.env` in the current project is ignored. | `dotenv_location` |
| `mg squash` with a name that has no usable character, for example `!!!` or a Cyrillic word, writes a file that migretti skips. The SQL of the pending migrations is no longer applied. | `names_without_letters` |
| A marker without a space, `-- migrate:down`, is read as a comment. The down SQL runs as part of the up SQL. | `directive_parsing` |

## High: the history does not match the database

| Finding | Probe |
|---|---|
| The runner is killed during a non-transactional migration. Nothing is recorded, and the next run starts the migration again. | `no_txn_interrupted` |
| A non-transactional migration fails between `BEGIN` and `COMMIT`, or its rollback fails halfway. The database is not marked as dirty. | `no_txn_failure_marks_dirty`, `no_txn_rollback_failure` |
| A non-transactional migration leaves a `BEGIN` open. migretti reports success and PostgreSQL discards the work. | `no_txn_open_begin` |
| A transactional migration with `COMMIT` inside fails later on. The first part stays in the database without a record. | `embedded_commit_atomicity` |
| `mg rollback` runs while the database is dirty. | `rollback_blocked_when_dirty` |
| `SET search_path` or `SET ROLE` in one migration also applies to the next ones. The result depends on whether they run in one batch, and after `SET ROLE` the history table can be out of reach. | `session_state_isolation`, `connection_role` |
| `mg fix --applied` on an applied migration changes the order of rollbacks. | `fix_applied_row` |
| An invalid lock number is replaced by the default. Two runners can then hold different locks. | `lock_id_configuration` |
| Seeds run without the lock, and a seed with `COMMIT` inside can stay half done. | `seeds` |

## Medium: secrets, wrong verdicts, unusable features

| Finding | Probe |
|---|---|
| Passwords appear in the log, through connection errors and through the logged hook command. | `connection_errors_hide_password`, `hook_safety` |
| A password from `${VAR}` is read as YAML. `0123`, `yes` or `abc #def` turn into another value. | `interpolated_passwords` |
| `mg --env dev` needs the variables of the production profile. | `unselected_profile` |
| A misspelled hook name is ignored, so a check that guards production may never run. | `hook_safety` |
| A dry run fails when one migration needs the previous one. It misses violations of deferred constraints, runs the hooks and creates the history tables. | `dry_run_dependent_batch`, `dry_run_deferred_constraints`, `dry_run_side_effects` |
| The output of `pg_dump --schema-only` cannot be used as a baseline. | `pg_dump_baseline` |
| `sqlparse` splits statements at the wrong place in nested comments and in SQL function bodies. | `statement_splitting` |
| Rare line separators inside a string literal, such as U+2028 or a form feed, are replaced before the text reaches the server. | `sql_text_preserved` |
| `mg squash` accepts non-transactional migrations and migrations without down SQL, and an interrupted squash looks as if nothing were pending. | `squash_no_transaction`, `squash_keeps_down_guard`, `interrupted_squash` |
| An error exit is missing: in the wrong directory, and after the user answers "no". | `missing_directory`, `cancelled_exit_code` |

The smaller findings are in the probes `comment_only_down`, `file_permissions`, `missing_history_schema`, `new_id_sorts_last`, `old_history_layout`, `python_interface`, `status_reports_missing_files`, `tampering_detected` and `two_histories_one_database`.

## Faults that the rewrite introduced and that were fixed before the release

Tests with the real callers of migretti found seven faults in the first versions of the fixes. The unit tests and the probes of that time had not shown them.

1. The functions `tracking_tables_exist`, `get_applied_migrations_details` and `check_failed_migrations` were gone. `stabilize mg-up` imports them.
2. `mg fix --applied` needed a new flag on applied migrations. 27 tests of stabilize failed. The documentation of two other projects describes the same call.
3. A dry run on an empty database had no history tables. Migrations of two projects change privileges on them.
4. `mg status` counted history rows without a file in the total. The deployment check of one project compares this total with the number of files.
5. A `.env` file in the root of a repository was no longer read from a subdirectory.
6. A new variable `MG_HISTORY_SCHEMA` selected the schema of the history. stabilize documents the same name for its own history. A project that sets it for stabilize would have run its own migrations a second time. The variable is gone, and the schema can only be set in `mg.yaml`. `foreign_history_variable` checks this.
7. A package that wraps migretti removes `MG_ENV` and then works in its own directory below `site-packages`. The search for `.env` left the virtual environment, found the file of the surrounding project and set the variable again. The search now ends at `site-packages`, and `embedded_package` checks this.

## Closing statement

**What was exercised.** The built wheel ran in seven combinations of Python 3.8 to 3.14, psycopg 3.2.0 and 3.3.11, and PostgreSQL 14, 16, 17 and 18, two of them over TLS 1.3. In each combination the tests and all 48 probes passed, with up to ten runners at the same time. Upgrades were tested from 0.9.0 to 0.9.5 and from 0.10.0 in six schema layouts. The first release on PyPI, 0.0.1, contains no migration code.

The migrations of 35 projects that use migretti were applied to empty databases with 0.10.0 and with 0.11.0. 888 of 895 migrations ran, and `pg_dump` gave the same schema and data apart from timestamps and one random UUID. 779 of them were rolled back again with the same result. The migration tests of stabilize pass with both releases, and so does the deployment check mentioned above. The project with the wrapper package from point 7 ran 221 tests of its own against a release candidate on PostgreSQL 16, 17 and 18, and all of them passed.

In two projects the dry run of all migrations on an empty database fails, because later migrations need an index that a non-transactional migration creates. The error message says so.

**What was not tested.** No run used a database of production size, so there are no numbers for lock times or for long migrations. Logical replication, partitioned history tables, Windows and macOS were not tested. Connections through PgBouncer were not tested. The README says that transaction pooling does not work, which follows from how session locks work and not from a test. A server that fails over during a migration was not tested. The last seven migrations of one project were not compared, because they refuse to run before a manual step in the application.

**What remains uncertain.** During an upgrade, runners of 0.10.0 and 0.11.0 can meet on one database. A waiting 0.10.0 runner still holds a snapshot and can still cause the deadlock. 0.10.0 also does not know the status `running`, so it does not stop at a migration that 0.11.0 left unfinished. The scanner was compared with PostgreSQL's own parser on 61,627 statements, but psql commands and variables inside migration files are outside its scope.
