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

## Follow-up for 0.11.1 and 0.11.2

0.11.0 refused a file in which a marker appears again after an empty section. 0.10.0 accepts such files. 0.11.1 accepts them again (`repeated_marker`).

The findings below were confirmed on the published 0.11.1 and are fixed in 0.11.2. The requirements are in `SPECS/34-gaps-found-before-0-11-2.md`. The new probes fail on 0.11.1 and pass on 0.11.2, except `other_history_is_only_read`, `answers_of_wrapping_programs` and `many_histories`, which guard the new code.

| Finding | Probe |
|---|---|
| A command for production without `--yes` waits for an answer without a limit if its input stays open but nobody types. A deployment then hangs. | `confirmation_without_terminal` |
| A `.env` file that the user cannot read stops every command, also if `MG_DATABASE_URL` is set. 0.10.0 ran in this case, so this was an upgrade break. | `unreadable_dotenv` |
| Behind a pooler in session mode, the reset after the first migration removes the `search_path` of the connection string. The next migration runs in another schema. This is a fault since 0.11.0. | `session_pooler` |
| If one process runs the migrations of two projects, the second one can use the database from the `.env` file of the first one. This is a fault since 0.11.0. | `two_projects_one_process` |
| A `.env` file that is a named pipe is ignored, and the database in `mg.yaml` is used. 0.10.0 reads such files. | `dotenv_pipe` |
| PostgreSQL receives SQL only up to a NUL character. migretti ran the first part and recorded the whole migration as applied. | `nul_character` |
| In a database with the encoding `SQL_ASCII`, `mg apply` fails. 0.10.0 fails there from the second run on. | `database_encodings` |
| A mistyped `history_schema` creates a new schema, and every migration runs a second time. | `history_in_another_schema` |
| If a changed `search_path` hides the history, every migration runs a second time without any message. 0.11.2 logs a warning. It does not stop, because a database with one history for each tenant looks the same. | `history_in_another_schema` |
| `mg status` prints `Pending: 0` next to an unfinished migration, and scripts read only this line. `mg status --check` reports the state as an exit status. | `status_for_scripts` |
| The `database` section of a profile replaces the section at the top of `mg.yaml`, and keys such as `options` are lost without a message. | `replaced_profile_keys` |

A first candidate of 0.11.2 was reviewed by a second reader who did not know the results of the tests. The review found ten faults although all tests had passed. Four of them were in the published releases: the pooler, the two projects, the named pipe and the unreadable `.env` file in some configurations. The others were new in the candidate. It refused the second tenant of a database with one history for each tenant (`tenant_history_schema`), lost an answer that a wrapping program had already read (`answers_of_wrapping_programs`), changed the encoding for `COPY` (`database_encodings`) and searched slowly through many histories (`many_histories`). All ten are fixed.

The same reader reviewed the later candidates one after the other and found something in each of them, although all tests had passed each time. The first correction broke `SET TRANSACTION` as the first statement of a migration (`transaction_commands`). The check for two projects in one process first moved commands to another database and later stopped programs whose target was correct. It now compares the project with a process of its own (`two_projects_one_process`). A probe with random pairs of projects (`random_project_pairs`) finds the faults of all earlier versions, and the current code passes it.

The last rounds found small cases, and all of them are fixed. A file changed during the run, two threads loaded at the same time, or a hook mentioned `MG_DATABASE_URL`. The first project could also select another hook or switch off the `.env` file of the second one. One of these faults was new in a candidate. With a release of python-dotenv before 1.2.0, `PYTHON_DOTENV_DISABLED` would have changed the database of a single project. `tests/test_environment.py` covers these cases.

## Closing statement

**What was exercised for 0.11.0.** The built wheel ran in seven combinations of Python 3.8 to 3.14, psycopg 3.2.0 and 3.3.11, and PostgreSQL 14, 16, 17 and 18, two of them over TLS 1.3. In each combination the tests and all 48 probes passed, with up to ten runners at the same time. Upgrades were tested from 0.9.0 to 0.9.5 and from 0.10.0 in six schema layouts. The first release on PyPI, 0.0.1, contains no migration code.

The migrations of 35 projects that use migretti were applied to empty databases with 0.10.0 and with 0.11.0. 888 of 895 migrations ran, and `pg_dump` gave the same schema and data apart from timestamps and one random UUID. 779 of them were rolled back again with the same result. The migration tests of stabilize pass with both releases, and so does the deployment check mentioned above. The project with the wrapper package from point 7 ran 221 tests of its own against a release candidate on PostgreSQL 16, 17 and 18, and all of them passed.

In two projects the dry run of all migrations on an empty database fails, because later migrations need an index that a non-transactional migration creates. The error message says so.

**What was exercised for 0.11.2.** The built wheel ran in eight combinations: Python 3.8 to 3.14 and the release candidate of 3.15, psycopg 3.2.0, 3.2.13 and 3.3.11, and PostgreSQL 14 to 19, two of them over TLS 1.3. In each combination 311 tests and all 66 probes passed, including upgrades from 0.10.0 and 0.11.1. 113 deliberate faults were put into the new code one by one, and the probes and tests found all of them.

The migrations of 48 checkouts were applied to empty databases with 0.10.0, 0.11.1 and 0.11.2. All three releases applied the same 1,303 migrations. 11 checkouts stopped part of the way with each release. A second run gave eight of them the roles and rights that they expect. Six of the eight then ran completely with all three releases and gave the same dumps, and the other two stop before a manual step in the application. The team of a ninth project applied all of its migrations with 0.11.2. The last two belong to the tests of migretti and fail on purpose. `pg_dump` gave the same result for 46 checkouts. The other two are a project that sets `history_schema`, which 0.10.0 does not know, and a test project of migretti with a migration that fails on purpose. With 0.11.1, the output of `apply`, `status`, `list`, `verify`, the dry run and `rollback` is the same for all 48. One error message of two checkouts lists table names in an order that their migration does not fix.

The configuration of 12,000 random projects was loaded with 0.11.1 and with 0.11.2. The settings, the hooks and the error messages were the same. The only difference is the new warning about keys that a profile replaces. 100,000 random pairs of projects were loaded one after the other in one process and compared with new processes. 0.11.2 stopped or used the same target in each pair where the second project names a database. In 12,000 further pairs a `.env` file changed during the run. 0.11.2 did not stop without need. It used another target than a new process only where the changed project no longer names a database.

The migration tests of stabilize passed with the built wheel, 128 of 128, with upgrades from its releases 0.32.1 and 0.33.1.

The tests and 65 probes also passed on a server that accepts only TLS connections with a client certificate in the name of the role. Without a certificate or with another one the server refused the connection. The remaining probe needs a pooler.

Before the release, 17 teams tested their projects with 0.11.2 and found no fault. 16 of them used the built wheel and one used the source. They ran their own deployment commands, up to 466 migrations in one database, databases that 0.10.0 had filled, and their own tests. One of them worked on macOS. Two teams had tests that expected the old behaviour. One expects success for a `history_schema` that does not exist, and the other an error for an unset variable in a profile that is not in use.

Five runners started at the same time through PgBouncer in session mode, and each migration ran once. PgBouncer 1.26.2 with PostgreSQL 17 or older gives the `search_path` of a connection string only to its first client. This does not depend on migretti, and the README describes it. In transaction mode two runners were active at the same time, so the lock gives no protection there. When the server ends the connection during a transactional migration, the migration is rolled back and the next run applies it. During a non-transactional one, the next run stops and reports the unfinished migration. A migration file of 28 MB with 400,000 `INSERT` statements was applied and rolled back with at most 316 MB of memory.

**What was not tested.** No run used a database of production size, so there are no numbers for lock times or for long migrations. Logical replication, partitioned history tables and Windows were not tested. On macOS only one team ran its project. On Windows the question for production still waits without a limit. The same is true outside the main thread and in a program that uses the interval timer itself. A server that fails over during a migration was not tested. The last seven migrations of one project were not compared, because they refuse to run before a manual step in the application.

**What remains uncertain.** During an upgrade, runners of 0.10.0 and 0.11.0 can meet on one database. A waiting 0.10.0 runner still holds a snapshot and can still cause the deadlock. 0.10.0 also does not know the status `running`, so it does not stop at a migration that 0.11.0 left unfinished. The scanner was compared with PostgreSQL's own parser on 61,627 statements, but psql commands and variables inside migration files are outside its scope.
