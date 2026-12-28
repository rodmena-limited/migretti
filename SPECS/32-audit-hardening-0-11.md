# #32: Audit fixes and plain psycopg for release 0.11.0

- Ticket: issuedb #32
- Status: closed 2026-12-28

## TERMS

a *dirty* row is a row of the history table `_migrations` whose status is not `applied`. The *history* is the pair of tables `_migrations` and `_migrations_log`. A *non-transactional migration* carries the marker `-- migrate: no-transaction`.

## EARS SPEC

- [REQ-01] The migretti package shall require `psycopg>=3.2` without the extras `c` and `binary`.
  - Why: director's decision of 2026-12-28; 3.2.0 is the oldest version in the test runs.
- [REQ-02] While another session holds the advisory lock, the migretti runner shall wait without an open transaction.
  - Why: a wait inside `pg_advisory_lock()` deadlocks with `CREATE INDEX CONCURRENTLY` in the session that holds the lock.
- [REQ-03] When the advisory lock becomes free, the waiting migretti runner shall take the lock and continue.
- [REQ-04] If `lock_id` or `MG_LOCK_ID` is not a 64-bit integer, then migretti shall exit with status 1.
- [REQ-05] If a transactional migration contains a transaction command, then migretti shall refuse the migration before it executes any SQL.
  - Why: an embedded `COMMIT` ends the transaction that migretti relies on for rollback and dry runs.
- [REQ-06] Where one plain `BEGIN` and one plain `COMMIT` enclose the whole section, migretti shall execute the enclosed SQL in its own transaction.
  - Why: such files work in 0.10.0, and an edit would break their checksum.
- [REQ-07] When a non-transactional migration starts, migretti shall store its row with status `running` before the first statement.
- [REQ-08] If a statement of a non-transactional migration fails, then migretti shall set the row to status `failed`.
- [REQ-09] If the runner process dies inside a non-transactional migration, then the next `mg apply` shall exit with status 1 and name the dirty migration.
- [REQ-10] If a non-transactional rollback fails, then migretti shall set the row to status `failed`.
- [REQ-11] If a non-transactional migration leaves a transaction open, then migretti shall set the row to status `failed`.
- [REQ-12] While the history has a dirty row, `mg rollback` and `mg down` shall exit with status 1 before any SQL of a migration runs.
- [REQ-13] When the SQL of a migration has run, migretti shall reset the session role and all session settings before it writes the history.
  - Why: a `SET search_path` in one migration changed the target schema of the next one.
- [REQ-14] The statement splitter shall end a statement only where the PostgreSQL scanner ends it.
- [REQ-15] The migretti runner shall send the text of a migration without changing characters inside string literals.
- [REQ-16] Where `history_schema` is set in `mg.yaml`, migretti shall keep the history in that schema.
- [REQ-17] Where `history_schema` is not set, migretti shall use the history in the first existing schema of the `search_path`.
  - Why: a project that keeps a second history in the same database relies on this lookup.
- [REQ-18] If the first schema is the `"$user"` schema without a history, then migretti shall use a later history with matching checksums.
  - Why: `CREATE SCHEMA <role>` hid the history, and every migration ran a second time.
- [REQ-19] If a later history that REQ-18 excludes lists a local migration, then migretti shall exit with status 1.
  - Why: migretti cannot tell a hidden history from a second installation; `history_schema` settles it.
- [REQ-20] If the history table has no `status` column, then a command that writes the history shall add the column to that table.
- [REQ-21] If the existing `_migrations` table was not created by migretti, then migretti shall exit with status 1 and leave the table unchanged.
- [REQ-22] The dry run shall leave tables, history and files unchanged.
- [REQ-23] The dry run shall not execute hooks.
- [REQ-24] The dry run shall execute the selected migrations in order inside one transaction that it rolls back.
- [REQ-25] If a deferred constraint is violated after a migration, then the dry run shall exit with status 1.
- [REQ-26] If a line has the form `-- migrate: <word>` with an unknown word, then `mg apply` shall refuse the file.
- [REQ-27] The file parser shall accept `up`, `down` and `no-transaction` markers in any letter case and with any spacing.
- [REQ-28] If a file has SQL before the first section marker or a repeated section marker, then `mg apply` shall refuse the file.
- [REQ-29] If a down section contains no SQL statement, then migretti shall treat the section as missing.
- [REQ-30] If `migrations/` does not exist, then each command that reads migrations shall exit with status 1.
- [REQ-31] If a migration name has no letter or digit from `a-z0-9`, then `mg create` and `mg squash` shall exit with status 1 without writing files.
- [REQ-32] If a generated id sorts before an existing id, then `mg create` and `mg squash` shall exit with status 1 without writing files.
- [REQ-33] When `mg create` writes a migration, migretti shall set the file mode from the process umask.
- [REQ-34] If a pending migration is non-transactional, then `mg squash` shall exit with status 1 without changing files.
- [REQ-35] If a pending migration has no down SQL and `--allow-missing-down` is absent, then `mg squash` shall exit with status 1.
- [REQ-36] If a squash fails after it deleted a file, then `mg squash` shall restore the deleted files.
- [REQ-37] If an interrupted squash left a `*.sql.tmp` file, then `mg apply` shall exit with status 1 and name the file.
- [REQ-38] When migretti reads its configuration, migretti shall load the `.env` files from the current directory up to the repository root.
  - Why: 0.10.0 read a `.env` above the installed package, which can belong to another project; a file at the repository root is in use.
- [REQ-39] The configuration loader shall insert the value of `${VAR}` into the parsed setting without YAML interpretation.
- [REQ-40] The configuration loader shall require only the variables that the selected profile uses.
- [REQ-41] The error text of migretti shall contain no part of a configured password.
- [REQ-42] When a hook runs, migretti shall log the hook command with its `${VAR}` references unexpanded.
- [REQ-43] If a hook name is unknown or a hook is not a string, then `mg apply` shall exit with status 1 before it connects.
- [REQ-44] Where a profile has a `hooks` section, migretti shall use these hooks in place of the root hooks with the same name.
- [REQ-45] If the user declines a confirmation, then migretti shall exit with status 1.
- [REQ-46] WITHDRAWN: stabilize and two other projects use `mg fix --applied` on applied migrations; see REQ-53.
- [REQ-47] The `mg list` and `mg status` commands shall report history rows without a file apart from the totals of the files.
  - Why: the deployment check of one project compares the total with the number of files.
- [REQ-48] When a rolled back file differs from its stored checksum, `mg rollback` shall log a warning that names the file.
- [REQ-49] The command `mg --version` shall print the installed version.
- [REQ-50] The migretti package shall keep the public functions that 0.10.0 defines in `migretti.core`, `migretti.db`, `migretti.hooks` and `migretti.__main__`.
  - Why: stabilize and three other projects import them.
- [REQ-51] The source distribution shall exclude `.issue.db`, `.agentmail`, `mg.yaml` and `migrations/`.
- [REQ-52] The migretti source files shall have at most 500 lines each.
- [REQ-53] When `mg fix` changes a row that is not dirty, migretti shall log a warning and keep the position of the row in the rollback order.
- [REQ-54] If only 0.10.0 would read a `.env` file that sets a missing `MG_` variable, then migretti shall log a warning that names the file.
- [REQ-55] Where `MG_DATABASE_URL` is set, the configuration loader shall not require the variables of the `database` section.
- [REQ-56] While `mg seed` runs seed files, migretti shall hold the advisory lock.
- [REQ-57] If a seed file contains a transaction command, then `mg seed` shall refuse the file before it executes any SQL.
- [REQ-58] If the history has a dirty row, then `mg verify` shall log a warning that names the migration.
- [REQ-59] When migretti opens a history from release 0.9.0 to 0.10.0, migretti shall execute no applied migration again.
  - Why: the user asked on 2026-12-28 whether the new history lookup breaks upgrades.
- [REQ-60] While the dry run executes migrations, the history tables shall be visible to the SQL of the migrations.
  - Why: migrations of two projects change the privileges of `_migrations`.
- [REQ-61] When the connection string sets a role or a setting, migretti shall restore this value after each migration.
- [REQ-63] While the current directory is inside a `site-packages` or `dist-packages` directory, migretti shall read no `.env` file from that directory or above it.
  - Why: a wrapper package that removes `MG_ENV` got it back from the `.env` of the project around its virtual environment. With 0.10.0 it did not.
- [REQ-62] If a variable `MG_HISTORY_SCHEMA` or `MIGRETTI_HISTORY_SCHEMA` is set, then migretti shall ignore it.
  - Why: stabilize documents `MG_HISTORY_SCHEMA` for its own history. A variable of any name also reaches tools that run migretti for their own tables.

## SYNTHESIS

### Technical Problems

1. Mutual exclusion between runners that must not take part in the server's transaction visibility: REQ-02, REQ-03, REQ-04, REQ-56.
2. Atomic commitment of a schema change with its history, including the part that cannot be atomic: REQ-05, REQ-06, REQ-07, REQ-08, REQ-09, REQ-10, REQ-11, REQ-12, REQ-57.
3. Isolation of session state between units of work: REQ-13, REQ-61.
4. Lexical analysis of SQL and of the file format: REQ-14, REQ-15, REQ-26, REQ-27, REQ-28, REQ-29.
5. Name resolution of the history across schemas: REQ-16, REQ-17, REQ-18, REQ-19, REQ-20, REQ-21, REQ-59, REQ-62.
6. Simulation that predicts the real run: REQ-22, REQ-23, REQ-24, REQ-25, REQ-60.
7. Crash-safe replacement of a set of files: REQ-30, REQ-31, REQ-32, REQ-33, REQ-34, REQ-35, REQ-36, REQ-37.
8. Binding of configuration values and secrets: REQ-38, REQ-39, REQ-40, REQ-41, REQ-42, REQ-43, REQ-44, REQ-54, REQ-55, REQ-63.
9. Operator feedback: REQ-45, REQ-47, REQ-48, REQ-49, REQ-53, REQ-58.
10. Packaging and public surface: REQ-01, REQ-50, REQ-51, REQ-52.

### Solution Domains

- Problem 1: PostgreSQL manual, explicit locking and `CREATE INDEX CONCURRENTLY`. Concept: session advisory lock taken by polling `pg_try_advisory_lock`.
- Problem 2: write-ahead logging. Concept: persist the intent before the work and the outcome after it.
- Problem 3: connection pool hygiene as in the PostgreSQL manual for `RESET`. Concept: reset the session between users.
- Problem 4: PostgreSQL's own scanner rules, `psqlscan.l`. Concept: a lexer with states for quotes, nested comments, dollar quotes and `BEGIN ATOMIC` bodies.
- Problem 5: PostgreSQL schema search path. Concept: explicit qualification after one lookup.
- Problem 6: transaction rollback as a sandbox, with `SET CONSTRAINTS ALL IMMEDIATE` as the commit check.
- Problem 7: the existing backup, write, delete, rename order in `squash.py`, extended with a restore step.
- Problem 8: parse first and bind values later, the concept behind parameterised queries.
- House tools: `resilience-patterns` covers retries around remote calls. The lock wait is a poll of one local session and needs no breaker.

### Alternatives

- Lock wait. [CHOSEN: poll `pg_try_advisory_lock` with a sleep in the client; no transaction is open between polls (REQ-02)] [REJECTED: `pg_advisory_lock` with `lock_timeout`; each attempt still holds a virtual transaction, and the deadlock detector acts after 1 s (REQ-02)] [REJECTED: a lock row in a table; a crashed runner would leave it locked (REQ-03)]
- Statement scanner. [CHOSEN: own scanner after `psqlscan.l`, checked against PostgreSQL's parser through `pglast` in the audit (REQ-14)] [REJECTED: `sqlparse`; it ends statements inside nested comments in 0.4.4 to 0.6.1, measured (REQ-14)] [REJECTED: `pglast` as a runtime dependency; it is a compiled extension bound to one PostgreSQL version, against the aim of REQ-01]
- Embedded transaction commands. [CHOSEN: refuse, and accept only the plain outer pair (REQ-05, REQ-06)] [REJECTED: check the transaction state after execution; the change is already committed at that point (REQ-22)]
- Hidden history. [CHOSEN: compare id and checksum of the later history with the local files, use it for `"$user"` and stop otherwise (REQ-18, REQ-19)] [REJECTED: always use the first `_migrations` found in the path; two projects would share one history (REQ-17)] [REJECTED: always create in the first schema as in 0.10.0; migrations run twice (REQ-18)]
- Dry run of a batch. [CHOSEN: one transaction for the batch (REQ-24)] [REJECTED: one transaction per migration as in 0.10.0; a dependent migration fails although the real run succeeds (REQ-24)]
- `${VAR}` in flow-style YAML. [CHOSEN: replace each reference with a token before parsing and bind the value afterwards (REQ-39)] [REJECTED: bind after parsing the raw text; `{password: ${VAR}}` is not valid YAML then (REQ-39)]

## VERIFICATION

- [x] REQ-01: the wheel metadata has `Requires-Dist: psycopg>=3.2`; in 7 cells `psycopg.pq.__impl__` was `python` and `psycopg-c` and `psycopg-binary` were absent
- [x] REQ-02: `audit/evaluations/probe_concurrent_apply.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); the same probe fails on 0.10.0 with `deadlock detected`
- [x] REQ-03: `audit/evaluations/probe_concurrent_apply.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); ten runners finished and nine of them had waited
- [x] REQ-04: `audit/evaluations/probe_lock_id_configuration.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); `tests/test_config_binding.py::test_invalid_lock_id_is_refused` covers the 64-bit range
- [x] REQ-05: `audit/evaluations/probe_embedded_commit_atomicity.py`, `audit/evaluations/probe_dry_run_embedded_commit.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-06: `audit/evaluations/probe_wrapped_begin_commit.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-07: `audit/evaluations/probe_no_txn_interrupted.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); after SIGKILL the row had status `running`
- [x] REQ-08: `audit/evaluations/probe_no_txn_failure_marks_dirty.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-09: `audit/evaluations/probe_no_txn_interrupted.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells), for SIGINT, SIGTERM and SIGKILL
- [x] REQ-10: `audit/evaluations/probe_no_txn_rollback_failure.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-11: `audit/evaluations/probe_no_txn_open_begin.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-12: `audit/evaluations/probe_rollback_blocked_when_dirty.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); it also shows that rollback works after `mg fix`
- [x] REQ-13: `audit/evaluations/probe_session_state_isolation.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-14: `audit/evaluations/probe_statement_splitting.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); compared with PostgreSQL's parser on 599 files and 61,627 statements: no chunk held more than one statement
- [x] REQ-15: `audit/evaluations/probe_sql_text_preserved.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-16: `audit/evaluations/probe_missing_history_schema.py`, `audit/evaluations/probe_two_histories_one_database.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-17: `audit/evaluations/probe_two_histories_one_database.py`, `audit/evaluations/probe_python_interface.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-18: `audit/evaluations/probe_history_survives_new_schema.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-19: `audit/evaluations/probe_upgrade_keeps_history.py` passed with 0.9.0 to 0.9.5 and 0.10.0: `apply` stopped and named `history_schema`, and continued once it was set
- [x] REQ-20: `audit/evaluations/probe_old_history_layout.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-21: `tests/integration/test_regressions_db.py` passed in 7 cells: a foreign `_migrations` table gives an error and keeps its content
- [x] REQ-22: `audit/evaluations/probe_dry_run_side_effects.py`, `audit/evaluations/probe_dry_run_embedded_commit.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-23: `audit/evaluations/probe_dry_run_side_effects.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-24: `audit/evaluations/probe_dry_run_dependent_batch.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-25: `audit/evaluations/probe_dry_run_deferred_constraints.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-26: `audit/evaluations/probe_directive_parsing.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-27: `tests/test_files.py` passed in 7 cells
- [x] REQ-28: `audit/evaluations/probe_directive_parsing.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-29: `audit/evaluations/probe_comment_only_down.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-30: `audit/evaluations/probe_missing_directory.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-31: `audit/evaluations/probe_names_without_letters.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-32: `audit/evaluations/probe_new_id_sorts_last.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-33: `audit/evaluations/probe_file_permissions.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-34: `audit/evaluations/probe_squash_no_transaction.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-35: `audit/evaluations/probe_squash_keeps_down_guard.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-36: `tests/test_squash_files.py` passed: an error on the second deletion and on the final rename both restored the three files
- [x] REQ-37: `audit/evaluations/probe_interrupted_squash.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-38: `audit/evaluations/probe_dotenv_location.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-39: `audit/evaluations/probe_interpolated_passwords.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-40: `audit/evaluations/probe_unselected_profile.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-41: `audit/evaluations/probe_connection_errors_hide_password.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-42: `audit/evaluations/probe_hook_safety.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-43: `audit/evaluations/probe_hook_safety.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-44: `tests/test_config_binding.py::test_hooks_of_a_profile_replace_root_hooks_by_name` passed in 7 cells
- [x] REQ-45: `audit/evaluations/probe_cancelled_exit_code.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-47: `audit/evaluations/probe_status_reports_missing_files.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); the deployment check of one project gave the same answers with 0.10.0 and 0.11.0 before an apply, after it, and for an older release
- [x] REQ-48: `audit/evaluations/probe_tampering_detected.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-49: `tests/test_main.py::test_version` passed in 7 cells
- [x] REQ-50: `audit/evaluations/probe_python_interface.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); the migration tests of stabilize: 117 passed and 11 skipped with 0.10.0 and with 0.11.0
- [x] REQ-51: `tar tzf migretti-0.11.0.tar.gz` lists none of these paths; the only `migrations/` directory is the test data under `tests/`
- [x] REQ-52: `wc -l src/migretti/*.py`: the longest file is `__main__.py` with under 400 lines
- [x] REQ-53: `audit/evaluations/probe_fix_applied_row.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-54: `audit/evaluations/probe_dotenv_location.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-55: `audit/evaluations/probe_unselected_profile.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-56: `audit/evaluations/probe_seeds.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-57: `audit/evaluations/probe_seeds.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-58: `audit/evaluations/probe_no_txn_failure_marks_dirty.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-59: `audit/evaluations/probe_upgrade_keeps_history.py`: 19 of 19 checks passed for each of 0.9.0 to 0.9.5 and 0.10.0 in six schema layouts; 34 projects migrated by 0.10.0 had nothing pending with 0.11.0
- [x] REQ-60: `audit/evaluations/probe_dry_run_side_effects.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); the dry runs of the two projects passed on an empty database
- [x] REQ-61: `audit/evaluations/probe_connection_role.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells)
- [x] REQ-62: `audit/evaluations/probe_foreign_history_variable.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); it failed on the build of 4105a84, which read `MG_HISTORY_SCHEMA`; `stabilize mg-up` with either variable set kept its history in the same schema as with 0.10.0
- [x] REQ-63: `audit/evaluations/probe_embedded_package.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); three of its checks failed on the build before the fix
