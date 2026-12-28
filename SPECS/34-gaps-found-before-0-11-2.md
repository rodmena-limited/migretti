# #34: Close the known gaps in release 0.11.2

- Ticket: issuedb #34
- Status: closed 2026-12-28

## EARS SPEC

- [REQ-01] While standard input is not a terminal, if no answer arrives within 60 seconds, then migretti shall exit with status 1 before it connects.
  - Why: a production command without `--yes` waited without a limit in automated runs. 60 seconds leave time for a person who types into a program without a terminal.
- [REQ-02] While standard input is not a terminal, when the line `yes` arrives in time, migretti shall run the command.
  - Why: scripts that pipe the answer work with 0.10.0.
- [REQ-03] While standard input is a terminal, migretti shall wait for the answer without a time limit.
- [REQ-04] If standard input is closed, then migretti shall exit with status 1 and name the option `--yes`.
- [REQ-05] The confirmation question of migretti shall use only ASCII characters around the environment name.
  - Why: an output that is not UTF-8 stopped the command with an encoding error before the question.
- [REQ-06] If a `.env` file cannot be read and the environment names the database, then migretti shall log a warning that names the file and continue.
  - Why: 0.10.0 did not read a `.env` file outside the tree of the installed package. 0.11.0 and 0.11.1 stop with "Permission denied". The environment names the database with `MG_DATABASE_URL`, with `MG_DB_HOST` and `MG_DB_NAME` if there is no `conninfo`, or with the variables of `mg.yaml`. A service manager often reads the file and passes its variables on.
- [REQ-07] If a `.env` file is unreadable and the environment names no database, then commands that connect shall exit with status 1 and name the file.
  - Why: the unread file can name another database than `mg.yaml` or a `.env` file further up. Many projects have a fixed development database in `mg.yaml`.
- [REQ-08] If a `.env` file cannot be read, then `mg create` shall still create the migration file.
- [REQ-09] If SQL that is due to run continues after a NUL character, then migretti shall exit with status 1 before it executes any SQL.
  - Why: the client library ends the text at this character. migretti ran the first part and recorded the whole migration.
- [REQ-10] If the server reports the client encoding `SQL_ASCII`, then migretti shall set the client encoding of the session to `UTF8`.
  - Why: in a `SQL_ASCII` database the names of schemas and migrations arrived as bytes, and `mg apply` failed. Other encodings stay, because `COPY` reads files of the server in the client encoding.
- [REQ-11] If a missing `history_schema` is outside the `search_path` and another history has a matching checksum, then migretti shall exit with status 1 without changes.
  - Why: a typing error in the name created the schema and ran each migration again. The `search_path` of a new tenant names its schema.
- [REQ-12] If `history_schema` names a missing schema and REQ-11 does not apply, then `mg apply` shall create the schema.
- [REQ-13] When migretti starts a new history while another readable history has a matching checksum, migretti shall log a warning that names both schemas.
  - Why: a changed `search_path` hides the history. One history for each tenant looks the same, so an error would stop valid projects.
- [REQ-14] If `mg verify` finds no history, then `mg verify` shall log a warning that nothing was compared.
- [REQ-15] When `mg status --check` finds each file applied and no unfinished row, `mg status --check` shall exit with status 0.
- [REQ-16] If `mg status --check` finds a pending migration and no unfinished row, then `mg status --check` shall exit with status 3.
- [REQ-17] If `mg status --check` finds an unfinished row, then `mg status --check` shall exit with status 4.
  - Why: `Pending: 0` appears next to an unfinished migration, and deployment scripts read only that line.
- [REQ-18] The commands `mg status` and `mg list` without new options shall keep the standard output and exit status of 0.11.1.
- [REQ-19] If the `database` section of the selected profile lacks keys of the top-level section, then migretti shall log a warning that names these keys.
  - Why: the section of the profile replaces the other one completely. A lost `options` key moved the history to another schema.
- [REQ-20] Where `MG_DATABASE_URL` is set or the profile contains `conninfo`, migretti shall not log the warning of REQ-19.
- [REQ-21] The migretti package shall keep the names that the README lists as its Python interface.
  - Why: other programs import them.
- [REQ-22] When migretti resets the session after a migration, migretti shall restore the role and the settings that the session had before this migration.
  - Why: a pooler in session mode applies the settings of the connection string with `SET`, and `RESET ALL` removed them. The second migration then ran in another schema.
- [REQ-23] If variables from another directory give a project with its own database another target than a new process has, then migretti shall raise an error.
  - Why: the target is the server, the database, the role, the history and the hooks with their variables. The error names the variables and their files.
  - Why: the second project in one process used the database of the first one. A first version exchanged the variables instead. A review showed that this moved migrations to another database in three cases.
- [REQ-24] If the new directory names no database, then migretti shall use the variables that are already loaded.
  - Why: a package that contains its own migrations changes to its directory and expects the database of the program.
- [REQ-25] Where a `.env` file is a named pipe, migretti shall read it once in each process.
  - Why: 0.10.0 reads such files. 0.11.0 and 0.11.1 ignored them and used the database in `mg.yaml`.
- [REQ-26] If a named pipe delivers no complete content within 10 seconds or closes without data, then migretti shall treat the file as unreadable.
- [REQ-27] If a `.env` file is unreadable, no profile is given, and one has another target, then commands that connect shall exit with status 1.
  - Why: the file can select this profile with `MG_ENV`. A profile has another target if its `history_schema` or the database in its `database` section differs from the one in use.
- [REQ-28] When a program has read ahead on standard input or has replaced the function `input`, migretti shall take the answer from there.
  - Why: this works with 0.10.0 and 0.11.1, for example in a notebook.
- [REQ-29] While 400 other histories without a match exist, `mg status` shall finish within 3 seconds.
  - Why: the search read each migration file again for each history. The number of histories and the time are chosen for the test and come from no requirement of a user.
- [REQ-30] When migretti starts the transaction of a migration, a rollback or a seed, migretti shall send the SQL of the file as its first statement.
  - Why: `SET TRANSACTION` fails after a query, and a query fixes the snapshot in the level `repeatable read`.
- [REQ-31] If a setting of the session cannot be read or restored, then migretti shall log one warning and keep the result of the migration.
  - Why: an error at this point marked a finished migration as unfinished.
- [REQ-32] While the current directory stays the same, migretti shall keep each variable that it loaded from a `.env` file.
  - Why: a hook can remove the file. The command then changed its target.
- [REQ-33] If variables from another directory would remove the production question that a new process asks, then migretti shall raise an error.
  - Why: this includes a project that names no database but selects a production profile in its own `.env` file.
- [REQ-34] If variables from another directory change only the lock id of a project with its own database, then migretti shall log a warning.
  - Why: two runners with different lock ids do not wait for each other. The target of the command is correct.
- [REQ-35] If a project without a database of its own sets the history, a hook or its variable itself, then REQ-23 shall apply to these values.
  - Why: the `.env` file of the second project is ignored for names that the first one has set.
- [REQ-36] While `PYTHON_DOTENV_DISABLED` switches the installed python-dotenv off, migretti shall read no `.env` file.
  - Why: 0.11.1 behaves like this. Releases of python-dotenv before 1.2.0 do not know the switch, and migretti reads the file with them.
- [REQ-37] When several threads load `.env` files, migretti shall load them one after the other.
  - Why: without a lock, one thread can take the variables of another project for its own. An independent review found this.
- [REQ-38] If a `.env` file changes during a run, then migretti shall use its new content only for variables that are not set.
  - Why: a set variable keeps its value (REQ-32). A new process reads the new content.
- [REQ-39] If only a reference in `mg.yaml` needs a variable from another directory, then migretti shall use this variable only for references.
  - Why: a hook that mentions `MG_DATABASE_URL` or `MG_ENV` made the check accept the database of the first project. An independent review found this.
- [REQ-40] If the `.env` file of another project sets `PYTHON_DOTENV_DISABLED`, then migretti shall apply REQ-23 with the unread `.env` file of this project.
  - Why: python-dotenv then loads nothing, and the second project used the database of the first one without a message. An independent review found this.

## SYNTHESIS

### Technical Problems

1. Wait for a line on an input that may stay open (REQ-01 to REQ-04).
2. Decide about a configuration source that exists and cannot be read (REQ-06 to REQ-08).
3. Move text to the server without loss (REQ-09, REQ-10).
4. Recognise that the history of a project is in another place (REQ-11 to REQ-14).
5. Report a state to a script (REQ-15 to REQ-18).

### Solution Domains

- Timed read: the interval timer of the process ends a blocked `input` call. Buffers and replaced functions keep their effect (REQ-01, REQ-02, REQ-28).
- Fail closed where the target of the command is in doubt, continue where the caller named the target (REQ-06, REQ-07).
- Input validation at the point where a section becomes a script (REQ-09).
- Read-only search through the system catalog with a savepoint and `NOWAIT`. The checksums of the files are computed once (REQ-11, REQ-13, REQ-29).
- Save and restore of the session state instead of a reset to defaults (REQ-22). The state is read before the transaction starts, and each setting is restored in a savepoint (REQ-30, REQ-31).
- Comparison of two results: the configuration is computed with the variables of the process and with those of a new process in the same directory. Only a different target stops the command (REQ-23, REQ-24, REQ-33).
- Ownership of a value: a variable belongs to a `.env` file only while the environment still holds the object that migretti stored (REQ-23, REQ-24).
- Exit codes outside the values 1 and 2, which mean an error and a wrong option (REQ-15 to REQ-17).

### Alternatives

- Confirmation. [CHOSEN: time limit without a terminal (REQ-01, REQ-02)] [REJECTED: refuse each input that is not a terminal; it breaks scripts that pipe `yes` (REQ-02)]
- Reading the answer. [CHOSEN: `input` with a timer (REQ-28)] [REJECTED: `select` and `os.read`; an independent review showed that it loses text which Python has already buffered (REQ-28)]
- Unreadable `.env`. [CHOSEN: continue only if the environment names the database (REQ-06, REQ-07)] [REJECTED: accept a fixed database in `mg.yaml`; it is often the development database (REQ-07)] [REJECTED: always continue; the command could reach the wrong database (REQ-07)] [REJECTED: always stop; it breaks the upgrade from 0.10.0 (REQ-06)]
- Two projects in one process. [CHOSEN: stop if the target is in doubt (REQ-23)] [REJECTED: exchange the variables when the directory changes; an independent review showed that a command could change its target or lose the question for production (REQ-32)] [REJECTED: a warning only; the migrations are already in the wrong database when somebody reads it (REQ-23)] [REJECTED: a list of variables that decide the target; an independent review found seven cases in which it stopped a program without need, and one that it missed (REQ-23)]
- History in another schema. [CHOSEN: error for a missing schema that the `search_path` does not name, warning in other cases (REQ-11, REQ-13)] [REJECTED: error in each case; it stops projects with one history for each tenant (REQ-13)]
- Rollback of one migration without a profile name. [CHOSEN: describe it in the README] [REJECTED: ask a question; it breaks scripts that roll back test databases without `--yes`]
- `database` section of a profile. [CHOSEN: warning (REQ-19)] [REJECTED: merge the sections; it changes the connection of existing projects]

## VERIFICATION

The 8 combinations are Python 3.8 to 3.15 (release candidate) with PostgreSQL 14 to 19, all with the built wheel.

- [x] REQ-01: `probe_confirmation_without_terminal.py` ("an open input without an answer ends after about 60 seconds", "nothing ran in that command") passed in all 8 combinations; with 0.11.1 the command was still waiting when the probe ended it
- [x] REQ-02: `probe_confirmation_without_terminal.py` ("a piped yes runs the command", "an answer that arrives late and in parts is used") passed in all 8 combinations
- [x] REQ-03: the built wheel on a terminal: the answer `yes` after 70 seconds ran the migration, `no` ended with status 1
- [x] REQ-04: `probe_confirmation_without_terminal.py` ("a closed input is reported with the option --yes") passed in all 8 combinations
- [x] REQ-05: `probe_confirmation_without_terminal.py` ("the question works with an output that is not UTF-8") passed in all 8 combinations
- [x] REQ-06: `probe_unreadable_dotenv.py`: `mg apply` with `MG_DATABASE_URL`, with `MG_DB_HOST` and `MG_DB_NAME`, and with a variable of `mg.yaml` ran and named the file; passed in all 8 combinations, fails on 0.11.1
- [x] REQ-07: `probe_unreadable_dotenv.py`: `mg apply` ended with status 1 before the hook ran, also with a fixed host in `mg.yaml` and with a name without a host; passed in all 8 combinations
- [x] REQ-08: `probe_unreadable_dotenv.py` ("create works" for 3 kinds of unreadable files) passed in all 8 combinations, fails on 0.11.1
- [x] REQ-09: `probe_nul_character.py`: `apply`, the dry run, a non-transactional migration, a rollback and a seed were refused and nothing ran; a NUL character after the last statement does no harm; passed in all 8 combinations
- [x] REQ-10: `probe_database_encodings.py`: SQL_ASCII, LATIN1 and UTF8 with `apply`, a second run, `list`, `verify` and `down`, and `COPY` from a file of the server; passed in all 8 combinations
- [x] REQ-11: `probe_history_in_another_schema.py`: `status`, `verify`, `apply`, the dry run and `down` ended with status 1 and named the right schema, and no schema was created; passed in all 8 combinations
- [x] REQ-12: `probe_history_in_another_schema.py` ("a missing schema is created when no other history has the migrations") and `probe_tenant_history_schema.py` (second tenant with a `search_path`) passed in all 8 combinations
- [x] REQ-13: `probe_history_in_another_schema.py` ("an existing empty schema starts a separate history with a warning", "a search_path that hides the history gives a warning") and `probe_other_history_is_only_read.py` passed in all 8 combinations
- [x] REQ-14: `probe_history_in_another_schema.py` ("verify without a history stays successful and warns that it compared nothing") passed in all 8 combinations
- [x] REQ-15: `probe_status_for_scripts.py` ("0 when every file is applied") passed in all 8 combinations
- [x] REQ-16: `probe_status_for_scripts.py` ("3 while a migration is pending") passed in all 8 combinations
- [x] REQ-17: `probe_status_for_scripts.py` ("4 while a migration is unfinished", also with another one pending and with the file gone) passed in all 8 combinations
- [x] REQ-18: 48 local checkouts applied with 0.11.1 and with the built wheel: the output and exit status of `mg status` and `mg list` were equal for all 48
- [x] REQ-19: `probe_replaced_profile_keys.py` ("the lost key is named once and the command runs") passed in all 8 combinations, fails on 0.11.1
- [x] REQ-20: `probe_replaced_profile_keys.py` ("a profile with conninfo: no warning", "a set MG_DATABASE_URL: no warning") passed in all 8 combinations
- [x] REQ-21: `tests/test_public_interface.py` passed in all 8 combinations; stabilize ran 128 of 128 of its migration tests with the built wheel, with upgrades from its releases 0.32.1 and 0.33.1
- [x] REQ-22: `probe_session_pooler.py` through PgBouncer 1.26 in session mode passed in all 8 combinations, fails on 0.11.1; `tests/integration/test_session_settings.py` changed each setting that a session can change on PostgreSQL 14 to 19 and found each value again
- [x] REQ-23: `probe_random_project_pairs.py` compared 2,000 random pairs of projects with new processes, and 100,000 in a longer run, and found no other target and no stop without need; `probe_two_projects_one_process.py` checks the message and the tables in 29 cases; both passed in all 8 combinations and fail on 0.11.1
- [x] REQ-24: `probe_two_projects_one_process.py` ("a project without a database of its own uses the variable of the process", "a command for the database of a production project still asks", "a reference that only the first project can fill is filled") passed in all 8 combinations
- [x] REQ-25: `probe_dotenv_pipe.py` ("a .env that is a named pipe is read", "one command reads it once") passed in all 8 combinations, fails on 0.11.1
- [x] REQ-26: `probe_dotenv_pipe.py`: without a writer `mg apply` ended after 10 seconds, and with `MG_DATABASE_URL` it continued; a pipe that was closed without data stopped the command; passed in all 8 combinations
- [x] REQ-27: `probe_unreadable_dotenv.py` ("a file that may select a profile with its own history stops the command", "a file that may select a profile with another database stops the command", "a profile with a fixed database stops the command", "a profile named by the caller is used") passed in all 8 combinations
- [x] REQ-28: `probe_answers_of_wrapping_programs.py` passed in all 8 combinations
- [x] REQ-29: `probe_many_histories.py`: 1.3 seconds on PostgreSQL 18, best of three runs (limit 3 seconds)
- [x] REQ-30: `probe_transaction_commands.py`: a migration, a rollback and a seed chose their isolation level, and an update in the level `repeatable read` saw the rows of a writer it had waited for; passed in all 8 combinations
- [x] REQ-31: `tests/integration/test_session_settings.py`: a role that cannot restore `log_statement` and a role without access to `pg_settings` applied two migrations with one warning; passed in all 8 combinations
- [x] REQ-32: `probe_dotenv_removed_by_hook.py` ("a command keeps its profile when a hook removes the .env file") passed in all 8 combinations
- [x] REQ-33: `probe_two_projects_one_process.py` ("the question for production is not lost", "a question too many is no reason to stop", "a project without a database keeps its question for production") and `probe_random_project_pairs.py` passed in all 8 combinations
- [x] REQ-34: `probe_two_projects_one_process.py` ("a lock id of another project gives a warning", "variables that a conninfo makes useless and a lock id do not stop a project") passed in all 8 combinations
- [x] REQ-35: `probe_two_projects_one_process.py` ("a project without a database keeps its history", "a hook does not get a variable of the first project") passed in all 8 combinations
- [x] REQ-36: `tests/test_environment.py` (`test_switch_of_python_dotenv`, `test_switch_of_the_installed_python_dotenv`) passed in all 8 combinations; nine releases of python-dotenv from 0.10.5 to 1.2.5 were called with the switch, and 1.2.0 is the first one that obeys it
- [x] REQ-37: `tests/test_environment.py::test_threads_load_one_after_the_other` and `test_child_process_does_not_wait_for_a_thread_of_its_parent` passed in all 8 combinations; they fail without the lock and without the new lock in a child process
- [x] REQ-38: `tests/test_environment.py` (changed, corrected, rewritten and removed files) passed in all 8 combinations; 12,000 random pairs in which a file changed during the run gave no stop without need, and another target only where the changed project no longer names a database
- [x] REQ-39: `probe_two_projects_one_process.py` ("a hook that refers to the URL of the first project does not select its database") and `probe_random_project_pairs.py` passed in all 8 combinations; the previous candidate fails both
- [x] REQ-40: `tests/test_environment.py` (`test_switch_of_another_project`, `test_switch_in_a_nearer_file_hides_the_farther_one`) and `probe_random_project_pairs.py` passed in all 8 combinations; the previous candidate fails them
