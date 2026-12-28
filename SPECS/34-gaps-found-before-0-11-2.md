# #34: Close the known gaps in release 0.11.2

- Ticket: issuedb #34
- Status: in-progress

## EARS SPEC

- [REQ-01] While standard input is not a terminal, if no answer arrives within 60 seconds, then migretti shall exit with status 1 before it connects.
  - Why: a production command without `--yes` waited without a limit in automated runs. 60 seconds leave time for a person who types into a program without a terminal.
- [REQ-02] While standard input is not a terminal, when the line `yes` arrives in time, migretti shall run the command.
  - Why: scripts that pipe the answer work with 0.10.0.
- [REQ-03] While standard input is a terminal, migretti shall wait for the answer without a time limit.
- [REQ-04] If standard input is closed, then migretti shall exit with status 1 and name the option `--yes`.
- [REQ-05] The confirmation question of migretti shall use only ASCII characters around the environment name.
  - Why: an output that is not UTF-8 stopped the command with an encoding error before the question.
- [REQ-06] If a `.env` file cannot be read and `MG_DATABASE_URL` is already set, then migretti shall log a warning that names the file and continue.
  - Why: 0.10.0 did not read a `.env` file outside the tree of the installed package. 0.11.0 and 0.11.1 stop with "Permission denied".
- [REQ-07] If a `.env` file cannot be read and `MG_DATABASE_URL` is not set, then commands that connect shall exit with status 1 and name the file.
  - Why: the unread file can name another database than a `.env` file further up. The variable is already set if the environment or a nearer `.env` file sets it.
- [REQ-08] If a `.env` file cannot be read, then `mg create` shall still create the migration file.
- [REQ-09] If SQL that is due to run contains a NUL character, then migretti shall exit with status 1 before it executes any SQL.
  - Why: the client library ends the text at this character. migretti ran the first part and recorded the whole migration.
- [REQ-10] When migretti opens a connection without a configured client encoding, migretti shall set the client encoding to `UTF8`.
  - Why: in a `SQL_ASCII` database the names of schemas and migrations arrived as bytes, and `mg apply` failed.
- [REQ-11] If `history_schema` names a missing schema and another history has a matching checksum, then migretti shall exit with status 1 without changes.
  - Why: a typing error in the name created the schema and ran each migration again.
- [REQ-12] If `history_schema` names a missing schema and no other history has a matching checksum, then `mg apply` shall create the schema.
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

## SYNTHESIS

### Technical Problems

1. Wait for a line on an input that may stay open (REQ-01 to REQ-04).
2. Decide about a configuration source that exists and cannot be read (REQ-06 to REQ-08).
3. Move text to the server without loss (REQ-09, REQ-10).
4. Recognise that the history of a project is in another place (REQ-11 to REQ-14).
5. Report a state to a script (REQ-15 to REQ-18).

### Solution Domains

- Timed read: `select` on the file descriptor, one byte at a time, so that a second question can read its own answer (REQ-01, REQ-02).
- Fail closed where the target of the command is in doubt, continue where the caller named the target (REQ-06, REQ-07).
- Input validation at the point where a section becomes a script (REQ-09).
- Read-only search through the system catalog with a savepoint and `NOWAIT` (REQ-11, REQ-13).
- Exit codes outside the values 1 and 2, which mean an error and a wrong option (REQ-15 to REQ-17).

### Alternatives

- Confirmation. [CHOSEN: time limit without a terminal (REQ-01, REQ-02)] [REJECTED: refuse each input that is not a terminal; it breaks scripts that pipe `yes` (REQ-02)]
- Unreadable `.env`. [CHOSEN: continue only with `MG_DATABASE_URL` (REQ-06, REQ-07)] [REJECTED: always continue; the command could reach the wrong database (REQ-07)] [REJECTED: always stop; it breaks the upgrade from 0.10.0 (REQ-06)]
- History in another schema. [CHOSEN: error for a missing schema, warning in other cases (REQ-11, REQ-13)] [REJECTED: error in each case; it stops projects with one history for each tenant (REQ-13)]
- Rollback of one migration without a profile name. [CHOSEN: describe it in the README] [REJECTED: ask a question; it breaks scripts that roll back test databases without `--yes`]
- `database` section of a profile. [CHOSEN: warning (REQ-19)] [REJECTED: merge the sections; it changes the connection of existing projects]

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
- [ ] REQ-08: not verified yet
- [ ] REQ-09: not verified yet
- [ ] REQ-10: not verified yet
- [ ] REQ-11: not verified yet
- [ ] REQ-12: not verified yet
- [ ] REQ-13: not verified yet
- [ ] REQ-14: not verified yet
- [ ] REQ-15: not verified yet
- [ ] REQ-16: not verified yet
- [ ] REQ-17: not verified yet
- [ ] REQ-18: not verified yet
- [ ] REQ-19: not verified yet
- [ ] REQ-20: not verified yet
- [ ] REQ-21: not verified yet
