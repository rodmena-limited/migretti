# #33: Accept a repeated marker after an empty section

- Ticket: issuedb #33
- Status: closed 2026-12-28

## EARS SPEC

- [REQ-01] If a section marker is repeated after a section of that name with SQL, then `mg apply` shall refuse the file before it executes any SQL.
  - Why: the second marker is probably a mistyped `down`, and 0.10.0 ran both sections as one.
  - Why: this line replaces #32 REQ-28 for repeated markers.
- [REQ-02] If the earlier sections with the name of a repeated marker contain no SQL, then migretti shall use the SQL after the last marker.
  - Why: three applied migrations of one project have an empty pair of markers in front of the real pair. 0.11.0 refuses them, and a new database cannot be built.
- [REQ-03] When migretti accepts a repeated marker, migretti shall read the same up SQL and down SQL from the file as migretti 0.10.0.
- [REQ-04] When migretti accepts a repeated marker, migretti shall record the same checksum for the file as migretti 0.10.0.

## SYNTHESIS

Solution domain: input validation; concept: the existing duplicate-marker check in `parse_migration_sql`, limited to the case where SQL can be lost or run in the wrong direction.

## VERIFICATION

- [x] REQ-01: `audit/evaluations/probe_repeated_marker.py` passed on PostgreSQL 14, 16, 17 and 18 with Python 3.8 to 3.14 (7 cells); on 0.10.0 this check fails
- [x] REQ-02: the same probe applied, verified, rolled back and applied again a file with an empty pair of markers; with 0.11.0 it failed
- [x] REQ-03: `tests/test_files.py` passed; the parsers of 0.10.0 and 0.11.1 read the same SQL from 3,167 local migration files, and 0.11.1 refused 3 test files that are wrong on purpose
- [x] REQ-04: the probe compared the checksum in the history with the SHA-256 of the unchanged file; `mg verify` of 0.11.1 accepts a history written by 0.10.0 (`probe_upgrade_keeps_history.py`, from 0.9.0, 0.10.0 and 0.11.0)
