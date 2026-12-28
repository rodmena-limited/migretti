import argparse


def cmd_prompt(args: argparse.Namespace) -> None:
    """Print instructions for AI agents."""
    prompt = """# Migretti - Database Migration Tool Guide

You are an AI agent using `migretti` (mg) to manage database migrations for a Python/PostgreSQL project.

## Core Rules
1. **Migrations Directory**: All SQL files reside in `migrations/`. Do not create them manually; use `mg create`.
2. **File Format**: Each file has a ULID prefix. Content is split into `-- migrate: up` and `-- migrate: down`.
3. **Atomicity**: Each migration runs in a transaction that migretti controls. Do not write `BEGIN`, `COMMIT` or `ROLLBACK`. Savepoints (`SAVEPOINT`, `RELEASE`, `ROLLBACK TO`) work. Use the `-- migrate: no-transaction` header for `CREATE INDEX CONCURRENTLY`.
4. **Session state**: The role and all settings are reset after each migration. Repeat `SET search_path` or `SET ROLE` in each file that needs it.
5. **Applied files**: Do not edit a migration that is already applied. Create a new one.
6. **Configuration**: Managed via `mg.yaml` or `MG_DATABASE_URL`. `history_schema` in `mg.yaml` names the schema of the history tables.

## Command Reference

### Setup
- `mg init`: Initialize a new project (creates `mg.yaml` and `migrations/`).

### Development
- `mg create <name>`: Generate a new migration file.
  - *Example*: `mg create add_users_table`
  - *Action*: After running, read the generated file, edit the SQL in `up` and `down` sections.
- `mg apply`: Apply all pending migrations.
- `mg status`: Check which migrations are applied/pending. `mg status --check` exits with 0 if all are applied, 3 if one is pending and 4 if one is unfinished.
- `mg verify`: Verify checksums of applied migrations against disk.

### Rollback
- `mg down`: Rollback the last applied migration.
- `mg rollback <n>`: Rollback the last N migrations (N must be >= 1; prompts unless `--yes`).
- Rolling back a migration with no `down` SQL is refused unless `--allow-missing-down` is passed.

### Recovery
A failed or interrupted non-transactional migration has the status `failed`, `running` or `rolling_back` and blocks `apply` and `rollback`. Inspect the database first, then use one of these commands:
- `mg fix <id> --applied`: The change is completely in place. Mark the migration as applied. On an applied migration this updates only the checksum.
- `mg fix <id> --remove`: The change is completely undone. Make the migration pending again.

### Advanced
- `mg apply --dry-run`: Run all pending migrations in one transaction and roll it back. Hooks do not run.
  Note: this is not read-only. Sequences advance, and locks are held until the last migration is checked.
- `mg apply --env prod` or `mg --env prod apply`: Target an environment profile from `mg.yaml` (both orders work).
  An `--env` name that is not defined in `mg.yaml` is an error.
- `mg apply --allow-out-of-order`: Apply migrations that sort before already-applied ones (after branch merges).
- `mg squash <name>`: Combine all pending migrations into one file.

## Typical Workflow for Agent
1. Check current status: `mg status`
2. Create migration: `mg create <description>`
3. Read file: `cat migrations/<generated_file>.sql`
4. Write SQL: Edit the file with UP/DOWN logic.
5. Apply: `mg apply`
6. Verify: `mg status`
"""
    print(prompt)
