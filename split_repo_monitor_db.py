############################################################################################################################
#
# Repo Monitor DB Splitter
#
# Split the GitHub Repo Monitor SQLite database into section databases.
#
# This utility reads the existing monolithic repo monitor database and writes separate SQLite files for monitor state,
# commit history, pull requests, signatures, users, cache data, discovery state, and legacy/unmapped tables. It preserves
# source table schemas and indexes, validates row counts after copying, and leaves the source database untouched.
#
# Core Features:
# - Uses the same default split file names as discord_bot.py
# - Preserves source CREATE TABLE and CREATE INDEX definitions
# - Copies AUTOINCREMENT sequence values where needed
# - Validates row counts and SQLite quick checks after migration
# - Supports dry-run planning and explicit replacement of previous split outputs
#
# Important Note: Stop the bot before switching it to the split files. The splitter can read a WAL database, but the
# cleanest operational cutover is to stop the writer, run this script, then start the updated bot.
#
# Repo Monitor DB Splitter v1.00
# Split repo_monitor.db into section-specific SQLite databases

# Last Updated: 2026-04-28 20:35:27
#
# ## Release Notes ##
#
# v1.00 - Initial splitter for repo monitor database section files
#
############################################################################################################################

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import traceback
from datetime import datetime
from pathlib import Path
from scanner_config import load_settings
from typing import Any


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DB_FILE = "db/repo_monitor.db"

SECTION_SUFFIXES = {
    "state": "_state",
    "commits": "_commits",
    "pulls": "_pulls",
    "signatures": "_signatures",
    "users": "_users",
    "cache": "_cache",
    "discovery": "_discovery",
    "legacy": "_legacy",
}

SECTION_ENV_KEYS = {
    "state": "DB_STATE_FILE",
    "commits": "DB_COMMITS_FILE",
    "pulls": "DB_PRS_FILE",
    "signatures": "DB_SIGNATURES_FILE",
    "users": "DB_USERS_FILE",
    "cache": "DB_CACHE_FILE",
    "discovery": "DB_DISCOVERY_FILE",
    "legacy": "DB_LEGACY_FILE",
}

SECTION_TABLES = {
    "state": ("repo_state",),
    "commits": ("sent_notifications", "commit_stats", "commit_files"),
    "pulls": ("pr_state", "pr_notifications", "pr_status_history", "pr_files"),
    "signatures": (
        "game_signatures",
        "game_signature_refs",
        "game_signature_file_scans",
        "game_signature_repo_scans",
    ),
    "users": ("discovered_users",),
    "cache": ("api_cache",),
    "discovery": ("known_repos", "discovery_state"),
    "legacy": (),
}

TABLE_SECTION = {
    table: section
    for section, tables in SECTION_TABLES.items()
    for table in tables
}


def pause_if_interactive(prompt: str = "") -> None:
    """Pause only when this script is run from an interactive console."""
    try:
        if sys.stdin is not None and sys.stdin.isatty():
            input(prompt)
    except (EOFError, OSError):
        return


def resolve_path(value: str | Path, base_dir: Path = SCRIPT_DIR) -> Path:
    """Resolve a possibly relative path against the script directory."""
    path = Path(value)
    if not path.is_absolute():
        path = base_dir / path
    return path


def derive_split_paths(source_path: Path, env_vars: dict[str, str]) -> dict[str, Path]:
    """Return output paths that match discord_bot.py split defaults and overrides."""
    paths: dict[str, Path] = {}
    for section, suffix in SECTION_SUFFIXES.items():
        override_key = SECTION_ENV_KEYS[section]
        override = env_vars.get(override_key, "").strip()
        if override:
            paths[section] = resolve_path(override)
        else:
            paths[section] = source_path.with_name(f"{source_path.stem}{suffix}{source_path.suffix}")
    return paths


def quote_identifier(identifier: str) -> str:
    """Quote a SQLite identifier."""
    return '"' + identifier.replace('"', '""') + '"'


def connect_source(path: Path) -> sqlite3.Connection:
    """Open the source DB read-only while still seeing WAL contents."""
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.execute("PRAGMA query_only=ON")
    return conn


def connect_output(path: Path) -> sqlite3.Connection:
    """Open a destination DB for migration writes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    """Return True when a table exists."""
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def get_table_names(conn: sqlite3.Connection) -> list[str]:
    """Return user table names from the source DB."""
    rows = conn.execute(
        """SELECT name
           FROM sqlite_master
           WHERE type = 'table'
             AND name NOT LIKE 'sqlite_%'
           ORDER BY name"""
    ).fetchall()
    return [str(row[0]) for row in rows]


def get_row_count(conn: sqlite3.Connection, table: str) -> int:
    """Return row count for a table."""
    return int(conn.execute(f"SELECT COUNT(*) FROM {quote_identifier(table)}").fetchone()[0])


def section_for_table(table: str) -> str:
    """Return the destination section for a table."""
    return TABLE_SECTION.get(table, "legacy")


def group_tables_by_section(source: sqlite3.Connection) -> dict[str, list[str]]:
    """Group existing source tables by destination DB section."""
    grouped = {section: [] for section in SECTION_SUFFIXES}
    for table in get_table_names(source):
        grouped[section_for_table(table)].append(table)
    return grouped


def get_create_sql(source: sqlite3.Connection, object_type: str, name: str) -> str:
    """Return CREATE SQL for a SQLite object."""
    row = source.execute(
        "SELECT sql FROM sqlite_master WHERE type = ? AND name = ?",
        (object_type, name),
    ).fetchone()
    return str(row[0] or "") if row else ""


def get_indexes_for_table(source: sqlite3.Connection, table: str) -> list[str]:
    """Return explicit index CREATE SQL statements for a table."""
    rows = source.execute(
        """SELECT sql
           FROM sqlite_master
           WHERE type = 'index'
             AND tbl_name = ?
             AND sql IS NOT NULL
           ORDER BY name""",
        (table,),
    ).fetchall()
    return [str(row[0]) for row in rows if row[0]]


def get_triggers_for_table(source: sqlite3.Connection, table: str) -> list[str]:
    """Return trigger CREATE SQL statements for a table."""
    rows = source.execute(
        """SELECT sql
           FROM sqlite_master
           WHERE type = 'trigger'
             AND tbl_name = ?
             AND sql IS NOT NULL
           ORDER BY name""",
        (table,),
    ).fetchall()
    return [str(row[0]) for row in rows if row[0]]


def get_table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    """Return visible table column names in source order."""
    rows = conn.execute(f"PRAGMA table_info({quote_identifier(table)})").fetchall()
    return [str(row[1]) for row in rows]


def copy_table_rows(source: sqlite3.Connection, dest: sqlite3.Connection, table: str, batch_size: int) -> int:
    """Copy all rows for one table and return the copied row count."""
    columns = get_table_columns(source, table)
    if not columns:
        return 0

    column_sql = ", ".join(quote_identifier(column) for column in columns)
    placeholders = ", ".join("?" for _ in columns)
    select_sql = f"SELECT {column_sql} FROM {quote_identifier(table)}"
    insert_sql = f"INSERT INTO {quote_identifier(table)} ({column_sql}) VALUES ({placeholders})"

    copied = 0
    cursor = source.execute(select_sql)
    while True:
        rows = cursor.fetchmany(batch_size)
        if not rows:
            break
        dest.executemany(insert_sql, rows)
        copied += len(rows)
    return copied


def copy_sqlite_sequence(source: sqlite3.Connection, dest: sqlite3.Connection, tables: list[str]) -> None:
    """Preserve AUTOINCREMENT sequence values for copied tables."""
    if not table_exists(source, "sqlite_sequence") or not table_exists(dest, "sqlite_sequence"):
        return

    for table in tables:
        row = source.execute(
            "SELECT seq FROM sqlite_sequence WHERE name = ?",
            (table,),
        ).fetchone()
        if row is None:
            continue
        dest.execute("DELETE FROM sqlite_sequence WHERE name = ?", (table,))
        dest.execute("INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", (table, row[0]))


def sqlite_family(path: Path) -> list[Path]:
    """Return a SQLite DB path and its WAL/SHM sidecars."""
    return [path, path.with_name(path.name + "-wal"), path.with_name(path.name + "-shm")]


def remove_sqlite_family(path: Path) -> None:
    """Remove a destination DB and SQLite sidecars."""
    for candidate in sqlite_family(path):
        if candidate.exists():
            candidate.unlink()


def ensure_outputs_available(paths: dict[str, Path], replace: bool) -> None:
    """Fail early if output DBs already exist and replacement was not requested."""
    existing = [
        candidate
        for path in paths.values()
        for candidate in sqlite_family(path)
        if candidate.exists()
    ]
    if existing and not replace:
        formatted = "\n".join(f"  - {path}" for path in existing)
        raise RuntimeError(
            "Split output files already exist. Re-run with --replace to overwrite them:\n"
            f"{formatted}"
        )


def validate_output_paths(source_path: Path, paths: dict[str, Path]) -> None:
    """Protect the source DB and catch duplicate destination settings."""
    source_resolved = source_path.resolve()
    seen: dict[Path, str] = {}
    for section, path in paths.items():
        resolved = path.resolve()
        if resolved == source_resolved:
            raise RuntimeError(
                f"Output path for section '{section}' points at the source DB: {path}"
            )
        if resolved in seen:
            raise RuntimeError(
                f"Sections '{seen[resolved]}' and '{section}' both point at the same output DB: {path}"
            )
        seen[resolved] = section


def build_plan(source: sqlite3.Connection, output_paths: dict[str, Path]) -> dict[str, dict[str, Any]]:
    """Build a migration plan with row counts for display and validation."""
    grouped = group_tables_by_section(source)
    plan: dict[str, dict[str, Any]] = {}
    for section, tables in grouped.items():
        plan[section] = {
            "path": output_paths[section],
            "tables": {table: get_row_count(source, table) for table in tables},
        }
    return plan


def print_plan(plan: dict[str, dict[str, Any]]) -> None:
    """Print a compact migration plan."""
    print("[PLAN] Repo monitor DB split:")
    for section, info in plan.items():
        print(f"  {section}: {info['path']}")
        tables = info["tables"]
        if not tables:
            print("    (no source tables)")
            continue
        for table, count in tables.items():
            print(f"    {table}: {count} rows")


def migrate_section(
    source: sqlite3.Connection,
    section: str,
    tables: list[str],
    output_path: Path,
    batch_size: int,
) -> dict[str, int]:
    """Write one destination section DB and return copied row counts."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    temp_path = output_path.with_name(f"{output_path.stem}.split_tmp_{timestamp}{output_path.suffix}")
    remove_sqlite_family(temp_path)

    copied_counts: dict[str, int] = {}
    try:
        dest = connect_output(temp_path)
        try:
            for table in tables:
                create_sql = get_create_sql(source, "table", table)
                if not create_sql:
                    raise RuntimeError(f"Missing CREATE TABLE SQL for {table}")
                dest.execute(create_sql)
                copied_counts[table] = copy_table_rows(source, dest, table, batch_size)

            copy_sqlite_sequence(source, dest, tables)

            for table in tables:
                for index_sql in get_indexes_for_table(source, table):
                    dest.execute(index_sql)
                for trigger_sql in get_triggers_for_table(source, table):
                    dest.execute(trigger_sql)

            dest.commit()
            quick_check = dest.execute("PRAGMA quick_check").fetchone()[0]
            if quick_check != "ok":
                raise RuntimeError(f"{section} quick_check failed: {quick_check}")
        finally:
            dest.close()

        output_path.parent.mkdir(parents=True, exist_ok=True)
        os.replace(temp_path, output_path)
        return copied_counts
    except Exception:
        remove_sqlite_family(temp_path)
        raise


def migrate_database(
    source_path: Path,
    output_paths: dict[str, Path],
    replace: bool,
    dry_run: bool,
    batch_size: int,
    skip_source_quick_check: bool,
) -> None:
    """Run the database split migration."""
    if not source_path.exists():
        raise FileNotFoundError(f"Source DB not found: {source_path}")
    validate_output_paths(source_path, output_paths)

    source = connect_source(source_path)
    try:
        if not skip_source_quick_check:
            quick_check = source.execute("PRAGMA quick_check").fetchone()[0]
            if quick_check != "ok":
                raise RuntimeError(f"Source DB quick_check failed: {quick_check}")

        plan = build_plan(source, output_paths)
        print_plan(plan)
        if dry_run:
            print("[DRY RUN] No output files were written.")
            return

        ensure_outputs_available(output_paths, replace)
        if replace:
            for output_path in output_paths.values():
                remove_sqlite_family(output_path)

        for section, info in plan.items():
            tables = list(info["tables"].keys())
            copied_counts = migrate_section(source, section, tables, info["path"], batch_size)
            for table, expected_count in info["tables"].items():
                copied_count = copied_counts.get(table, 0)
                if copied_count != expected_count:
                    raise RuntimeError(
                        f"Row-count mismatch for {table}: copied {copied_count}, expected {expected_count}"
                    )
            print(f"[OK] Wrote {section}: {info['path']}")

        print("[DONE] Split database files created successfully.")
    finally:
        source.close()


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    env_vars = load_settings(SCRIPT_DIR)
    default_source = resolve_path(env_vars.get("DB_FILE", DEFAULT_DB_FILE))

    parser = argparse.ArgumentParser(
        description="Split repo_monitor.db into section-specific SQLite databases.",
    )
    parser.add_argument(
        "--source",
        default=str(default_source),
        help="Source monolithic SQLite DB. Defaults to DB_FILE from .env or db/repo_monitor.db.",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Overwrite existing split output DB files and sidecars.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the split plan without writing output DB files.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Rows copied per batch. Defaults to 1000.",
    )
    parser.add_argument(
        "--skip-source-quick-check",
        action="store_true",
        help="Skip PRAGMA quick_check on the source DB.",
    )
    return parser.parse_args()


def main() -> None:
    """Script entry point."""
    args = parse_args()
    env_vars = load_settings(SCRIPT_DIR)
    source_path = resolve_path(args.source)
    output_paths = derive_split_paths(source_path, env_vars)
    migrate_database(
        source_path=source_path,
        output_paths=output_paths,
        replace=bool(args.replace),
        dry_run=bool(args.dry_run),
        batch_size=max(1, int(args.batch_size)),
        skip_source_quick_check=bool(args.skip_source_quick_check),
    )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        error_msg = "\n" + "=" * 80 + "\n"
        error_msg += "[CRITICAL ERROR] Script crashed with unhandled exception:\n"
        error_msg += "=" * 80 + "\n"
        error_msg += f"Exception Type: {type(exc).__name__}\n"
        error_msg += f"Exception Message: {exc}\n"
        error_msg += f"\nFull Traceback:\n{traceback.format_exc()}"
        error_msg += "=" * 80 + "\n"
        print(error_msg)

        crash_log_path = SCRIPT_DIR / f"split_repo_monitor_db_crash_{timestamp}.log"
        try:
            crash_log_path.write_text(error_msg, encoding="utf-8")
            print(f"Crash log saved to: {crash_log_path}")
        except Exception as log_exc:
            print(f"Could not write crash log: {log_exc}")

        pause_if_interactive("Press Enter to close...")
        raise
