"""
Discord Bot for GitHub Repo Monitor with Translation Support
Posts to both original and translated channels.
Also includes integrated GitHub repo monitoring.
Last Updated: 2026-11-08
Translation failures skip the optional English copy and preserve original delivery.
"""

import asyncio
import base64
import csv
import hashlib
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
import traceback
import zipfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from datetime import datetime, timezone, timedelta
from enum import Enum
from pathlib import Path
from threading import Condition, Lock, local
from typing import Any, Optional

import aiohttp
import discord
import requests
from discord.ext import commands, tasks
from scanner_config import load_settings, pr_alert_matches
from github_credentials import TokenPool, load_token_entries


# ── Logging framework (review #6) ────────────────────────────────────────────
# The codebase uses a [TAG] message convention (e.g. "[API ERROR] ..."). Rather
# than rewrite 200+ call sites by hand, every print() was renamed to _log_print(),
# which maps the bracket tag to a real logging level. This yields levels,
# timestamps, and one place to control verbosity (LOG_LEVEL env var), while
# preserving the existing message format and all call-site arguments.
_LOG_LEVEL_NAME = os.environ.get("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, _LOG_LEVEL_NAME, logging.INFO),
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("repo_monitor")

# Order matters: check the most severe tags first.
_LOG_TAG_LEVELS = (
    ("CRITICAL", logging.CRITICAL),
    ("FATAL", logging.CRITICAL),
    ("ERROR", logging.ERROR),
    ("WARN", logging.WARNING),
    ("WARNING", logging.WARNING),
    ("DEBUG", logging.DEBUG),
)


def _log_print(*args, **kwargs) -> None:
    """Drop-in replacement for the builtin print(), routed through logging.

    Only severity words inside the leading bracketed tag set the level.
    Other messages log at INFO. Console-only kwargs (sep/end/flush/file)
    are accepted and ignored so existing call sites keep working unchanged.
    """
    sep = kwargs.get("sep", " ")
    message = sep.join(str(a) for a in args)
    tag = re.match(r"\s*\[([^\]\r\n]+)\]", message)
    severity_words = tag.group(1).upper().split() if tag else ()
    level = logging.INFO
    for needle, lvl in _LOG_TAG_LEVELS:
        if needle in severity_words:
            level = lvl
            break
    logger.log(level, message)


def pause_if_interactive(prompt: str = "", announce_skip: bool = False) -> bool:
    """Pause for console input only when stdin is interactive."""
    try:
        interactive = sys.stdin is not None and sys.stdin.isatty()
    except Exception:
        interactive = False

    if not interactive:
        if announce_skip:
            _log_print("[INFO] No interactive console detected; skipping pause.")
        return False

    try:
        input(prompt)
        return True
    except (EOFError, OSError):
        if announce_skip:
            _log_print("[INFO] Console input is unavailable; skipping pause.")
        return False


def parse_bool_flag(value: str | bool | int | None) -> bool:
    """Parse common boolean flag values from config or .env."""
    return str(value).strip().lower() in ("true", "1", "yes", "on")


def _warn_if_on_event_loop(context: str) -> None:
    """Warn if a blocking call is about to run on the Discord event loop thread (review #20)."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return  # not on an event-loop thread — safe to block
    _log_print(f"[BLOCKING WARN] {context} is running on the event loop thread; this blocks the bot")


# Load .env file
def load_env_file():
    return load_settings(Path(__file__).resolve().parent)


def get_env_text(name: str, default: str = "") -> str:
    """Get a string env value with a safe default."""
    value = env_vars.get(name)
    if value is None:
        return default
    return str(value)


def get_env_bool(name: str, default: bool = False) -> bool:
    """Get a boolean env value with a safe default."""
    value = env_vars.get(name)
    if value is None or str(value).strip() == "":
        return default
    return parse_bool_flag(value)


def get_env_int(name: str, default: int) -> int:
    """Get an integer env value, falling back to a default on invalid input."""
    value = env_vars.get(name)
    if value is None or str(value).strip() == "":
        return default
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        _log_print(f"[CONFIG] Invalid integer for {name}: {value}. Using default {default}.")
        return default


def get_env_float(name: str, default: float) -> float:
    """Get a float env value, falling back to a default on invalid input."""
    value = env_vars.get(name)
    if value is None or str(value).strip() == "":
        return default
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        _log_print(f"[CONFIG] Invalid float for {name}: {value}. Using default {default}.")
        return default


def get_env_optional_int(name: str) -> Optional[int]:
    """Get an optional integer env value."""
    value = env_vars.get(name)
    if value is None or str(value).strip() == "":
        return None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        _log_print(f"[CONFIG] Invalid integer for {name}: {value}. Ignoring this setting.")
        return None


def get_ignore_before_date_text() -> str:
    """Load the ignore-before cutoff text, including the misspelled legacy alias."""
    value = get_env_text("IGNORE_BEFORE_DATE", "").strip()
    if "IGNORE_BEFORE_DATE" in env_vars:
        return value

    alias = get_env_text("IGNORE_BEOFRE_DATE", "").strip()
    if alias:
        _log_print("[CONFIG] Using IGNORE_BEOFRE_DATE; prefer IGNORE_BEFORE_DATE in new configs.")
        return alias

    return ""


def parse_ignore_before_date(value: str | None) -> Optional[datetime]:
    """Parse cutoff dates like '2026,04,25' into UTC."""
    raw_value = str(value or "").strip().strip('"').strip("'")
    if not raw_value:
        return None

    lowered = raw_value.lower()
    if lowered in ("none", "off", "false", "0", "disabled"):
        return None

    date_match = re.fullmatch(r"(\d{4})\s*[-,/]\s*(\d{1,2})\s*[-,/]\s*(\d{1,2})", raw_value)
    if date_match:
        year, month, day = (int(part) for part in date_match.groups())
        try:
            return datetime(year, month, day, tzinfo=timezone.utc)
        except ValueError as exc:
            raise ValueError("Invalid IGNORE_BEFORE_DATE; use YYYY,MM,DD or leave it blank to disable.") from exc

    # Relative cutoffs remain accepted for existing configs, but the preferred form is YYYY,MM,DD.
    now = datetime.now(timezone.utc)
    relative_match = re.fullmatch(
        r"(\d+(?:\.\d+)?)\s*(seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h|days?|d|weeks?|w)(?:\s+ago)?",
        lowered,
    )
    if relative_match:
        amount = float(relative_match.group(1))
        unit = relative_match.group(2)
        if unit.startswith(("second", "sec")) or unit == "s":
            return now - timedelta(seconds=amount)
        if unit.startswith(("minute", "min")) or unit == "m":
            return now - timedelta(minutes=amount)
        if unit.startswith(("hour", "hr")) or unit == "h":
            return now - timedelta(hours=amount)
        if unit.startswith("day") or unit == "d":
            return now - timedelta(days=amount)
        if unit.startswith("week") or unit == "w":
            return now - timedelta(weeks=amount)

    if lowered == "yesterday":
        return now - timedelta(days=1)

    if lowered == "today":
        return now.replace(hour=0, minute=0, second=0, microsecond=0)

    try:
        parsed = datetime.fromisoformat(raw_value.replace("Z", "+00:00"))
    except ValueError:
        parsed = None

    if parsed is None:
        raise ValueError("Invalid IGNORE_BEFORE_DATE; use YYYY,MM,DD or leave it blank to disable.")

    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_schedule_minutes(value: str | None, default: list[int]) -> list[int]:
    """Parse comma-separated minute values used for scheduled quiet windows."""
    raw_value = str(value or "").strip()
    if not raw_value:
        return default

    if raw_value.startswith("*/"):
        try:
            step = int(raw_value[2:])
            if step <= 0 or step > 60:
                raise ValueError
            return list(range(0, 60, step))
        except ValueError:
            _log_print(f"[CONFIG] Invalid minute schedule '{raw_value}'. Using default {default}.")
            return default

    minutes: list[int] = []
    for raw_part in raw_value.split(","):
        part = raw_part.strip()
        if not part:
            continue
        try:
            minute = int(part)
        except ValueError:
            _log_print(f"[CONFIG] Invalid minute value '{part}'. Using default {default}.")
            return default
        if minute < 0 or minute > 59:
            _log_print(f"[CONFIG] Minute value '{part}' is outside 0-59. Using default {default}.")
            return default
        minutes.append(minute)

    return sorted(set(minutes)) if minutes else default


env_vars = load_env_file()
SCANNER_NAME = get_env_text("SCANNER_NAME", "GitHub Repo Monitor")
PR_FEED_NAME = get_env_text("PR_FEED_NAME", SCANNER_NAME)
HIGH_PRIORITY_EXPORT_NAME = get_env_text("HIGH_PRIORITY_EXPORT_NAME", "high_priority")
if not re.fullmatch(r"[A-Za-z0-9_-]+", HIGH_PRIORITY_EXPORT_NAME):
    raise ValueError("HIGH_PRIORITY_EXPORT_NAME must be a plain file stem.")


# ================================
# GitHub Monitoring Configuration
# ================================
REPO_LIST_FILE = get_env_text("REPO_LIST_FILE", "repositories.txt")
DB_FILE = get_env_text("DB_FILE", "db/repo_monitor.db")
DB_SPLIT_ENABLED = get_env_bool("DB_SPLIT_ENABLED", True)
DB_SPLIT_SECTION_SUFFIXES = {
    "state": "_state",
    "commits": "_commits",
    "pulls": "_pulls",
    "signatures": "_signatures",
    "users": "_users",
    "cache": "_cache",
    "discovery": "_discovery",
    "legacy": "_legacy",
}
DB_SPLIT_SECTION_ENV_KEYS = {
    "state": "DB_STATE_FILE",
    "commits": "DB_COMMITS_FILE",
    "pulls": "DB_PRS_FILE",
    "signatures": "DB_SIGNATURES_FILE",
    "users": "DB_USERS_FILE",
    "cache": "DB_CACHE_FILE",
    "discovery": "DB_DISCOVERY_FILE",
    "legacy": "DB_LEGACY_FILE",
}
DB_SPLIT_SECTION_TABLES = {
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
DB_TABLE_SECTION = {
    table: section
    for section, tables in DB_SPLIT_SECTION_TABLES.items()
    for table in tables
}
POLL_INTERVAL_SECONDS = get_env_int("POLL_INTERVAL_SECONDS", 120)
MAX_WORKERS = get_env_int("MAX_WORKERS", 10)
GITHUB_API_BASE = "https://api.github.com"
GITHUB_TOKEN_ROTATION_ENABLED = get_env_bool("GITHUB_TOKEN_ROTATION_ENABLED", False)
GITHUB_MIN_REQUEST_INTERVAL_SECONDS = get_env_float("GITHUB_MIN_REQUEST_INTERVAL_SECONDS", 0.25)
SECONDARY_RATE_LIMIT_COOLDOWN_SECONDS = get_env_int("SECONDARY_RATE_LIMIT_COOLDOWN_SECONDS", 60)
RATE_LIMIT_LOG_INTERVAL_SECONDS = get_env_int("RATE_LIMIT_LOG_INTERVAL_SECONDS", 30)
GITHUB_AUTH_PAUSE_SECONDS = max(60, min(3600, get_env_int("GITHUB_AUTH_PAUSE_SECONDS", 300)))
IGNORE_BEFORE_DATE_TEXT = get_ignore_before_date_text()
IGNORE_BEFORE_DATETIME = parse_ignore_before_date(IGNORE_BEFORE_DATE_TEXT)
LOG_IGNORED_OLD_ACTIVITY = get_env_bool("LOG_IGNORED_OLD_ACTIVITY", False)
SQLITE_BUSY_TIMEOUT_MS = max(1000, get_env_int("SQLITE_BUSY_TIMEOUT_MS", 30000))
SQLITE_DB_JOURNAL_MODE = get_env_text("SQLITE_DB_JOURNAL_MODE", "WAL").strip().upper()
SQLITE_DB_SYNCHRONOUS = get_env_text("SQLITE_DB_SYNCHRONOUS", "NORMAL").strip().upper()
SQLITE_WAL_AUTOCHECKPOINT_PAGES = max(1, get_env_int("SQLITE_WAL_AUTOCHECKPOINT_PAGES", 250))
SQLITE_GLOBAL_CHECKPOINT_ENABLED = get_env_bool("SQLITE_GLOBAL_CHECKPOINT_ENABLED", True)
SQLITE_GLOBAL_CHECKPOINT_INTERVAL_SECONDS = max(
    60,
    get_env_int("SQLITE_GLOBAL_CHECKPOINT_INTERVAL_SECONDS", 900),
)
SQLITE_GLOBAL_CHECKPOINT_MODE = get_env_text("SQLITE_GLOBAL_CHECKPOINT_MODE", "TRUNCATE").strip().upper()
SQLITE_GLOBAL_CHECKPOINT_ON_STARTUP = get_env_bool("SQLITE_GLOBAL_CHECKPOINT_ON_STARTUP", True)
SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT = get_env_bool(
    "SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT",
    True,
)
SQLITE_SIGNATURE_WAL_CHECKPOINT_INTERVAL_SECONDS = max(
    0,
    get_env_int("SQLITE_SIGNATURE_WAL_CHECKPOINT_INTERVAL_SECONDS", 60),
)
SQLITE_SIGNATURE_WAL_CHECKPOINT_MODE = get_env_text("SQLITE_SIGNATURE_WAL_CHECKPOINT_MODE", "FULL").strip().upper()
SQLITE_SIGNATURE_JOURNAL_MODE = get_env_text("SQLITE_SIGNATURE_JOURNAL_MODE", SQLITE_DB_JOURNAL_MODE).strip().upper()
SQLITE_SIGNATURE_SYNCHRONOUS = get_env_text("SQLITE_SIGNATURE_SYNCHRONOUS", SQLITE_DB_SYNCHRONOUS).strip().upper()

# Quiet windows prevent the repo scanner from competing with other scheduled GitHub work.
GITHUB_SCAN_BLOCKER_ENABLED = get_env_bool("GITHUB_SCAN_BLOCKER_ENABLED", False)
GITHUB_SCAN_BLOCKER_MINUTES = parse_schedule_minutes(
    get_env_text("GITHUB_SCAN_BLOCKER_MINUTES", "0,10,20,30,40,50"),
    [0, 10, 20, 30, 40, 50],
)
GITHUB_SCAN_BLOCKER_BEFORE_SECONDS = max(0, get_env_int("GITHUB_SCAN_BLOCKER_BEFORE_SECONDS", 30))
GITHUB_SCAN_BLOCKER_AFTER_SECONDS = max(0, get_env_int("GITHUB_SCAN_BLOCKER_AFTER_SECONDS", 120))

# Owner/account metadata scans reduce per-repo GitHub calls for large repo lists.
OWNER_SCAN_ENABLED = get_env_bool("OWNER_SCAN_ENABLED", True)
OWNER_SCAN_PAGE_SIZE = max(1, min(100, get_env_int("OWNER_SCAN_PAGE_SIZE", 100)))
OWNER_SCAN_MAX_PAGES = max(1, get_env_int("OWNER_SCAN_MAX_PAGES", 10))
OWNER_SCAN_PAGE_DELAY_SECONDS = max(0.0, get_env_float("OWNER_SCAN_PAGE_DELAY_SECONDS", 0.15))
OWNER_SCAN_CACHE_SECONDS = max(0, get_env_int("OWNER_SCAN_CACHE_SECONDS", 120))
REPO_UNAVAILABLE_COOLDOWN_HOURS = max(0.0, get_env_float("REPO_UNAVAILABLE_COOLDOWN_HOURS", 24.0))
REPO_UNAVAILABLE_LOG_INTERVAL_SECONDS = max(0, get_env_int("REPO_UNAVAILABLE_LOG_INTERVAL_SECONDS", 3600))
GITHUB_SERIALIZE_MONITOR_CYCLES = get_env_bool("GITHUB_SERIALIZE_MONITOR_CYCLES", True)
DISCORD_POST_DELAY_SECONDS = max(0.0, get_env_float("DISCORD_POST_DELAY_SECONDS", 1.0))

# PR monitoring settings
PR_MONITORING_ENABLED = get_env_bool("PR_MONITORING_ENABLED", True)
PR_CHECK_INTERVAL_SECONDS = get_env_int("PR_CHECK_INTERVAL_SECONDS", 300)
PR_FETCH_PER_REPO = max(1, min(100, get_env_int("PR_FETCH_PER_REPO", 20)))
PR_MARK_DELETED_ENABLED = get_env_bool("PR_MARK_DELETED_ENABLED", False)
PR_FULL_SCAN_INTERVAL_HOURS = max(0.0, get_env_float("PR_FULL_SCAN_INTERVAL_HOURS", 6.0))
PR_FILES_FETCH_MAX_PAGES = max(1, get_env_int("PR_FILES_FETCH_MAX_PAGES", 3))
LBADDREPO_MAX_REPOS = max(1, get_env_int("LBADDREPO_MAX_REPOS", 25))
LBADDREPO_INCLUDE_FORKS = get_env_bool("LBADDREPO_INCLUDE_FORKS", False)
LBADDREPO_INCLUDE_ARCHIVED = get_env_bool("LBADDREPO_INCLUDE_ARCHIVED", False)

# Discovery settings
DISCOVERY_ENABLED = get_env_bool("DISCOVERY_ENABLED", True)
DISCOVERY_INTERVAL_HOURS = max(1, get_env_int("DISCOVERY_INTERVAL_HOURS", 1))
DISCOVERY_QUERY = get_env_text("DISCOVERY_QUERY", '')
SEARCH_URL = "https://api.github.com/search/code"


def parse_discovery_terms(value: str) -> list[str]:
    """Parse literal comma/semicolon-separated terms without accepting search qualifiers."""
    terms: list[str] = []
    seen: set[str] = set()
    for raw in re.split(r"[,;]", value):
        term = " ".join(raw.strip().strip('\"\'').split())
        if not term:
            continue
        if len(term) > 80 or not all(char.isalnum() or char in " -_" for char in term):
            raise ValueError("Discovery terms must be words or phrases of at most 80 characters.")
        if term.casefold() not in seen:
            terms.append(term)
            seen.add(term.casefold())
    if len(terms) > 12:
        raise ValueError("Use at most 12 discovery terms per setting to bound search traffic.")
    return terms


DISCOVERY_KEYWORDS = parse_discovery_terms(get_env_text("DISCOVERY_KEYWORDS", ""))
DISCOVERY_CONTEXT_TERMS = parse_discovery_terms(
    get_env_text("DISCOVERY_CONTEXT_TERMS", ""),
)
if DISCOVERY_KEYWORDS and not DISCOVERY_CONTEXT_TERMS:
    raise ValueError("DISCOVERY_CONTEXT_TERMS cannot be empty when keyword discovery is enabled.")
DISCOVERY_MAX_PAGES = max(1, min(10, get_env_int("DISCOVERY_MAX_PAGES", 1)))
DISCOVERY_MAX_CANDIDATES_PER_QUERY = max(1, min(1000, get_env_int("DISCOVERY_MAX_CANDIDATES_PER_QUERY", 30)))
DISCOVERY_MAX_NEW_REPOS = max(1, min(500, get_env_int("DISCOVERY_MAX_NEW_REPOS", 25)))
DISCOVERY_MAX_SECONDS = max(10, get_env_int("DISCOVERY_MAX_SECONDS", 90))

# Signature discovery settings
SIG_SCAN_PER_PAGE = max(1, min(100, get_env_int("SIG_SCAN_PER_PAGE", 100)))
SIG_SCAN_MAX_SEARCH_PAGES = max(1, get_env_int("SIG_SCAN_MAX_SEARCH_PAGES", 1))
SIG_SCAN_MAX_REPOS_PER_REFRESH = max(0, get_env_int("SIG_SCAN_MAX_REPOS_PER_REFRESH", 0))
SIG_SCAN_SEARCH_FILE_QUALIFIER = get_env_text("SIG_SCAN_SEARCH_FILE_QUALIFIER", "").strip()
SIG_SCAN_DELAY_SECONDS = max(0.0, get_env_float("SIG_SCAN_DELAY_SECONDS", 0.25))
SIG_SCAN_CONTEXT_LINES = max(0, get_env_int("SIG_SCAN_CONTEXT_LINES", 3))
SIG_SCAN_ASSIGNMENT_SCAN_CHARS = max(250, get_env_int("SIG_SCAN_ASSIGNMENT_SCAN_CHARS", 6000))
SIG_SCAN_FRAGMENT_FIRST = get_env_bool("SIG_SCAN_FRAGMENT_FIRST", True)
SIG_SCAN_MAX_FILE_FETCHES_PER_REPO = max(0, get_env_int("SIG_SCAN_MAX_FILE_FETCHES_PER_REPO", 12))
SIG_SCAN_MAX_FILE_FETCHES_PER_REFRESH = max(0, get_env_int("SIG_SCAN_MAX_FILE_FETCHES_PER_REFRESH", 80))
SIG_SCAN_MAX_COOLDOWN_WAITS = max(0, get_env_int("SIG_SCAN_MAX_COOLDOWN_WAITS", 2))
SIG_SCAN_MAX_COOLDOWN_WAIT_SECONDS = max(0, get_env_int("SIG_SCAN_MAX_COOLDOWN_WAIT_SECONDS", 75))
SIG_SCAN_ALL_DELAY_SECONDS = max(
    0.0,
    get_env_float("SIG_SCAN_ALL_DELAY_SECONDS", max(SIG_SCAN_DELAY_SECONDS, 2.25)),
)
SIG_SCAN_ALL_MAX_COOLDOWN_WAITS = max(0, get_env_int("SIG_SCAN_ALL_MAX_COOLDOWN_WAITS", 20))
SIG_SCAN_ALL_MAX_COOLDOWN_WAIT_SECONDS = max(0, get_env_int("SIG_SCAN_ALL_MAX_COOLDOWN_WAIT_SECONDS", 900))
SIG_ALERTS_ENABLED = get_env_bool("SIG_ALERTS_ENABLED", False)
SIG_ALERT_SUPPRESS_FIRST_SCAN_REPOS = get_env_bool("SIG_ALERT_SUPPRESS_FIRST_SCAN_REPOS", True)
SIG_ALERT_CHECK_INTERVAL_SECONDS = max(300, get_env_int("SIG_ALERT_CHECK_INTERVAL_SECONDS", 3600))
SIG_ALERT_POST_DELAY_SECONDS = max(0.0, get_env_float("SIG_ALERT_POST_DELAY_SECONDS", 0.75))
SIG_SCAN_PARSER_VERSION = "4"
LBSIGS_PAGE_SIZE = max(1, min(20, get_env_int("LBSIGS_PAGE_SIZE", 10)))

# GitHub Token Pool
def load_github_token_pool() -> list[str]:
    """Load ten numbered slots, with legacy-file compatibility and deduplication."""
    return [token for _, token in load_token_entries(env_vars)]

GITHUB_TOKEN_POOL = load_github_token_pool()
GITHUB_TOKEN_SLOT_NAMES = {token: name for name, token in load_token_entries(env_vars)}
GITHUB_TOKEN = GITHUB_TOKEN_POOL[0] if GITHUB_TOKEN_POOL else ""

# Thread-local storage for per-thread SQLite connections
_thread_local = local()

# Discord Bot Configuration
DISCORD_BOT_TOKEN = get_env_text("DISCORD_BOT_TOKEN", "")
DISCORD_GUILD_ID = get_env_optional_int("DISCORD_GUILD_ID")

# Authorized Users (can add multiple: AUTHORIZED_USER_1, AUTHORIZED_USER_2, etc.)
def load_authorized_users() -> set[int]:
    """Load authorized user IDs from env vars."""
    users = set()
    # Check for numbered entries
    for i in range(1, 50):
        key = f"AUTHORIZED_USER_{i}"
        if env_vars.get(key):
            try:
                users.add(int(env_vars[key]))
            except ValueError:
                pass
    # Also check single entry for backward compatibility
    if env_vars.get("AUTHORIZED_USER"):
        try:
            users.add(int(env_vars["AUTHORIZED_USER"]))
        except ValueError:
            pass
    return users

AUTHORIZED_USERS = load_authorized_users()

# SECURITY (review #4): when no authorized users are configured, deny by default
# (fail closed). Set ALLOW_UNCONFIGURED_AUTH=true to opt into the old open-access
# dev/testing behavior.
ALLOW_UNCONFIGURED_AUTH = parse_bool_flag(env_vars.get("ALLOW_UNCONFIGURED_AUTH"))
if not AUTHORIZED_USERS and not ALLOW_UNCONFIGURED_AUTH:
    _log_print(
        "[AUTH][WARN] No AUTHORIZED_USER* configured — privileged commands are DENIED. "
        "Set AUTHORIZED_USER_1=<discord_id> (recommended), or ALLOW_UNCONFIGURED_AUTH=true to allow everyone."
    )

# Channel IDs
CHANNEL_DEV_FEED = get_env_optional_int("CHANNEL_DEV_FEED")
CHANNEL_PR_FEED = get_env_optional_int("CHANNEL_PR_FEED")
CHANNEL_PR_MERGES = get_env_optional_int("CHANNEL_PR_MERGES")
CHANNEL_DELETED_PRS = get_env_optional_int("CHANNEL_DELETED_PRS")
CHANNEL_ADDED_USER = get_env_optional_int("CHANNEL_ADDED_USER")
CHANNEL_SIG_FEED = get_env_optional_int("CHANNEL_SIG_FEED") or get_env_optional_int("CHANNEL_SIGNATURES")
CHANNEL_EN_DEV = get_env_optional_int("CHANNEL_EN_DEV")
CHANNEL_EN_PR = get_env_optional_int("CHANNEL_EN_PR")

# Translation Settings
TRANSLATION_ENABLED = get_env_bool("TRANSLATION_ENABLED", True)
TRANSLATION_PROVIDER = get_env_text("TRANSLATION_PROVIDER", "libretranslate")  # libretranslate, google, argos
LIBRETRANSLATE_URL = get_env_text("LIBRETRANSLATE_URL", "https://libretranslate.de/translate")

# Discord Webhook Settings
DISCORD_WEBHOOK_URL = get_env_text("DISCORD_WEBHOOK_URL", "")
PR_DISCORD_WEBHOOK_URL = get_env_text("PR_DISCORD_WEBHOOK", "")
PR_MERGES_DISCORD_WEBHOOK_URL = (
    get_env_text("PR_MERGES_DISCORD_WEBHOOK", "")
    or get_env_text("PR_MERGES_DISCORD_WEBHOOK_URL", "")
)
DELETED_PRS_DISCORD_WEBHOOK_URL = (
    get_env_text("DELETED_PRS_DISCORD_WEBHOOK", "")
    or get_env_text("DELETED_PRS_DISCORD_WEBHOOK_URL", "")
)
ADDED_USER_DISCORD_WEBHOOK_URL = (
    get_env_text("ADDED_USER_DISCORD_WEBHOOK", "")
    or get_env_text("ADDED_USER_DISCORD_WEBHOOK_URL", "")
)
SIG_DISCORD_WEBHOOK_URL = (
    get_env_text("SIG_DISCORD_WEBHOOK", "")
    or get_env_text("SIG_DISCORD_WEBHOOK_URL", "")
    or get_env_text("SIGNATURES_DISCORD_WEBHOOK", "")
    or get_env_text("SIGNATURES_DISCORD_WEBHOOK_URL", "")
)
DELETED_PRS_CHANNEL_CONFLICTS_PR_FEED = (
    CHANNEL_DELETED_PRS is not None
    and CHANNEL_PR_FEED is not None
    and CHANNEL_DELETED_PRS == CHANNEL_PR_FEED
)
DELETED_PRS_WEBHOOK_CONFLICTS_PR_FEED = bool(
    DELETED_PRS_DISCORD_WEBHOOK_URL
    and PR_DISCORD_WEBHOOK_URL
    and DELETED_PRS_DISCORD_WEBHOOK_URL == PR_DISCORD_WEBHOOK_URL
)
ENABLE_DISCORD_WEBHOOK = get_env_bool("ENABLE_DISCORD_WEBHOOK", True)
ERROR_DISCORD_WEBHOOK = get_env_text("ERROR_DISCORD_WEBHOOK", "")
ERROR_DISCORD_WEBHOOK_URL_IGNORED = get_env_text("ERROR_DISCORD_WEBHOOK_URL", "")
DISCORD_WEBHOOK_TIMEOUT_SECONDS = get_env_int("DISCORD_WEBHOOK_TIMEOUT_SECONDS", 10)
DISCORD_CRASH_MENTION_MESSAGE = env_vars.get(
    "DISCORD_CRASH_MENTION_MESSAGE",
    "The GitHub Repo Monitor Discord bot has crashed."
)


def get_webhook_id(webhook_url: str) -> str:
    """Return only the public webhook ID from a Discord webhook URL."""
    match = re.search(r"/api/webhooks/(\d+)/", webhook_url or "")
    if match:
        return match.group(1)
    return ""


def format_channel_mention(channel_id: Optional[int]) -> str:
    """Format a Discord channel ID as a clickable mention for bot responses."""
    return f"<#{channel_id}>" if channel_id else "`not configured`"


def format_channel_log(channel_id: Optional[int]) -> str:
    """Format a Discord channel ID for console logs."""
    return str(channel_id) if channel_id else "not configured"


def format_webhook_log(webhook_url: str) -> str:
    """Format a webhook destination without exposing the webhook token."""
    if not webhook_url:
        return "not configured"
    webhook_id = get_webhook_id(webhook_url)
    return webhook_id if webhook_id else "configured"


def format_webhook_route_text(webhook_url: str) -> str:
    """Format a webhook destination for a Discord route-check response."""
    if not webhook_url:
        return "`not configured`"
    webhook_id = get_webhook_id(webhook_url)
    return f"`{webhook_id}`" if webhook_id else "`configured`"


def get_route_rows() -> list[tuple[str, Optional[int], str]]:
    """Return configured Discord delivery rows for route checks and startup logs."""
    return [
        ("Dev feed", CHANNEL_DEV_FEED, DISCORD_WEBHOOK_URL),
        ("PR feed", CHANNEL_PR_FEED, PR_DISCORD_WEBHOOK_URL),
        ("PR merges", CHANNEL_PR_MERGES, PR_MERGES_DISCORD_WEBHOOK_URL),
        (
            "Deleted PRs",
            None if DELETED_PRS_CHANNEL_CONFLICTS_PR_FEED else CHANNEL_DELETED_PRS,
            "" if DELETED_PRS_WEBHOOK_CONFLICTS_PR_FEED else DELETED_PRS_DISCORD_WEBHOOK_URL,
        ),
        ("Added users", CHANNEL_ADDED_USER, ADDED_USER_DISCORD_WEBHOOK_URL),
        ("Signature alerts", CHANNEL_SIG_FEED, SIG_DISCORD_WEBHOOK_URL),
        ("EN dev", CHANNEL_EN_DEV, ""),
        ("EN PR", CHANNEL_EN_PR, ""),
    ]


def get_route_conflict_warnings() -> list[str]:
    """Return warnings for route reuse that can cause confusing Discord delivery."""
    warnings: list[str] = []
    dedicated_channels = [
        ("PR merges", CHANNEL_PR_MERGES),
        ("Deleted PRs", CHANNEL_DELETED_PRS),
        ("Added users", CHANNEL_ADDED_USER),
        ("Signature alerts", CHANNEL_SIG_FEED),
    ]
    dedicated_webhooks = [
        ("PR merges", PR_MERGES_DISCORD_WEBHOOK_URL),
        ("Deleted PRs", DELETED_PRS_DISCORD_WEBHOOK_URL),
        ("Added users", ADDED_USER_DISCORD_WEBHOOK_URL),
        ("Signature alerts", SIG_DISCORD_WEBHOOK_URL),
    ]

    for label, channel_id in dedicated_channels:
        if channel_id and CHANNEL_PR_FEED and channel_id == CHANNEL_PR_FEED:
            warnings.append(f"{label} channel matches PR feed channel {channel_id}.")

    seen_channels: dict[int, str] = {}
    for label, channel_id in dedicated_channels:
        if not channel_id:
            continue
        previous = seen_channels.get(channel_id)
        if previous:
            warnings.append(f"{label} channel matches {previous} channel {channel_id}.")
        else:
            seen_channels[channel_id] = label

    for label, webhook_url in dedicated_webhooks:
        if webhook_url and PR_DISCORD_WEBHOOK_URL and webhook_url == PR_DISCORD_WEBHOOK_URL:
            warnings.append(f"{label} webhook matches PR feed webhook {format_webhook_log(webhook_url)}.")

    seen_webhooks: dict[str, str] = {}
    for label, webhook_url in dedicated_webhooks:
        if not webhook_url:
            continue
        previous = seen_webhooks.get(webhook_url)
        if previous:
            warnings.append(f"{label} webhook matches {previous} webhook {format_webhook_log(webhook_url)}.")
        else:
            seen_webhooks[webhook_url] = label

    return warnings


def build_routecheck_message(route_warnings: Optional[list[str]] = None) -> str:
    """Build the owner-only route-check command response."""
    lines = ["**Discord Route Check**"]
    for label, channel_id, webhook_url in get_route_rows():
        lines.append(
            f"{label} -> channel {format_channel_mention(channel_id)}, "
            f"webhook {format_webhook_route_text(webhook_url)}"
        )

    lines.extend([
        "",
        "**PR Status Routing**",
        "New/updated/open/rejected -> PR feed",
        "Merged -> PR merges when configured, otherwise PR feed",
        "Deleted -> Deleted PRs only",
    ])

    warnings = route_warnings if route_warnings is not None else get_route_conflict_warnings()
    if warnings:
        lines.append("")
        lines.append("**Warnings**")
        lines.extend(f"- {warning}" for warning in warnings)

    return trim_discord_message("\n".join(lines))

# Colors for embeds
COLORS = {
    "commit_normal": 0x00BFFF,    # Deep sky blue
    "commit_new_repo": 0x00FF00,  # Green
    "commit_delete": 0xFF0000,    # Red
    "commit_rollback": 0xFFA500,  # Orange
    "commit_update": 0x9B59B6,    # Purple
    "pr_new": 0x9B59B6,           # Purple
    "pr_merged": 0xC0C0C0,        # Silver
    "pr_rejected": 0x000000,      # Black
    "pr_updated": 0x3498DB,       # Blue
    "pr_open": 0x2ECC71,          # Green
    "pr_deleted": 0xE74C3C,       # Red
    "added_user": 0x2ECC71,       # Green
    "sig_new": 0xF1C40F,          # Yellow
}

# Pagination tracking
top_developers_pages = {}  # message_id -> (page, developers_data)

# Export settings
LBEXPORT_DEFAULT_DAYS = 1
LBEXPORT_MAX_DAYS = 7
LBEXPORT_BACKFILL_MAX_DAYS = max(1, get_env_int("LBEXPORT_BACKFILL_MAX_DAYS", LBEXPORT_MAX_DAYS))
LBEXPORT_BACKFILL_MAX_ITEMS = max(1, get_env_int("LBEXPORT_BACKFILL_MAX_ITEMS", 100))
LBEXPORT_BACKFILL_DELAY_SECONDS = max(0.0, get_env_float("LBEXPORT_BACKFILL_DELAY_SECONDS", 0.25))
LBEXPORT_SCHEMA_VERSION = "2"
LBEXPORT_BASE_COLUMNS = ["url", "repo", "author", "description", "comments"]
LBEXPORT_REPO_COLUMNS = [
    "url",
    "repo",
    "author",
    "description",
    "comments",
    "commit_title",
    "commit_message_first_line",
    "commit_message_body",
    "changed_files",
    "changed_file_paths",
    "additions",
    "deletions",
    "patch_url",
    "diff_url",
    "commit_date",
    "observed_at",
    "branch_or_ref",
    "is_merge_commit",
    "parent_count",
    "commit_sha_full",
    "commit_sha_short",
    "api_keywords",
    "priority_hint",
]
LBEXPORT_PR_COLUMNS = [
    "url",
    "repo",
    "author",
    "description",
    "comments",
    "pr_number",
    "pr_title",
    "pr_body_first_500",
    "state",
    "merged",
    "draft",
    "created_at",
    "updated_at",
    "closed_at",
    "merged_at",
    "base_branch",
    "head_branch",
    "labels",
    "changed_files",
    "additions",
    "deletions",
    "merge_commit_sha",
    "latest_state_transition",
    "previous_seen_state",
    "current_seen_state",
    "api_keywords",
    "priority_hint",
]
LBEXPORT_COLUMNS_BY_TYPE = {
    "repo": LBEXPORT_REPO_COLUMNS,
    "pr": LBEXPORT_PR_COLUMNS,
    "merges": LBEXPORT_PR_COLUMNS,
    "deleted": LBEXPORT_PR_COLUMNS,
    "newrepos": LBEXPORT_BASE_COLUMNS + ["observed_at", "priority_hint"],
}
LBEXPORT_LATEST_PR_COLUMNS = [
    "url",
    "repo",
    "pr_number",
    "pr_title",
    "latest_state",
    "merged",
    "draft",
    "latest_observed_at",
    "previous_seen_state",
    "latest_state_transition",
    "base_branch",
    "head_branch",
    "labels",
    "priority_hint",
]
LBEXPORT_API_WATCH_COLUMNS = [
    "url",
    "repo",
    "kind",
    "title",
    "matched_keywords",
    "changed_file_paths",
    "observed_at",
    "priority_hint",
]
LBEXPORT_CHANGED_FILE_COLUMNS = [
    "url",
    "repo",
    "kind",
    "sha_or_pr",
    "file_path",
    "status",
    "additions",
    "deletions",
    "patch_url",
    "raw_url",
    "matched_keywords",
]
LBEXPORT_HIGH_PRIORITY_COLUMNS = [
    "url",
    "repo",
    "kind",
    "title",
    "state_or_sha",
    "matched_keywords",
    "changed_file_paths",
    "observed_at",
    "priority_hint",
]
LBEXPORT_DIRECT_UPLOAD_MAX_BYTES = 7_500_000
LBEXPORT_ALL_TYPES = ["pr", "repo", "merges", "deleted", "newrepos"]
LBEXPORT_TYPE_ALIASES = {
    "all": "all",
    "bundle": "all",
    "each": "all",
    "everything": "all",
    "mass": "all",
    "pr": "pr",
    "prs": "pr",
    "pull": "pr",
    "pulls": "pr",
    "pullrequest": "pr",
    "pullrequests": "pr",
    "repo": "repo",
    "repos": "repo",
    "commit": "repo",
    "commits": "repo",
    "update": "repo",
    "updates": "repo",
    "merge": "merges",
    "merges": "merges",
    "merged": "merges",
    "deleted": "deleted",
    "delete": "deleted",
    "deletedpr": "deleted",
    "deletedprs": "deleted",
    "newrepo": "newrepos",
    "newrepos": "newrepos",
    "discovered": "newrepos",
    "discoveries": "newrepos",
    "addedrepo": "newrepos",
    "addedrepos": "newrepos",
}
LBEXPORT_LABELS = {
    "all": "all review source categories",
    "pr": "PR updates",
    "repo": "repo commit updates",
    "merges": "merged PRs",
    "deleted": "deleted PRs",
    "newrepos": "newly discovered repos",
}





def parse_export_list(value: str, default: list[str]) -> list[str]:
    """Parse comma, semicolon, or newline separated export settings."""
    raw_value = str(value or "").strip()
    if not raw_value:
        return list(default)
    items = [part.strip() for part in re.split(r"[,;\r\n]+", raw_value) if part.strip()]
    return items or list(default)


LBEXPORT_API_KEYWORDS = parse_export_list(
    get_env_text("LBEXPORT_API_KEYWORDS", ""),
    [],
)
LBEXPORT_HIGH_PRIORITY_REPOS = parse_export_list(
    get_env_text("LBEXPORT_HIGH_PRIORITY_REPOS", ""),
    [],
)
LBEXPORT_PUBLIC_API_PATH_HINTS = parse_export_list(get_env_text("LBEXPORT_PUBLIC_API_PATH_HINTS"), [])
PR_PRIORITY_REPOS = {item.casefold() for item in parse_export_list(get_env_text("PR_PRIORITY_REPOS"), [])}
PR_PRIORITY_STATES = {item.casefold() for item in parse_export_list(get_env_text("PR_PRIORITY_STATES", "new;merged;open;pr"), [])}
PR_ALERT_TERMS = parse_export_list(get_env_text("PR_ALERT_TERMS"), [])
SIG_SCAN_SEARCH_TERMS = parse_export_list(get_env_text("SIG_SCAN_SEARCH_TERMS"), [])
SIG_SCAN_METHODS = parse_export_list(get_env_text("SIG_SCAN_METHODS"), [])
SIG_SCAN_METHOD_PATTERN = "|".join(re.escape(name) for name in SIG_SCAN_METHODS) or "(?!)"
SIG_ALIAS_FIELDS = parse_export_list(get_env_text("SIG_ALIAS_FIELDS"), ["Name", "Key", "Id", "Title", "Label"])

PROFILE_REPOS = parse_export_list(get_env_text("REPOSITORIES"), [])
LBEXPORT_HIGH_PRIORITY_REPO_KEYS = {repo.lower() for repo in LBEXPORT_HIGH_PRIORITY_REPOS}


def normalize_lbexport_type(value: str | None) -> Optional[str]:
    """Normalize a user-facing lbexport category."""
    token = re.sub(r"[^a-z]", "", str(value or "").strip().lower())
    if not token:
        return None
    return LBEXPORT_TYPE_ALIASES.get(token)


def parse_lbexport_args(args: tuple[str, ...]) -> dict[str, Any]:
    """Parse lbexport command arguments into a bounded export window."""
    export_type = "pr"
    days = LBEXPORT_DEFAULT_DAYS
    since_date: datetime | None = None

    for raw_arg in args:
        arg = str(raw_arg or "").strip()
        if not arg:
            continue

        lowered = arg.lower()
        if lowered in ("help", "usage", "?"):
            return {"help": True}

        normalized_type = normalize_lbexport_type(arg)
        if normalized_type:
            export_type = normalized_type
            continue

        date_match = re.fullmatch(r"(\d{4})[-,/](\d{1,2})[-,/](\d{1,2})", arg)
        if date_match:
            year, month, day = (int(part) for part in date_match.groups())
            try:
                since_date = datetime(year, month, day, tzinfo=timezone.utc)
            except ValueError:
                return {"error": f"Invalid export date: `{arg}`."}
            continue

        try:
            days = int(arg)
        except ValueError:
            valid = "all, pr, repo, merges, deleted"
            return {"error": f"Unknown lbexport argument `{arg}`. Use one of: {valid}."}

    now = datetime.now(timezone.utc)
    capped = False

    if since_date is not None:
        if since_date > now:
            return {"error": "Export start date cannot be in the future."}
        oldest_allowed = now - timedelta(days=LBEXPORT_MAX_DAYS)
        if since_date < oldest_allowed:
            since_date = oldest_allowed
            capped = True
        window_label = f"since {since_date.strftime('%Y-%m-%d')}"
        return {
            "help": False,
            "export_type": export_type,
            "since": since_date,
            "window_label": window_label,
            "capped": capped,
        }

    if days < 1:
        days = 1
    if days > LBEXPORT_MAX_DAYS:
        days = LBEXPORT_MAX_DAYS
        capped = True

    since = now - timedelta(days=days)
    day_label = "day" if days == 1 else "days"
    return {
        "help": False,
        "export_type": export_type,
        "since": since,
        "window_label": f"last {days} {day_label}",
        "capped": capped,
    }


def parse_unix_timestamp(value: str) -> tuple[Optional[datetime], Optional[str]]:
    """Parse a Unix timestamp in seconds or milliseconds into UTC."""
    raw_value = str(value or "").strip()
    if not re.fullmatch(r"\d{9,13}", raw_value):
        return None, f"Invalid Unix timestamp `{value}`. Use seconds, such as `1714320000`."

    try:
        timestamp_value = int(raw_value)
        if timestamp_value > 9_999_999_999:
            timestamp_value = timestamp_value // 1000
        parsed = datetime.fromtimestamp(timestamp_value, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None, f"Invalid Unix timestamp `{value}`."

    return parsed, None


def parse_lbexportsince_args(args: tuple[str, ...]) -> dict[str, Any]:
    """Parse lbexportsince arguments into a Unix timestamp export window."""
    filtered_args = [str(arg or "").strip() for arg in args if str(arg or "").strip()]
    if not filtered_args or filtered_args[0].lower() in ("help", "usage", "?"):
        return {"help": True}

    since, error = parse_unix_timestamp(filtered_args[0])
    if error:
        return {"error": error}
    if since is None:
        return {"error": "Missing Unix timestamp."}

    export_type = "all"
    for raw_arg in filtered_args[1:]:
        normalized_type = normalize_lbexport_type(raw_arg)
        if normalized_type:
            export_type = normalized_type
            continue
        return {"error": f"Unknown lbexportsince argument `{raw_arg}`. Use one of: all, pr, repo, merges, deleted."}

    now = datetime.now(timezone.utc)
    capped = False
    if since > now:
        return {"error": "Export start timestamp cannot be in the future."}
    oldest_allowed = now - timedelta(days=LBEXPORT_MAX_DAYS)
    if since < oldest_allowed:
        since = oldest_allowed
        capped = True

    return {
        "help": False,
        "export_type": export_type,
        "since": since,
        "window_label": f"since Unix {int(since.timestamp())}",
        "capped": capped,
    }


def parse_lbbackfill_args(args: tuple[str, ...]) -> dict[str, Any]:
    """Parse lbbackfill command arguments into a safe bounded repull window."""
    backfill_type = "all"
    days = LBEXPORT_MAX_DAYS
    limit = LBEXPORT_BACKFILL_MAX_ITEMS
    since_date: datetime | None = None
    force = False
    days_seen = False
    limit_seen = False

    for raw_arg in args:
        arg = str(raw_arg or "").strip()
        if not arg:
            continue

        lowered = arg.lower()
        if lowered in ("help", "usage", "?"):
            return {"help": True}
        if lowered in ("force", "--force", "refresh", "repull"):
            force = True
            continue

        normalized_type = normalize_lbexport_type(arg)
        if normalized_type:
            if normalized_type in ("merges", "deleted"):
                backfill_type = "pr"
            elif normalized_type == "newrepos":
                return {"error": "`newrepos` has no GitHub detail endpoint to backfill. Use `repo`, `pr`, or `all`."}
            else:
                backfill_type = normalized_type
            continue

        date_match = re.fullmatch(r"(\d{4})[-,/](\d{1,2})[-,/](\d{1,2})", arg)
        if date_match:
            year, month, day = (int(part) for part in date_match.groups())
            try:
                since_date = datetime(year, month, day, tzinfo=timezone.utc)
            except ValueError:
                return {"error": f"Invalid backfill date: `{arg}`."}
            days_seen = True
            continue

        try:
            number_value = int(arg)
        except ValueError:
            return {"error": f"Unknown lbbackfill argument `{arg}`. Use: days/date, all|repo|pr, optional limit, optional force."}

        if not days_seen:
            days = number_value
            days_seen = True
        elif not limit_seen:
            limit = number_value
            limit_seen = True
        else:
            return {"error": f"Extra numeric lbbackfill argument `{arg}`."}

    now = datetime.now(timezone.utc)
    capped = False
    if since_date is not None:
        if since_date > now:
            return {"error": "Backfill start date cannot be in the future."}
        oldest_allowed = now - timedelta(days=LBEXPORT_BACKFILL_MAX_DAYS)
        if since_date < oldest_allowed:
            since_date = oldest_allowed
            capped = True
        window_label = f"since {since_date.strftime('%Y-%m-%d')}"
        since = since_date
    else:
        if days < 1:
            days = 1
        if days > LBEXPORT_BACKFILL_MAX_DAYS:
            days = LBEXPORT_BACKFILL_MAX_DAYS
            capped = True
        since = now - timedelta(days=days)
        day_label = "day" if days == 1 else "days"
        window_label = f"last {days} {day_label}"

    if limit < 1:
        limit = 1
    if limit > LBEXPORT_BACKFILL_MAX_ITEMS:
        limit = LBEXPORT_BACKFILL_MAX_ITEMS
        capped = True

    return {
        "help": False,
        "backfill_type": backfill_type,
        "since": since,
        "window_label": window_label,
        "limit": limit,
        "force": force,
        "capped": capped,
    }


def get_lbexport_columns(export_type: str | None = None, columns: list[str] | None = None) -> list[str]:
    """Return the CSV schema for an lbexport category."""
    if columns:
        return columns
    return LBEXPORT_COLUMNS_BY_TYPE.get(str(export_type or ""), LBEXPORT_BASE_COLUMNS)


def build_lbexport_csv(
    rows: list[dict],
    export_type: str | None = None,
    columns: list[str] | None = None,
) -> str:
    """Build a CSV attachment body for lbexport rows."""
    fieldnames = get_lbexport_columns(export_type, columns)
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        writer.writerow({column: row.get(column, "") for column in fieldnames})
    return output.getvalue()


def build_lbexport_file(csv_text: str, filename_base: str) -> tuple[discord.File, bool]:
    """Create a Discord file, zipping large CSV exports."""
    csv_bytes = csv_text.encode("utf-8-sig")
    if len(csv_bytes) <= LBEXPORT_DIRECT_UPLOAD_MAX_BYTES:
        return discord.File(io.BytesIO(csv_bytes), filename=f"{filename_base}.csv"), False

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{filename_base}.csv", csv_bytes)
    zip_buffer.seek(0)
    return discord.File(zip_buffer, filename=f"{filename_base}.zip"), True


def build_lbexport_summary_csv(
    rows_by_type: dict[str, list[dict]],
    derived_counts: dict[str, int],
    generated_at: str,
    generated_at_unix: int,
) -> str:
    """Build summary.csv for an all-category review export."""
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["category", "label", "rows", "export_schema_version", "generated_at", "generated_at_unix"])
    for export_type in LBEXPORT_ALL_TYPES:
        rows = rows_by_type.get(export_type, [])
        writer.writerow([
            export_type,
            LBEXPORT_LABELS.get(export_type, export_type),
            len(rows),
            LBEXPORT_SCHEMA_VERSION,
            generated_at,
            generated_at_unix,
        ])
    for category, row_count in derived_counts.items():
        writer.writerow([category, category, row_count, LBEXPORT_SCHEMA_VERSION, generated_at, generated_at_unix])
    return output.getvalue()


def build_lbexport_context_csv(
    since: Optional[datetime],
    export_run_at: datetime,
    window_label: str,
    export_type: str,
) -> str:
    """Build export_context.csv with high-water timestamps for chained exports."""
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["key", "value"])
    writer.writerow(["export_type", export_type])
    writer.writerow(["window_label", window_label])
    writer.writerow(["since_iso", since.isoformat() if since else ""])
    writer.writerow(["since_unix", int(since.timestamp()) if since else ""])
    writer.writerow(["generated_at", export_run_at.strftime("%Y-%m-%d %H:%M:%S")])
    writer.writerow(["generated_at_unix", int(export_run_at.timestamp())])
    writer.writerow(["next_since_command", f"!lbexportsince {int(export_run_at.timestamp())} {export_type}"])
    return output.getvalue()


def build_lbexport_bundle_file(
    rows_by_type: dict[str, list[dict]],
    filename_base: str,
    monitor: Optional["GitHubMonitor"] = None,
    since: Optional[datetime] = None,
    window_label: str = "",
    export_run_at: Optional[datetime] = None,
    export_type: str = "all",
) -> discord.File:
    """Create one ZIP attachment containing one CSV per export category."""
    export_run_at = export_run_at or datetime.now(timezone.utc).replace(microsecond=0)
    generated_at = export_run_at.strftime("%Y-%m-%d %H:%M:%S")
    generated_at_unix = int(export_run_at.timestamp())
    derived_files: dict[str, tuple[list[dict], list[str]]] = {}
    raw_payloads: dict[str, str] = {}
    summary_markdown = ""

    if monitor is not None and since is not None:
        latest_pr_rows = monitor.get_latest_pr_state_export_rows(since, export_run_at)
        changed_file_rows = monitor.get_changed_files_index_rows(since, export_run_at)
        api_watch_rows = monitor.get_api_watch_hit_rows(rows_by_type, changed_file_rows)
        high_priority_rows = monitor.get_high_priority_rows(rows_by_type)
        derived_files = {
            "latest_pr_state.csv": (latest_pr_rows, LBEXPORT_LATEST_PR_COLUMNS),
            "api_watch_hits.csv": (api_watch_rows, LBEXPORT_API_WATCH_COLUMNS),
            "changed_files_index.csv": (changed_file_rows, LBEXPORT_CHANGED_FILE_COLUMNS),
            f"{HIGH_PRIORITY_EXPORT_NAME}.csv": (high_priority_rows, LBEXPORT_HIGH_PRIORITY_COLUMNS),
        }
        raw_payloads = monitor.get_raw_export_payloads(since, export_run_at)
        summary_markdown = monitor.build_lbexport_summary_markdown(
            rows_by_type,
            {
                "latest_pr_state": latest_pr_rows,
                "api_watch_hits": api_watch_rows,
                "changed_files_index": changed_file_rows,
                "high_priority": high_priority_rows,
            },
            window_label,
            generated_at,
            generated_at_unix,
        )

    derived_counts = {
        name.removesuffix(".csv"): len(rows)
        for name, (rows, _columns) in derived_files.items()
    }

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for export_type in LBEXPORT_ALL_TYPES:
            rows = rows_by_type.get(export_type, [])
            archive.writestr(
                f"{export_type}.csv",
                build_lbexport_csv(rows, export_type=export_type).encode("utf-8-sig"),
            )

        for filename, (rows, columns) in derived_files.items():
            archive.writestr(
                filename,
                build_lbexport_csv(rows, columns=columns).encode("utf-8-sig"),
            )

        archive.writestr(
            "summary.csv",
            build_lbexport_summary_csv(rows_by_type, derived_counts, generated_at, generated_at_unix).encode("utf-8-sig"),
        )
        archive.writestr(
            "export_context.csv",
            build_lbexport_context_csv(since, export_run_at, window_label, export_type).encode("utf-8-sig"),
        )
        if summary_markdown:
            archive.writestr("summary.md", summary_markdown.encode("utf-8"))
        for raw_path, raw_json in raw_payloads.items():
            archive.writestr(raw_path, raw_json.encode("utf-8"))

    zip_buffer.seek(0)
    return discord.File(zip_buffer, filename=f"{filename_base}.zip")


def build_lbsigs_csv_file(rows: list[dict]) -> discord.File:
    """Build a CSV attachment containing every collected game signature."""
    output = io.StringIO()
    columns = [
        "signature",
        "aka",
        "repos",
        "users",
        "references",
        "first_seen_at",
        "last_seen_at",
        "last_source_url",
        "sig_key",
    ]
    writer = csv.DictWriter(output, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(
            {
                "signature": row.get("signature_text", ""),
                "aka": row.get("aliases", ""),
                "repos": row.get("repos", ""),
                "users": row.get("users", ""),
                "references": row.get("reference_count", row.get("mention_count", 0)),
                "first_seen_at": row.get("first_seen_at", ""),
                "last_seen_at": row.get("last_seen_at", ""),
                "last_source_url": row.get("last_source_url", ""),
                "sig_key": row.get("sig_key", ""),
            }
        )

    csv_bytes = output.getvalue().encode("utf-8-sig")
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return discord.File(io.BytesIO(csv_bytes), filename=f"lbsigs_{timestamp}.csv")


def trim_embed_value(value: Any, limit: int = 900) -> str:
    """Keep Discord embed field values inside hard limits."""
    text = str(value or "")
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 3)].rstrip() + "..."


def format_duration_compact(seconds: float | int) -> str:
    """Format elapsed seconds for short Discord status messages."""
    total_seconds = max(0, int(seconds))
    if total_seconds < 60:
        return f"{total_seconds}s"

    minutes, seconds_part = divmod(total_seconds, 60)
    if minutes < 60:
        return f"{minutes}m {seconds_part}s"

    hours, minutes_part = divmod(minutes, 60)
    if hours < 24:
        return f"{hours}h {minutes_part}m"

    days, hours_part = divmod(hours, 24)
    return f"{days}d {hours_part}h"


# ================================
# GitHub Monitoring Data Structures
# ================================

class CommitType(Enum):
    """Types of commits for color-coding notifications."""
    NORMAL = "normal"
    NEW_REPO = "new_repo"
    DELETE = "delete"
    ROLLBACK = "rollback"
    UPDATE = "update"


@dataclass
class CommitInfo:
    """Information about a Git commit."""
    sha: str
    message: str
    author: str
    date: str
    url: str
    commit_type: CommitType = CommitType.NORMAL
    author_login: str = ""
    full_sha: str = ""


@dataclass
class PRInfo:
    """Information about a Pull Request."""
    number: int
    title: str
    author: str
    state: str
    merged: bool
    url: str
    body: str = ""
    comments_count: int = 0
    pr_status: str = "new"
    created_at: str = ""
    updated_at: str = ""
    draft: bool = False
    closed_at: str = ""
    merged_at: str = ""
    base_branch: str = ""
    head_branch: str = ""
    labels: str = ""
    changed_files: int = 0
    additions: int = 0
    deletions: int = 0
    merge_commit_sha: str = ""
    raw_json: str = ""
    files_raw_json: str = ""
    files: Optional[list[dict]] = None


@dataclass
class SignatureMatch:
    """One Sig/Sigs initializer found in a GitHub source file."""
    signature_text: str
    normalized_signature: str
    sig_key: str
    signature_name: str
    signature_field: str
    line_number: int
    context: str


@dataclass
class SignatureNotification:
    """New game signature discovery notification data."""
    signature_text: str
    sig_key: str
    signature_name: str
    signature_field: str
    repo: str
    file_path: str
    source_url: str
    line_number: int
    context: str
    timestamp: str


class GitHubRateLimitPause(Exception):
    """Raised when GitHub asks the monitor to pause requests."""

    def __init__(self, wait_seconds: int, reason: str):
        self.wait_seconds = max(1, int(wait_seconds))
        self.reason = reason
        super().__init__(f"{reason} ({self.wait_seconds}s)")


class GitHubRepoUnavailable(Exception):
    """Raised when a repo is deleted, private, empty, or otherwise unavailable."""

    def __init__(self, repo: str, status_code: int, reason: str, endpoint: str):
        self.repo = repo
        self.status_code = status_code
        self.reason = reason
        self.endpoint = endpoint
        super().__init__(f"{repo} unavailable on {endpoint} endpoint: HTTP {status_code} - {reason}")


class GitHubMonitor:
    """Monitors GitHub repos for new commits and PRs."""
    
    def __init__(self, bot_instance: 'RepoMonitorBot'):
        self.bot = bot_instance
        self.token_pool = TokenPool(GITHUB_TOKEN_POOL, rotation_enabled=GITHUB_TOKEN_ROTATION_ENABLED,
                                    slot_names=GITHUB_TOKEN_SLOT_NAMES)
        self.db_paths = self._build_db_paths()
        self.db_path = self.db_paths["state"]
        for db_path in dict.fromkeys(self.db_paths.values()):
            db_path.parent.mkdir(parents=True, exist_ok=True)
        self._api_pause_lock = Lock()
        self._api_pause_until = 0.0
        self._api_pause_reason = ""
        self._api_log_times: dict[str, float] = {}
        self._request_slot_lock = Lock()
        self._next_request_at = 0.0
        self._db_write_lock = Lock()
        self._repo_list_write_lock = Lock()
        self._discovery_query_cursor = 0
        self._discovery_item_offsets: dict[str, int] = {}
        self._owner_metadata_cache: dict[str, tuple[float, set[str], dict[str, dict]]] = {}
        self._db_checkpoint_lock = Lock()
        self._last_wal_checkpoint_at: dict[str, float] = {}
        self._checkpoint_pause_condition = Condition()
        self._checkpoint_active = False
        self._active_github_requests = 0
        self._init_db()

    @staticmethod
    def _resolve_db_path(path_text: str) -> Path:
        """Resolve configured DB paths relative to this script."""
        db_path = Path(path_text)
        if not db_path.is_absolute():
            db_path = Path(__file__).parent / db_path
        return db_path

    @staticmethod
    def _derive_split_db_path(section: str, base_path: Path) -> Path:
        """Derive a section DB path from DB_FILE unless an explicit override exists."""
        override = get_env_text(DB_SPLIT_SECTION_ENV_KEYS.get(section, ""), "").strip()
        if override:
            return GitHubMonitor._resolve_db_path(override)

        suffix = DB_SPLIT_SECTION_SUFFIXES.get(section, f"_{section}")
        return base_path.with_name(f"{base_path.stem}{suffix}{base_path.suffix}")

    @staticmethod
    def _build_db_paths() -> dict[str, Path]:
        """Return the physical DB file path for each logical SQLite section."""
        base_path = GitHubMonitor._resolve_db_path(DB_FILE)
        if not DB_SPLIT_ENABLED:
            return {section: base_path for section in DB_SPLIT_SECTION_TABLES}
        return {
            section: GitHubMonitor._derive_split_db_path(section, base_path)
            for section in DB_SPLIT_SECTION_TABLES
        }

    @staticmethod
    def _db_schema_scripts() -> dict[str, str]:
        """SQLite schema grouped by physical database section."""
        return {
            "state": """
            CREATE TABLE IF NOT EXISTS repo_state (
                repo_full_name TEXT PRIMARY KEY,
                last_commit_sha TEXT,
                last_commit_msg TEXT,
                last_commit_author TEXT,
                last_commit_date TEXT,
                last_checked_at TEXT,
                first_seen_at TEXT,
                last_repo_pushed_at TEXT,
                last_repo_updated_at TEXT,
                last_pr_repo_updated_at TEXT,
                last_pr_checked_at TEXT,
                repo_unavailable_until TEXT,
                repo_unavailable_status INTEGER,
                repo_unavailable_reason TEXT,
                repo_unavailable_checked_at TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_repo_state_first_seen ON repo_state(first_seen_at);
            """,
            "commits": """
            CREATE TABLE IF NOT EXISTS sent_notifications (
                repo_full_name TEXT,
                commit_sha TEXT,
                sent_at TEXT,
                discord_message_id TEXT,
                PRIMARY KEY (repo_full_name, commit_sha)
            );
            CREATE TABLE IF NOT EXISTS commit_stats (
                repo_full_name TEXT,
                commit_sha TEXT,
                author TEXT,
                additions INTEGER DEFAULT 0,
                deletions INTEGER DEFAULT 0,
                changes INTEGER DEFAULT 0,
                files_changed INTEGER DEFAULT 0,
                commit_date TEXT,
                commit_message TEXT,
                commit_url TEXT,
                commit_sha_full TEXT,
                commit_title TEXT,
                commit_message_body TEXT,
                changed_file_paths TEXT,
                patch_url TEXT,
                diff_url TEXT,
                branch_or_ref TEXT,
                parent_count INTEGER DEFAULT 0,
                is_merge_commit INTEGER DEFAULT 0,
                raw_json TEXT,
                PRIMARY KEY (repo_full_name, commit_sha)
            );
            CREATE TABLE IF NOT EXISTS commit_files (
                repo_full_name TEXT NOT NULL,
                commit_sha TEXT NOT NULL,
                commit_sha_full TEXT,
                file_path TEXT NOT NULL,
                status TEXT,
                additions INTEGER DEFAULT 0,
                deletions INTEGER DEFAULT 0,
                changes INTEGER DEFAULT 0,
                patch_url TEXT,
                raw_url TEXT,
                PRIMARY KEY (repo_full_name, commit_sha, file_path)
            );
            CREATE INDEX IF NOT EXISTS idx_notifications_repo_commit ON sent_notifications(repo_full_name, commit_sha);
            CREATE INDEX IF NOT EXISTS idx_sent_notifications_sent_at ON sent_notifications(sent_at);
            CREATE INDEX IF NOT EXISTS idx_commit_author ON commit_stats(author);
            CREATE INDEX IF NOT EXISTS idx_commit_date ON commit_stats(commit_date);
            CREATE INDEX IF NOT EXISTS idx_commit_files_repo_sha ON commit_files(repo_full_name, commit_sha);
            """,
            "pulls": """
            CREATE TABLE IF NOT EXISTS pr_state (
                repo_full_name TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                pr_title TEXT,
                pr_author TEXT,
                pr_state TEXT,
                pr_merged INTEGER DEFAULT 0,
                pr_url TEXT,
                pr_body TEXT,
                comments_count INTEGER DEFAULT 0,
                created_at TEXT,
                updated_at TEXT,
                closed_at TEXT,
                merged_at TEXT,
                pr_draft INTEGER DEFAULT 0,
                base_branch TEXT,
                head_branch TEXT,
                labels TEXT,
                changed_files INTEGER DEFAULT 0,
                additions INTEGER DEFAULT 0,
                deletions INTEGER DEFAULT 0,
                merge_commit_sha TEXT,
                raw_json TEXT,
                files_raw_json TEXT,
                last_checked_at TEXT NOT NULL,
                PRIMARY KEY (repo_full_name, pr_number)
            );
            CREATE TABLE IF NOT EXISTS pr_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                repo_full_name TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                notification_type TEXT NOT NULL,
                sent_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pr_status_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                repo_full_name TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                old_status TEXT,
                new_status TEXT NOT NULL,
                changed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pr_files (
                repo_full_name TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                file_path TEXT NOT NULL,
                status TEXT,
                additions INTEGER DEFAULT 0,
                deletions INTEGER DEFAULT 0,
                changes INTEGER DEFAULT 0,
                patch_url TEXT,
                raw_url TEXT,
                PRIMARY KEY (repo_full_name, pr_number, file_path)
            );
            CREATE INDEX IF NOT EXISTS idx_pr_state_repo ON pr_state(repo_full_name);
            CREATE INDEX IF NOT EXISTS idx_pr_notifications_sent_at ON pr_notifications(sent_at);
            CREATE INDEX IF NOT EXISTS idx_pr_history ON pr_status_history(repo_full_name, pr_number);
            CREATE INDEX IF NOT EXISTS idx_pr_history_changed_at ON pr_status_history(changed_at);
            CREATE INDEX IF NOT EXISTS idx_pr_files_repo_number ON pr_files(repo_full_name, pr_number);
            """,
            "cache": """
            CREATE TABLE IF NOT EXISTS api_cache (
                cache_key TEXT PRIMARY KEY,
                etag TEXT,
                last_modified TEXT,
                payload TEXT,
                status_code INTEGER,
                updated_at TEXT
            );
            """,
            "users": """
            CREATE TABLE IF NOT EXISTS discovered_users (
                username_key TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL,
                source_type TEXT,
                source_repo TEXT,
                source_ref TEXT,
                source_url TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_discovered_users_last_seen ON discovered_users(last_seen_at);
            """,
            "signatures": """
            CREATE TABLE IF NOT EXISTS game_signatures (
                sig_key TEXT PRIMARY KEY,
                signature_text TEXT NOT NULL,
                normalized_signature TEXT NOT NULL,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL,
                last_source_repo TEXT,
                last_source_path TEXT,
                last_source_url TEXT,
                mention_count INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS game_signature_refs (
                ref_key TEXT PRIMARY KEY,
                sig_key TEXT NOT NULL,
                signature_name TEXT,
                signature_field TEXT NOT NULL,
                repo_full_name TEXT NOT NULL,
                source_user TEXT,
                file_path TEXT NOT NULL,
                line_number INTEGER DEFAULT 0,
                source_url TEXT,
                context TEXT,
                observed_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS game_signature_file_scans (
                repo_full_name TEXT NOT NULL,
                file_path TEXT NOT NULL,
                parser_version TEXT NOT NULL,
                last_checked_at TEXT NOT NULL,
                match_count INTEGER DEFAULT 0,
                last_error TEXT,
                PRIMARY KEY (repo_full_name, file_path, parser_version)
            );
            CREATE TABLE IF NOT EXISTS game_signature_repo_scans (
                repo_full_name TEXT NOT NULL,
                parser_version TEXT NOT NULL,
                last_checked_at TEXT NOT NULL,
                files_found INTEGER DEFAULT 0,
                matches_found INTEGER DEFAULT 0,
                PRIMARY KEY (repo_full_name, parser_version)
            );
            CREATE INDEX IF NOT EXISTS idx_game_signatures_last_seen ON game_signatures(last_seen_at);
            CREATE INDEX IF NOT EXISTS idx_game_signature_refs_sig ON game_signature_refs(sig_key);
            CREATE INDEX IF NOT EXISTS idx_game_signature_refs_repo ON game_signature_refs(repo_full_name);
            CREATE INDEX IF NOT EXISTS idx_game_signature_refs_name ON game_signature_refs(signature_name);
            CREATE INDEX IF NOT EXISTS idx_game_signature_file_scans_checked ON game_signature_file_scans(last_checked_at);
            CREATE INDEX IF NOT EXISTS idx_game_signature_repo_scans_checked ON game_signature_repo_scans(last_checked_at);
            """,
            "discovery": """
            CREATE TABLE IF NOT EXISTS known_repos (
                repo_full_name TEXT PRIMARY KEY,
                discovered_at TEXT NOT NULL,
                is_tracked INTEGER DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS discovery_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                last_discovery_at TEXT,
                total_discovered INTEGER DEFAULT 0
            );
            """,
            "legacy": "",
        }

    @staticmethod
    def _db_column_backfills() -> list[tuple[str, str, str]]:
        """Columns added after the first DB versions, grouped for schema upgrades."""
        return [
            ("repo_state", "last_repo_pushed_at", "TEXT"),
            ("repo_state", "last_repo_updated_at", "TEXT"),
            ("repo_state", "last_pr_repo_updated_at", "TEXT"),
            ("repo_state", "last_pr_checked_at", "TEXT"),
            ("repo_state", "repo_unavailable_until", "TEXT"),
            ("repo_state", "repo_unavailable_status", "INTEGER"),
            ("repo_state", "repo_unavailable_reason", "TEXT"),
            ("repo_state", "repo_unavailable_checked_at", "TEXT"),
            ("pr_state", "pr_body", "TEXT"),
            ("pr_state", "comments_count", "INTEGER DEFAULT 0"),
            ("pr_state", "closed_at", "TEXT"),
            ("pr_state", "merged_at", "TEXT"),
            ("pr_state", "pr_draft", "INTEGER DEFAULT 0"),
            ("pr_state", "base_branch", "TEXT"),
            ("pr_state", "head_branch", "TEXT"),
            ("pr_state", "labels", "TEXT"),
            ("pr_state", "changed_files", "INTEGER DEFAULT 0"),
            ("pr_state", "additions", "INTEGER DEFAULT 0"),
            ("pr_state", "deletions", "INTEGER DEFAULT 0"),
            ("pr_state", "merge_commit_sha", "TEXT"),
            ("pr_state", "raw_json", "TEXT"),
            ("pr_state", "files_raw_json", "TEXT"),
            ("commit_stats", "commit_message", "TEXT"),
            ("commit_stats", "commit_url", "TEXT"),
            ("commit_stats", "commit_sha_full", "TEXT"),
            ("commit_stats", "commit_title", "TEXT"),
            ("commit_stats", "commit_message_body", "TEXT"),
            ("commit_stats", "changed_file_paths", "TEXT"),
            ("commit_stats", "patch_url", "TEXT"),
            ("commit_stats", "diff_url", "TEXT"),
            ("commit_stats", "branch_or_ref", "TEXT"),
            ("commit_stats", "parent_count", "INTEGER DEFAULT 0"),
            ("commit_stats", "is_merge_commit", "INTEGER DEFAULT 0"),
            ("commit_stats", "raw_json", "TEXT"),
            ("game_signatures", "last_source_repo", "TEXT"),
            ("game_signatures", "last_source_path", "TEXT"),
            ("game_signatures", "last_source_url", "TEXT"),
            ("game_signatures", "mention_count", "INTEGER DEFAULT 0"),
            ("game_signatures", "alert_pending", "INTEGER DEFAULT 0"),
            ("game_signatures", "alert_payload", "TEXT"),
            ("game_signature_refs", "signature_field", "TEXT"),
            ("game_signature_refs", "source_user", "TEXT"),
            ("game_signature_refs", "line_number", "INTEGER DEFAULT 0"),
            ("game_signature_refs", "source_url", "TEXT"),
            ("game_signature_refs", "context", "TEXT"),
            ("game_signature_refs", "last_seen_at", "TEXT"),
            ("game_signature_file_scans", "match_count", "INTEGER DEFAULT 0"),
            ("game_signature_file_scans", "last_error", "TEXT"),
            ("game_signature_repo_scans", "files_found", "INTEGER DEFAULT 0"),
            ("game_signature_repo_scans", "matches_found", "INTEGER DEFAULT 0"),
        ]

    def _init_db(self):
        """Initialize SQLite database."""
        schema_scripts = self._db_schema_scripts()
        column_backfills = self._db_column_backfills()

        if DB_SPLIT_ENABLED:
            for section, db_path in self.db_paths.items():
                conn = sqlite3.connect(db_path, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
                if section == "signatures":
                    self._configure_signature_db(conn)
                else:
                    self._configure_db(conn)
                if schema_scripts.get(section):
                    conn.executescript(schema_scripts[section])
                for table, column, column_type in column_backfills:
                    if DB_TABLE_SECTION.get(table) == section:
                        self._ensure_column(conn, table, column, column_type)
                conn.commit()
                conn.close()
            self._configure_legacy_base_db_if_present()
            return

        conn = sqlite3.connect(self.db_path, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
        self._configure_db(conn)
        conn.executescript("\n".join(schema_scripts.values()))
        for table, column, column_type in column_backfills:
            self._ensure_column(conn, table, column, column_type)
        conn.commit()
        conn.close()

    @staticmethod
    def _configure_db(
        conn: sqlite3.Connection,
        journal_mode: str | None = None,
        synchronous: str | None = None,
        label: str = "database",
    ) -> None:
        """Apply SQLite settings for the primary database on a connection."""
        conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        actual_mode = GitHubMonitor._apply_sqlite_journal_mode(
            conn,
            "",
            journal_mode or SQLITE_DB_JOURNAL_MODE,
            label,
        )
        conn.execute(f"PRAGMA synchronous={GitHubMonitor._normalize_sqlite_synchronous(synchronous or SQLITE_DB_SYNCHRONOUS)}")
        if actual_mode == "WAL":
            conn.execute(f"PRAGMA wal_autocheckpoint={SQLITE_WAL_AUTOCHECKPOINT_PAGES}")

    @staticmethod
    def _normalize_sqlite_journal_mode(mode: str | None = None) -> str:
        """Return a safe SQLite journal mode for configuration-derived values."""
        mode_text = str(mode or "DELETE").strip().upper()
        if mode_text not in {"DELETE", "TRUNCATE", "PERSIST", "MEMORY", "WAL", "OFF"}:
            _log_print(f"[DB WARN] Invalid SQLite journal mode '{mode_text}', using DELETE.")
            return "DELETE"
        return mode_text

    @staticmethod
    def _normalize_sqlite_synchronous(value: str | None = None) -> str:
        """Return a safe SQLite synchronous mode for configuration-derived values."""
        value_text = str(value or "FULL").strip().upper()
        numeric_map = {"0": "OFF", "1": "NORMAL", "2": "FULL", "3": "EXTRA"}
        value_text = numeric_map.get(value_text, value_text)
        if value_text not in {"OFF", "NORMAL", "FULL", "EXTRA"}:
            _log_print(f"[DB WARN] Invalid SQLite synchronous mode '{value_text}', using FULL.")
            return "FULL"
        return value_text

    @staticmethod
    def _apply_sqlite_journal_mode(
        conn: sqlite3.Connection,
        schema: str,
        journal_mode: str | None,
        label: str,
    ) -> str:
        """Set and return the actual journal mode for a SQLite database/schema."""
        mode = GitHubMonitor._normalize_sqlite_journal_mode(journal_mode)
        prefix = f"{schema}." if schema else ""
        try:
            row = conn.execute(f"PRAGMA {prefix}journal_mode={mode}").fetchone()
            return str((row or [mode])[0] or mode).strip().upper()
        except sqlite3.DatabaseError as exc:
            _log_print(f"[DB WARN] Could not set {label} journal mode to {mode}: {exc}")
            return ""

    @staticmethod
    def _configure_signature_db(conn: sqlite3.Connection) -> None:
        """Configure the signature DB for durable main-file commits by default."""
        GitHubMonitor._configure_db(
            conn,
            journal_mode=SQLITE_SIGNATURE_JOURNAL_MODE,
            synchronous=SQLITE_SIGNATURE_SYNCHRONOUS,
            label="signature database",
        )

    @staticmethod
    def _configure_attached_db(
        conn: sqlite3.Connection,
        schema: str,
        journal_mode: str | None = None,
        synchronous: str | None = None,
    ) -> None:
        """Configure an attached split database schema."""
        actual_mode = GitHubMonitor._apply_sqlite_journal_mode(
            conn,
            schema,
            journal_mode or SQLITE_DB_JOURNAL_MODE,
            f"{schema} database",
        )
        conn.execute(
            f"PRAGMA {schema}.synchronous="
            f"{GitHubMonitor._normalize_sqlite_synchronous(synchronous or SQLITE_DB_SYNCHRONOUS)}"
        )
        if actual_mode == "WAL":
            conn.execute(f"PRAGMA {schema}.wal_autocheckpoint={SQLITE_WAL_AUTOCHECKPOINT_PAGES}")

    @staticmethod
    def _configure_attached_signature_db(conn: sqlite3.Connection, schema: str) -> None:
        """Configure an attached signature DB with the signature-specific journal mode."""
        GitHubMonitor._configure_attached_db(
            conn,
            schema,
            journal_mode=SQLITE_SIGNATURE_JOURNAL_MODE,
            synchronous=SQLITE_SIGNATURE_SYNCHRONOUS,
        )

    def _configure_legacy_base_db_if_present(self) -> None:
        """Apply current journal settings to the old DB_FILE path if split mode no longer uses it."""
        base_path = self._resolve_db_path(DB_FILE)
        if base_path.resolve() in {path.resolve() for path in self.db_paths.values()}:
            return

        wal_path = Path(f"{base_path}-wal")
        shm_path = Path(f"{base_path}-shm")
        if not base_path.exists() and not wal_path.exists() and not shm_path.exists():
            return
        if not base_path.exists():
            _log_print(f"[DB WARN] Legacy base database is missing but sidecar files exist: {base_path}")
            return

        try:
            conn = sqlite3.connect(base_path, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
            self._configure_db(conn, label="legacy base database")
            conn.commit()
            conn.close()
        except sqlite3.DatabaseError as exc:
            _log_print(f"[DB WARN] Could not configure legacy base database {base_path}: {exc}")

    @staticmethod
    def _ensure_column(conn: sqlite3.Connection, table: str, column: str, column_type: str) -> None:
        """Add a column to an existing SQLite table if it is missing."""
        # Defense-in-depth: table/column/type are interpolated as SQL identifiers, so reject
        # anything that isn't a plain identifier should a future caller pass external data (review #21).
        for ident in (table, column):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident or ""):
                raise ValueError(f"Unsafe SQL identifier: {ident!r}")
        if not re.fullmatch(r"[A-Za-z0-9_ ()]+", column_type or ""):
            raise ValueError(f"Unsafe column type: {column_type!r}")
        existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if column not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {column_type}")

    def _attach_split_databases(self, conn: sqlite3.Connection) -> None:
        """Attach non-primary split database files to a worker connection."""
        if not DB_SPLIT_ENABLED:
            return

        primary_path = self.db_path.resolve()
        for section, db_path in self.db_paths.items():
            if db_path.resolve() == primary_path:
                continue
            conn.execute(f"ATTACH DATABASE ? AS {section}", (str(db_path),))
            if section == "signatures":
                self._configure_attached_signature_db(conn, section)
                continue
            self._configure_attached_db(conn, section)

    def _schema_for_table(self, table: str) -> str | None:
        """Return the attached SQLite schema name for a known table."""
        if not DB_SPLIT_ENABLED:
            return "main"

        section = DB_TABLE_SECTION.get(table)
        if not section:
            return None
        if self.db_paths.get(section, self.db_path).resolve() == self.db_path.resolve():
            return "main"
        return section

    def _iter_db_schemas(self) -> list[str]:
        """Return schema names available on the thread-local connection."""
        if not DB_SPLIT_ENABLED:
            return ["main"]

        schemas = ["main"]
        primary_path = self.db_path.resolve()
        for section, db_path in self.db_paths.items():
            if db_path.resolve() != primary_path:
                schemas.append(section)
        return schemas

    @staticmethod
    def _normalize_wal_checkpoint_mode(mode: str | None = None) -> str:
        """Return a valid SQLite WAL checkpoint mode."""
        mode_text = str(mode or SQLITE_SIGNATURE_WAL_CHECKPOINT_MODE or "FULL").strip().upper()
        if mode_text not in {"PASSIVE", "FULL", "RESTART", "TRUNCATE"}:
            _log_print(f"[DB WARN] Invalid WAL checkpoint mode '{mode_text}', using FULL.")
            return "FULL"
        return mode_text

    def _get_schema_journal_mode(self, conn: sqlite3.Connection, schema: str) -> str:
        """Return the current journal mode for an attached SQLite schema."""
        schema_name = schema if schema in self._iter_db_schemas() else "main"
        try:
            row = conn.execute(f"PRAGMA {schema_name}.journal_mode").fetchone()
        except sqlite3.DatabaseError as exc:
            _log_print(f"[DB WARN] Could not read {schema_name} journal mode: {exc}")
            return ""
        if not row:
            return ""
        return str(row[0] or "").strip().lower()

    def _checkpoint_wal_schema(
        self,
        conn: sqlite3.Connection,
        schema: str,
        *,
        force: bool = False,
        mode: str | None = None,
        label: str = "database",
    ) -> tuple[int, int, int] | None:
        """Checkpoint a WAL-backed SQLite schema at a bounded interval."""
        schema_name = schema if schema in self._iter_db_schemas() else "main"
        now = time.monotonic()
        interval = SQLITE_SIGNATURE_WAL_CHECKPOINT_INTERVAL_SECONDS

        with self._db_checkpoint_lock:
            last_checkpoint = self._last_wal_checkpoint_at.get(schema_name, 0.0)
            if not force and interval > 0 and now - last_checkpoint < interval:
                return None

            checkpoint_mode = self._normalize_wal_checkpoint_mode(mode)
            journal_mode = self._get_schema_journal_mode(conn, schema_name)
            self._last_wal_checkpoint_at[schema_name] = now
            if journal_mode != "wal":
                return None

            try:
                row = conn.execute(f"PRAGMA {schema_name}.wal_checkpoint({checkpoint_mode})").fetchone()
            except sqlite3.DatabaseError as exc:
                _log_print(f"[DB WARN] Could not checkpoint {label} WAL ({schema_name}): {exc}")
                return None

            if not row:
                return None

            result = (int(row[0] or 0), int(row[1] or 0), int(row[2] or 0))
            if result[0] != 0:
                _log_print(
                    f"[DB WARN] {label} WAL checkpoint busy "
                    f"(mode={checkpoint_mode}, log={result[1]}, checkpointed={result[2]})"
                )
            elif force or result[1] > 0:
                _log_print(
                    f"[DB] Checkpointed {label} WAL "
                    f"(mode={checkpoint_mode}, log={result[1]}, checkpointed={result[2]})"
                )
            return result

    def checkpoint_signature_db(self, force: bool = False, mode: str | None = None) -> tuple[int, int, int] | None:
        """Checkpoint signature DB WAL contents into the main signature database file."""
        conn = self._get_db()
        schema = self._schema_for_table("game_signatures") or "main"
        return self._checkpoint_wal_schema(
            conn,
            schema,
            force=force,
            mode=mode,
            label="signature database",
        )

    @staticmethod
    def _sqlite_sidecar_size(db_path: Path, suffix: str) -> int:
        """Return the size of a SQLite sidecar file if present."""
        sidecar = Path(f"{db_path}{suffix}")
        try:
            return sidecar.stat().st_size if sidecar.exists() else 0
        except OSError:
            return 0

    def _get_checkpoint_targets(self) -> list[tuple[str, Path, bool]]:
        """Return every physical DB file that should be covered by global checkpoints."""
        targets: list[tuple[str, Path, bool]] = []
        seen: set[str] = set()

        for section, db_path in self.db_paths.items():
            resolved = str(db_path.resolve()).lower()
            if resolved in seen:
                continue
            seen.add(resolved)
            targets.append((section, db_path, section == "signatures"))

        base_path = self._resolve_db_path(DB_FILE)
        resolved_base = str(base_path.resolve()).lower()
        if resolved_base not in seen and base_path.exists():
            targets.append(("legacy_base", base_path, False))

        return targets

    def _checkpoint_database_file(
        self,
        label: str,
        db_path: Path,
        *,
        is_signature: bool = False,
        mode: str | None = None,
    ) -> dict[str, Any]:
        """Checkpoint one SQLite DB file and return a compact status dictionary."""
        started = time.monotonic()
        checkpoint_mode = self._normalize_wal_checkpoint_mode(mode or SQLITE_GLOBAL_CHECKPOINT_MODE)
        result: dict[str, Any] = {
            "label": label,
            "path": str(db_path),
            "journal_mode": "",
            "busy": 0,
            "log": 0,
            "checkpointed": 0,
            "wal_bytes_before": self._sqlite_sidecar_size(db_path, "-wal"),
            "wal_bytes_after": 0,
            "shm_bytes_after": 0,
            "elapsed_seconds": 0.0,
            "status": "missing",
            "error": "",
        }

        if not db_path.exists():
            result["wal_bytes_after"] = self._sqlite_sidecar_size(db_path, "-wal")
            result["shm_bytes_after"] = self._sqlite_sidecar_size(db_path, "-shm")
            return result

        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(db_path, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
            if is_signature:
                self._configure_signature_db(conn)
            else:
                self._configure_db(conn, label=f"{label} database")

            journal_mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0] or "").strip().lower()
            result["journal_mode"] = journal_mode
            if journal_mode != "wal":
                result["status"] = "not_wal"
                return result

            row = conn.execute(f"PRAGMA wal_checkpoint({checkpoint_mode})").fetchone()
            if row:
                result["busy"] = int(row[0] or 0)
                result["log"] = int(row[1] or 0)
                result["checkpointed"] = int(row[2] or 0)
            result["status"] = "busy" if result["busy"] else "checkpointed"
            return result
        except sqlite3.DatabaseError as exc:
            result["status"] = "error"
            result["error"] = str(exc)[:240]
            return result
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.DatabaseError:
                    pass
            result["wal_bytes_after"] = self._sqlite_sidecar_size(db_path, "-wal")
            result["shm_bytes_after"] = self._sqlite_sidecar_size(db_path, "-shm")
            result["elapsed_seconds"] = time.monotonic() - started

    def checkpoint_all_databases(self, mode: str | None = None, reason: str = "scheduled") -> dict[str, Any]:
        """Pause GitHub requests, lock writes, and checkpoint every configured DB file."""
        started = time.monotonic()
        checkpoint_mode = self._normalize_wal_checkpoint_mode(mode or SQLITE_GLOBAL_CHECKPOINT_MODE)
        result: dict[str, Any] = {
            "reason": reason,
            "mode": checkpoint_mode,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "pause_wait_seconds": 0.0,
            "elapsed_seconds": 0.0,
            "targets": [],
            "checkpointed": 0,
            "busy": 0,
            "errors": 0,
            "not_wal": 0,
            "wal_bytes_before": 0,
            "wal_bytes_after": 0,
        }

        _log_print(f"[DB CHECKPOINT] Starting {reason} checkpoint for all DB files (mode={checkpoint_mode})")
        pause_wait = self._begin_checkpoint_scan_pause()
        result["pause_wait_seconds"] = pause_wait
        try:
            with self._db_checkpoint_lock:
                with self._db_write_lock:
                    for label, db_path, is_signature in self._get_checkpoint_targets():
                        item = self._checkpoint_database_file(
                            label,
                            db_path,
                            is_signature=is_signature,
                            mode=checkpoint_mode,
                        )
                        result["targets"].append(item)
                        result["wal_bytes_before"] += int(item.get("wal_bytes_before") or 0)
                        result["wal_bytes_after"] += int(item.get("wal_bytes_after") or 0)
                        if item.get("status") == "checkpointed":
                            result["checkpointed"] += 1
                        elif item.get("status") == "busy":
                            result["busy"] += 1
                        elif item.get("status") == "error":
                            result["errors"] += 1
                        elif item.get("status") == "not_wal":
                            result["not_wal"] += 1
        finally:
            self._end_checkpoint_scan_pause()

        result["elapsed_seconds"] = time.monotonic() - started
        _log_print(
            "[DB CHECKPOINT] Finished "
            f"{reason}: checkpointed={result['checkpointed']}, busy={result['busy']}, "
            f"errors={result['errors']}, not_wal={result['not_wal']}, "
            f"wal_before={result['wal_bytes_before']} bytes, "
            f"wal_after={result['wal_bytes_after']} bytes, "
            f"elapsed={format_duration_compact(result['elapsed_seconds'])}, "
            f"pause_wait={format_duration_compact(result['pause_wait_seconds'])}"
        )
        for item in result["targets"]:
            if item.get("status") in {"busy", "error"} or int(item.get("wal_bytes_after") or 0) > 0:
                _log_print(
                    f"[DB CHECKPOINT] {item.get('label')}: status={item.get('status')}, "
                    f"journal={item.get('journal_mode')}, busy={item.get('busy')}, "
                    f"log={item.get('log')}, checkpointed={item.get('checkpointed')}, "
                    f"wal_after={item.get('wal_bytes_after')}, error={item.get('error')}"
                )
        return result
     
    def _get_db(self) -> sqlite3.Connection:
        """Get thread-local database connection."""
        db_key = (
            DB_SPLIT_ENABLED,
            tuple((section, str(path.resolve())) for section, path in self.db_paths.items()),
        )
        db_connections = getattr(_thread_local, "db_connections", None)
        if db_connections is None:
            db_connections = {}
            _thread_local.db_connections = db_connections

        if db_key not in db_connections:
            conn = sqlite3.connect(self.db_path, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
            self._configure_db(conn)
            self._attach_split_databases(conn)
            db_connections[db_key] = conn
        return db_connections[db_key]

    @staticmethod
    def _close_thread_local_db() -> None:
        """Close and drop this thread's cached SQLite connection(s).

        Called from worker threads (e.g. check_repo) so connections are released
        deterministically rather than waiting for GC/thread teardown (review #3).
        """
        db_connections = getattr(_thread_local, "db_connections", None)
        if not db_connections:
            return
        for conn in list(db_connections.values()):
            try:
                conn.close()
            except Exception:
                pass
        db_connections.clear()

    @staticmethod
    def _parse_int_header(value: str | None) -> Optional[int]:
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def _get_api_pause_state(self) -> tuple[int, str]:
        with self._api_pause_lock:
            remaining = max(0, int(self._api_pause_until - time.time()))
            reason = self._api_pause_reason
            if remaining <= 0:
                self._api_pause_until = 0.0
                self._api_pause_reason = ""
                return 0, ""
            return remaining, reason

    def _set_api_pause(self, wait_seconds: int, reason: str) -> int:
        pause_seconds = max(1, int(wait_seconds))
        with self._api_pause_lock:
            self._api_pause_until = max(self._api_pause_until, time.time() + pause_seconds)
            self._api_pause_reason = reason
            return max(1, int(self._api_pause_until - time.time()))

    def _log_throttled(self, key: str, message: str, interval_seconds: int):
        now = time.time()
        with self._api_pause_lock:
            last_log_time = self._api_log_times.get(key, 0.0)
            if interval_seconds > 0 and now - last_log_time < interval_seconds:
                return
            self._api_log_times[key] = now
        _log_print(message)

    def _log_api_warning(self, key: str, message: str):
        self._log_throttled(key, message, RATE_LIMIT_LOG_INTERVAL_SECONDS)

    def _raise_if_github_auth_unavailable(self) -> None:
        """Keep a credential outage out of individual repository failure paths."""
        if self.token_pool.has_usable_credentials():
            return
        reason = "no usable GitHub credentials; update .env and restart the scanner"
        remaining, previous_reason = self._get_api_pause_state()
        if not remaining or previous_reason != reason:
            remaining = self._set_api_pause(GITHUB_AUTH_PAUSE_SECONDS, reason)
        self._log_throttled(
            "github_auth_unavailable",
            "[AUTH ERROR] No usable GitHub credentials. Scans are paused; fill or repair "
            "GITHUB_TOKEN_1 through GITHUB_TOKEN_10 in .env, then restart the scanner.",
            GITHUB_AUTH_PAUSE_SECONDS,
        )
        raise GitHubRateLimitPause(remaining, reason)

    def _should_skip_cycle_for_credentials(self, label: str) -> bool:
        try:
            self._raise_if_github_auth_unavailable()
        except GitHubRateLimitPause as exc:
            self._log_api_warning("auth_cycle_" + label,
                                  f"[{label}] Deferred: {exc.reason} ({exc.wait_seconds}s)")
            return True
        return False

    def _raise_or_wait_for_scan_blocker_window(self, wait_for_window: bool = True) -> None:
        """Pause or raise when GitHub requests are inside a scheduled quiet window."""
        blocked, wait_seconds, window_text = self._get_scan_blocker_state()
        if not blocked:
            return

        if not wait_for_window:
            raise GitHubRateLimitPause(wait_seconds, f"website quiet window {window_text}")

        self._log_api_warning(
            "github_scan_blocker",
            f"[SCAN BLOCKER] Scheduled quiet window active ({window_text}); pausing GitHub requests for {wait_seconds}s"
        )
        time.sleep(wait_seconds)

    def _is_rate_limited_response(self, resp: requests.Response) -> bool:
        if resp.status_code not in (403, 429):
            return False

        remaining = self._parse_int_header(resp.headers.get("X-RateLimit-Remaining"))
        if remaining == 0 or resp.status_code == 429:
            return True

        try:
            body = resp.text.lower()
        except Exception:
            body = ""
        return "rate limit" in body or "secondary rate limit" in body or "abuse detection" in body

    def _get_rate_limit_wait(self, resp: requests.Response) -> tuple[int, str]:
        remaining = self._parse_int_header(resp.headers.get("X-RateLimit-Remaining"))
        reset_time = self._parse_int_header(resp.headers.get("X-RateLimit-Reset"))
        retry_after = self._parse_int_header(resp.headers.get("Retry-After"))

        try:
            body = resp.text.lower()
        except Exception:
            body = ""

        is_secondary = resp.status_code == 429 or "secondary rate limit" in body or "abuse detection" in body

        if retry_after is not None:
            wait_seconds = max(1, retry_after)
        elif remaining == 0 and reset_time is not None:
            wait_seconds = max(1, int(reset_time - time.time()) + 1)
        else:
            wait_seconds = SECONDARY_RATE_LIMIT_COOLDOWN_SECONDS

        if is_secondary:
            reason = "secondary rate limit"
        elif remaining == 0:
            reason = "primary rate limit"
        else:
            reason = "API throttling"

        return wait_seconds, reason

    def _wait_for_request_slot(self) -> None:
        """Space GitHub requests across all worker threads in this bot process."""
        interval = max(float(GITHUB_MIN_REQUEST_INTERVAL_SECONDS), 0.0)
        if interval <= 0:
            return

        with self._request_slot_lock:
            now = time.monotonic()
            wait_seconds = max(0.0, self._next_request_at - now)
            reserved_at = max(now, self._next_request_at)
            self._next_request_at = reserved_at + interval

        if wait_seconds > 0:
            time.sleep(wait_seconds)

    def _enter_github_request_for_checkpoint(self) -> bool:
        """Pause new GitHub requests while a global SQLite checkpoint is active."""
        if not SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT:
            return False

        with self._checkpoint_pause_condition:
            while self._checkpoint_active:
                self._checkpoint_pause_condition.wait(timeout=1.0)
            self._active_github_requests += 1
            return True

    def _exit_github_request_for_checkpoint(self) -> None:
        """Mark one GitHub request as finished for checkpoint coordination."""
        if not SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT:
            return

        with self._checkpoint_pause_condition:
            self._active_github_requests = max(0, self._active_github_requests - 1)
            if self._active_github_requests == 0:
                self._checkpoint_pause_condition.notify_all()

    def _begin_checkpoint_scan_pause(self) -> float:
        """Block new GitHub requests and wait for in-flight requests to finish."""
        if not SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT:
            return 0.0

        started = time.monotonic()
        with self._checkpoint_pause_condition:
            self._checkpoint_active = True
            while self._active_github_requests > 0:
                self._checkpoint_pause_condition.wait(timeout=1.0)
        return time.monotonic() - started

    def _end_checkpoint_scan_pause(self) -> None:
        """Release GitHub requests after a global SQLite checkpoint."""
        if not SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT:
            return

        with self._checkpoint_pause_condition:
            self._checkpoint_active = False
            self._checkpoint_pause_condition.notify_all()

    @staticmethod
    def _get_scan_blocker_state(now: datetime | None = None) -> tuple[bool, int, str]:
        """Return whether GitHub scanning is inside a scheduled quiet window."""
        if not GITHUB_SCAN_BLOCKER_ENABLED or not GITHUB_SCAN_BLOCKER_MINUTES:
            return False, 0, ""

        current = now or datetime.now()
        hour_start = current.replace(minute=0, second=0, microsecond=0)

        for hour_offset in (-1, 0, 1):
            candidate_hour = hour_start + timedelta(hours=hour_offset)
            for minute in GITHUB_SCAN_BLOCKER_MINUTES:
                run_at = candidate_hour.replace(minute=minute)
                window_start = run_at - timedelta(seconds=GITHUB_SCAN_BLOCKER_BEFORE_SECONDS)
                window_end = run_at + timedelta(seconds=GITHUB_SCAN_BLOCKER_AFTER_SECONDS)
                if window_start <= current < window_end:
                    wait_seconds = max(1, int((window_end - current).total_seconds()) + 1)
                    window_text = (
                        f"{window_start.strftime('%H:%M:%S')} - "
                        f"{window_end.strftime('%H:%M:%S')}"
                    )
                    return True, wait_seconds, window_text

        return False, 0, ""

    def _wait_for_scan_blocker_window(self) -> None:
        """Pause GitHub requests during scheduled website-updater windows."""
        self._raise_or_wait_for_scan_blocker_window(wait_for_window=True)

    def _should_skip_cycle_for_scan_blocker(self, label: str) -> bool:
        """Skip starting a monitor cycle if the quiet window is already active."""
        blocked, wait_seconds, window_text = self._get_scan_blocker_state()
        if not blocked:
            return False

        _log_print(
            f"[{label}] Skipping cycle for {wait_seconds}s due to configured "
            f"quiet window ({window_text})"
        )
        return True

    @staticmethod
    def _build_cache_key(url: str, params: dict | None = None) -> str:
        request = requests.Request("GET", url, params=params)
        return request.prepare().url or url

    def _get_api_cache(self, cache_key: str) -> Optional[dict[str, Any]]:
        conn = self._get_db()
        cursor = conn.execute(
            "SELECT etag, last_modified, payload, status_code, updated_at FROM api_cache WHERE cache_key = ?",
            (cache_key,)
        )
        row = cursor.fetchone()
        if not row:
            return None
        return {
            "etag": row[0],
            "last_modified": row[1],
            "payload": row[2],
            "status_code": row[3],
            "updated_at": row[4],
        }

    def _save_api_cache(self, cache_key: str, resp: requests.Response) -> None:
        etag = resp.headers.get("ETag")
        last_modified = resp.headers.get("Last-Modified")
        if not etag and not last_modified:
            return

        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO api_cache (cache_key, etag, last_modified, payload, status_code, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(cache_key) DO UPDATE SET
                   etag=excluded.etag,
                   last_modified=excluded.last_modified,
                   payload=excluded.payload,
                   status_code=excluded.status_code,
                   updated_at=excluded.updated_at""",
                (
                    cache_key,
                    etag,
                    last_modified,
                    resp.text,
                    resp.status_code,
                    datetime.now(timezone.utc).isoformat(),
                )
            )
            conn.commit()

    def _get_json_with_cache(
        self,
        url: str,
        params: dict | None = None,
        timeout: int = 30,
        wait_for_scan_blocker: bool = True,
    ) -> Any | None:
        """Fetch JSON with ETag/Last-Modified caching for low-cost unchanged owner scans."""
        cache_key = self._build_cache_key(url, params)
        cached = self._get_api_cache(cache_key)
        extra_headers: dict[str, str] = {}
        if cached:
            if cached.get("etag"):
                extra_headers["If-None-Match"] = str(cached["etag"])
            if cached.get("last_modified"):
                extra_headers["If-Modified-Since"] = str(cached["last_modified"])

        resp = self._make_api_request(
            url,
            params=params,
            timeout=timeout,
            extra_headers=extra_headers,
            wait_for_scan_blocker=wait_for_scan_blocker,
        )
        if resp is None:
            return None

        if resp.status_code == 304 and cached and cached.get("payload"):
            try:
                return json.loads(cached["payload"])
            except (json.JSONDecodeError, TypeError) as exc:
                # Corrupt cache payload: re-fetch unconditionally and refresh the cache
                # rather than crashing the scan (review #11).
                _log_print(f"[CACHE WARN] Corrupt cached payload for {cache_key}: {exc}; refetching")
                resp = self._make_api_request(
                    url, params=params, timeout=timeout, wait_for_scan_blocker=wait_for_scan_blocker
                )
                if resp is None:
                    return None

        if resp.status_code != 200:
            return None

        self._save_api_cache(cache_key, resp)
        return resp.json()
    
    def _make_api_request(
        self,
        url: str,
        params: dict = None,
        timeout: int = 30,
        max_retries: int = 3,
        extra_headers: dict[str, str] | None = None,
        wait_for_scan_blocker: bool = True,
    ) -> requests.Response | None:
        """Make GitHub API request with token rotation and rate limit handling."""
        # This method blocks (requests + time.sleep); warn if it ever runs on the event loop (review #20).
        _warn_if_on_event_loop("_make_api_request")
        self._raise_if_github_auth_unavailable()
        self._raise_or_wait_for_scan_blocker_window(wait_for_window=wait_for_scan_blocker)

        pause_remaining, pause_reason = self._get_api_pause_state()
        if pause_remaining > 0:
            raise GitHubRateLimitPause(pause_remaining, pause_reason or "GitHub API cooldown active")

        attempt = 0
        while attempt < max_retries:
            token, wait_seconds = self.token_pool.get_token()

            if not token:
                if wait_seconds > 0:
                    pause_seconds = self._set_api_pause(wait_seconds, "all GitHub tokens are cooling down")
                    self._log_api_warning(
                        "all_tokens_cooling_down",
                        f"[API WARN] All GitHub tokens are cooling down; pausing monitor requests for {pause_seconds}s"
                    )
                    raise GitHubRateLimitPause(pause_seconds, "all GitHub tokens are cooling down")
                self._raise_if_github_auth_unavailable()
            
            try:
                headers = {
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/vnd.github.v3+json",
                    "User-Agent": "GitHub-Repo-Monitor/1.0"
                }
                if extra_headers:
                    headers.update(extra_headers)
                 
                self._wait_for_request_slot()
                self._raise_or_wait_for_scan_blocker_window(wait_for_window=wait_for_scan_blocker)
                request_tracked = self._enter_github_request_for_checkpoint()
                try:
                    resp = requests.get(url, headers=headers, params=params, timeout=timeout)
                finally:
                    if request_tracked:
                        self._exit_github_request_for_checkpoint()
                
                # Update rate limit info
                remaining = self._parse_int_header(resp.headers.get("X-RateLimit-Remaining"))
                reset_time = self._parse_int_header(resp.headers.get("X-RateLimit-Reset"))
                if self.token_pool and (remaining is not None or reset_time is not None):
                    self.token_pool.update_rate_limit(token, remaining, reset_time)
                
                if resp.status_code == 401:
                    if self.token_pool.mark_failed(token):
                        _log_print(f"[AUTH ERROR] {self.token_pool.slot_name(token)} rejected (HTTP 401); "
                                   "disabled until credentials are updated and the scanner restarted")
                    self._raise_if_github_auth_unavailable()
                    continue
                
                if self._is_rate_limited_response(resp):
                    wait_seconds, reason = self._get_rate_limit_wait(resp)
                    self.token_pool.defer_token(token, wait_seconds)
                    # All recognized throttles pause the shared account, including
                    # generic 403 responses with missing rate-limit headers. Never
                    # cycle credentials indefinitely as individual cooldowns expire.
                    pause_seconds = self._set_api_pause(wait_seconds, reason)
                    self._log_api_warning(
                        f"global_rate_limit_{reason}",
                        f"[API WARN] GitHub {reason}; pausing monitor requests for {pause_seconds}s"
                    )
                    raise GitHubRateLimitPause(pause_seconds, reason)
                
                return resp
                
            except GitHubRateLimitPause:
                raise
            except Exception as e:
                _log_print(f"[API ERROR] Request failed (attempt {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                else:
                    return None
                attempt += 1
        
        return None
    
    @staticmethod
    def get_repo_list_path() -> Path:
        """Return the configured repo-list path."""
        repo_file = Path(REPO_LIST_FILE)
        if not repo_file.is_absolute():
            repo_file = Path(__file__).parent / repo_file
        return repo_file

    def load_repos(self) -> list[str]:
        """Load repo list from file."""
        repo_file = self.get_repo_list_path()
        file_entries = repo_file.read_text(encoding="utf-8-sig").splitlines() if repo_file.exists() else []
        
        repos = []
        seen = set()
        for raw_line in [*PROFILE_REPOS, *file_entries]:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue

            repo = self.normalize_repo_name(line)
            if not repo or "/" not in repo:
                _log_print(f"[WARN] Ignoring invalid repo entry: {line}")
                continue

            repo_key = repo.lower()
            if repo_key in seen:
                continue

            seen.add(repo_key)
            repos.append(repo)

        _log_print(f"[MONITOR] Loaded {len(repos)} repos from {repo_file}")
        return repos

    def append_repos_to_list(self, repos: list[str]) -> dict[str, Any]:
        """Append normalized repos to the configured repo list without duplicating entries."""
        with self._repo_list_write_lock:
            return self._append_repos_to_list_locked(repos)

    def _append_repos_to_list_locked(self, repos: list[str]) -> dict[str, Any]:
        """Keep discovery and manual additions in the same read/append transaction."""
        repo_file = self.get_repo_list_path()
        repo_file.parent.mkdir(parents=True, exist_ok=True)

        existing_repos = self.load_repos()
        existing_keys = {repo.lower() for repo in existing_repos}
        added_repos: list[str] = []
        existing_requested: list[str] = []
        invalid_repos: list[str] = []

        for raw_repo in repos:
            repo = self.normalize_repo_name(raw_repo)
            if not repo or "/" not in repo:
                invalid_repos.append(str(raw_repo or "").strip())
                continue

            repo_key = repo.lower()
            if repo_key in existing_keys:
                existing_requested.append(repo)
                continue

            existing_keys.add(repo_key)
            added_repos.append(repo)

        if added_repos:
            existing_text = repo_file.read_text(encoding="utf-8-sig") if repo_file.exists() else ""
            needs_leading_newline = bool(existing_text and not existing_text.endswith(("\n", "\r")))
            with repo_file.open("a", encoding="utf-8", newline="\n") as handle:
                if needs_leading_newline:
                    handle.write("\n")
                for repo in added_repos:
                    handle.write(f"{repo}\n")

        return {
            "repo_file": str(repo_file),
            "added": added_repos,
            "existing": existing_requested,
            "invalid": invalid_repos,
        }

    @staticmethod
    def normalize_repo_name(repo: str) -> str:
        """Normalize a repo entry into validated owner/name form.

        Keeps only the first two path segments and validates them against GitHub's
        allowed charset; returns "" for anything that would inject query/path
        characters into authenticated API URLs (review #9).
        """
        repo = str(repo or "").strip()
        repo = re.sub(r"^https?://github\.com/", "", repo, flags=re.IGNORECASE)
        repo = repo.strip().strip("/")
        if repo.endswith(".git"):
            repo = repo[:-4]
        # Drop extra path segments (e.g. owner/name/pull/1 -> owner/name).
        parts = [p for p in repo.split("/") if p]
        if len(parts) >= 2:
            repo = f"{parts[0]}/{parts[1]}"
        else:
            repo = parts[0] if parts else ""
        # Validate owner/name; reject path traversal and injection characters.
        if "/" in repo:
            if ".." in repo or not re.fullmatch(
                r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?/[A-Za-z0-9._-]+", repo
            ):
                return ""
        return repo

    @staticmethod
    def group_repos_by_owner(repos: list[str]) -> dict[str, list[str]]:
        """Group owner/name repo strings by owner while preserving file order."""
        grouped: dict[str, list[str]] = defaultdict(list)
        for repo in repos:
            owner = repo.split("/", 1)[0]
            grouped[owner].append(repo)
        return grouped

    def get_public_repos_for_account(self, owner: str, max_repos: int = LBADDREPO_MAX_REPOS) -> tuple[list[str], str]:
        """Fetch public repos for a GitHub user or organization for manual monitoring adds."""
        owner = self.normalize_github_username(owner)
        if not owner:
            return [], "Invalid GitHub username or organization name."

        max_repos = max(1, max_repos)
        repos: list[str] = []
        seen: set[str] = set()
        saw_successful_response = False

        endpoint_candidates = [
            (f"{GITHUB_API_BASE}/users/{owner}/repos", {"type": "owner"}),
            (f"{GITHUB_API_BASE}/orgs/{owner}/repos", {"type": "all"}),
        ]

        for url, extra_params in endpoint_candidates:
            for page in range(1, OWNER_SCAN_MAX_PAGES + 1):
                params = {
                    "per_page": OWNER_SCAN_PAGE_SIZE,
                    "page": page,
                    "sort": "pushed",
                    "direction": "desc",
                    **extra_params,
                }

                data = self._get_json_with_cache(url, params=params, timeout=30)
                if data is None:
                    break
                if not isinstance(data, list):
                    break

                saw_successful_response = True
                for item in data:
                    full_name = str(item.get("full_name") or "").strip()
                    if not full_name or "/" not in full_name:
                        continue
                    if bool(item.get("disabled", False)):
                        continue
                    if bool(item.get("archived", False)) and not LBADDREPO_INCLUDE_ARCHIVED:
                        continue
                    if bool(item.get("fork", False)) and not LBADDREPO_INCLUDE_FORKS:
                        continue

                    full_key = full_name.lower()
                    if full_key in seen:
                        continue

                    seen.add(full_key)
                    repos.append(full_name)
                    if len(repos) >= max_repos:
                        return repos, ""

                if len(data) < OWNER_SCAN_PAGE_SIZE:
                    break

                if OWNER_SCAN_PAGE_DELAY_SECONDS > 0:
                    time.sleep(OWNER_SCAN_PAGE_DELAY_SECONDS)

            if repos:
                return repos, ""

        if saw_successful_response:
            return [], "No public repos matched the current add filters."
        return [], "Could not fetch public repos for that GitHub account."

    @staticmethod
    def parse_github_timestamp(value: str | None) -> Optional[datetime]:
        """Parse a GitHub ISO timestamp into an aware UTC datetime."""
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return None
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    @staticmethod
    def is_before_ignore_cutoff(timestamp_text: str | None) -> bool:
        """Exclude old or unverifiable events when IGNORE_BEFORE_DATE is enabled."""
        if IGNORE_BEFORE_DATETIME is None:
            return False

        event_time = GitHubMonitor.parse_github_timestamp(timestamp_text)
        if event_time is None:
            return True

        return event_time < IGNORE_BEFORE_DATETIME

    @staticmethod
    def format_ignore_cutoff() -> str:
        """Return the configured cutoff as readable UTC text."""
        if IGNORE_BEFORE_DATETIME is None:
            return "disabled"
        return IGNORE_BEFORE_DATETIME.strftime("%Y-%m-%d %H:%M:%S UTC")

    @staticmethod
    def get_github_error_message(resp: requests.Response) -> str:
        """Return a compact GitHub API error message for logs/state."""
        try:
            payload = resp.json()
            message = str(payload.get("message") or "").strip()
        except Exception:
            message = ""

        if not message:
            message = (resp.text or "").strip()
        if not message:
            message = resp.reason or "GitHub API request failed"
        return message[:200]

    @staticmethod
    def is_repo_unavailable_response(resp: requests.Response) -> bool:
        """Return True for repo-level responses that should be cooled down."""
        return resp.status_code in (403, 404, 409, 410, 451)

    def raise_repo_unavailable_if_needed(self, repo: str, resp: requests.Response, endpoint: str) -> None:
        """Raise for deleted/private/empty repos so callers can mark a cooldown."""
        if self.is_repo_unavailable_response(resp):
            raise GitHubRepoUnavailable(
                repo=repo,
                status_code=resp.status_code,
                reason=self.get_github_error_message(resp),
                endpoint=endpoint,
            )
     
    def get_repository_metadata(self, repo: str, wait_for_scan_blocker: bool = True) -> Optional[dict]:
        """Fetch current metadata while preserving unavailable-repository cooldowns."""
        resp = self._make_api_request(
            f"{GITHUB_API_BASE}/repos/{repo}", timeout=30, wait_for_scan_blocker=wait_for_scan_blocker,
        )
        if resp is None:
            return None
        if resp.status_code != 200:
            self.raise_repo_unavailable_if_needed(repo, resp, "metadata")
            return None
        data = resp.json()
        return data if isinstance(data, dict) else None

    def get_latest_commit(self, repo: str, wait_for_scan_blocker: bool = True) -> Optional[CommitInfo]:
        """Get the latest commit for a repo."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/commits"
        resp = self._make_api_request(
            url, params={"per_page": 1}, timeout=30, wait_for_scan_blocker=wait_for_scan_blocker,
        )
        
        if resp is None:
            return None
        if resp.status_code != 200:
            self.raise_repo_unavailable_if_needed(repo, resp, "commits")
            return None
        
        try:
            commits = resp.json()
            if not commits:
                return None
            
            commit = commits[0]
            full_sha = str(commit.get("sha") or "")
            author_login = ((commit.get("author") or {}).get("login") or "")[:50]
            return CommitInfo(
                sha=full_sha[:12],
                message=commit["commit"]["message"].split("\n")[0][:100],
                author=commit["commit"]["author"]["name"][:50],
                date=(commit["commit"].get("committer") or {}).get("date") or commit["commit"]["author"]["date"],
                url=commit["html_url"],
                author_login=author_login,
                full_sha=full_sha,
            )
        except Exception as e:
            _log_print(f"[ERROR] Exception parsing commit for {repo}: {e}")
            return None
    
    def get_repo_state(self, repo: str) -> Optional[dict]:
        """Get stored state for a repo."""
        conn = self._get_db()
        cursor = conn.execute("SELECT * FROM repo_state WHERE repo_full_name = ?", (repo,))
        row = cursor.fetchone()
        if row:
            cols = [desc[0] for desc in cursor.description]
            return dict(zip(cols, row))
        return None

    def get_repo_unavailable_until(self, state: dict | None) -> Optional[datetime]:
        """Return the active unavailable-until timestamp from repo state."""
        if not state:
            return None
        return self.parse_github_timestamp(state.get("repo_unavailable_until"))

    def is_repo_unavailable_active(self, repo: str, state: dict | None = None) -> tuple[bool, Optional[datetime], str]:
        """Return whether a repo is currently under unavailable cooldown."""
        state = state if state is not None else self.get_repo_state(repo)
        unavailable_until = self.get_repo_unavailable_until(state)
        if unavailable_until is None:
            return False, None, ""
        if unavailable_until <= datetime.now(timezone.utc):
            return False, unavailable_until, ""
        reason = str((state or {}).get("repo_unavailable_reason") or "repo unavailable")
        return True, unavailable_until, reason

    def log_repo_unavailable_skip(self, repo: str, unavailable_until: datetime, reason: str, label: str) -> None:
        """Log an unavailable repo skip with throttling to avoid noisy loops."""
        until_text = unavailable_until.strftime("%Y-%m-%d %H:%M:%S UTC")
        self._log_throttled(
            f"repo_unavailable_skip_{label}_{repo.lower()}",
            f"[REPO SKIP] {repo}: unavailable ({reason}); skipping {label} checks until {until_text}",
            REPO_UNAVAILABLE_LOG_INTERVAL_SECONDS,
        )

    def filter_unavailable_repos(self, repos: list[str], label: str) -> tuple[list[str], int]:
        """Remove repos still cooling down after a missing/private/deleted response."""
        if REPO_UNAVAILABLE_COOLDOWN_HOURS <= 0:
            return repos, 0

        available: list[str] = []
        skipped = 0
        for repo in repos:
            state = self.get_repo_state(repo)
            is_unavailable, unavailable_until, reason = self.is_repo_unavailable_active(repo, state)
            if is_unavailable and unavailable_until is not None:
                skipped += 1
                self.log_repo_unavailable_skip(repo, unavailable_until, reason, label)
                continue
            available.append(repo)
        return available, skipped

    def mark_repo_unavailable(self, repo: str, status_code: int, reason: str, endpoint: str) -> None:
        """Persist a cooldown for a repo that GitHub reports as unavailable."""
        if REPO_UNAVAILABLE_COOLDOWN_HOURS <= 0:
            return

        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        unavailable_until = now_dt + timedelta(hours=REPO_UNAVAILABLE_COOLDOWN_HOURS)
        unavailable_until_text = unavailable_until.isoformat()
        existing = self.get_repo_state(repo) or {}
        first_seen_at = existing.get("first_seen_at", now)
        was_active, existing_until, _ = self.is_repo_unavailable_active(repo, existing)
        existing_status = existing.get("repo_unavailable_status")
        existing_reason = existing.get("repo_unavailable_reason")
        reason_text = f"{endpoint}: HTTP {status_code} - {reason}"[:240]

        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO repo_state
                   (repo_full_name, last_checked_at, first_seen_at, repo_unavailable_until,
                    repo_unavailable_status, repo_unavailable_reason, repo_unavailable_checked_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name) DO UPDATE SET
                   last_checked_at=excluded.last_checked_at,
                   repo_unavailable_until=excluded.repo_unavailable_until,
                   repo_unavailable_status=excluded.repo_unavailable_status,
                   repo_unavailable_reason=excluded.repo_unavailable_reason,
                   repo_unavailable_checked_at=excluded.repo_unavailable_checked_at""",
                (repo, now, first_seen_at, unavailable_until_text, status_code, reason_text, now),
            )
            conn.commit()

        should_log = (
            not was_active
            or existing_status != status_code
            or existing_reason != reason_text
            or existing_until is None
        )
        if should_log:
            until_text = unavailable_until.strftime("%Y-%m-%d %H:%M:%S UTC")
            _log_print(f"[REPO UNAVAILABLE] {repo}: {reason_text}; cooling down until {until_text}")
     
    def update_repo_state(self, repo: str, commit: CommitInfo, is_new: bool = False, repo_metadata: dict | None = None):
        """Update stored state for a repo."""
        now = datetime.now(timezone.utc).isoformat()
        existing = self.get_repo_state(repo) or {}
        first_seen_at = now if is_new else existing.get("first_seen_at", now)
        repo_metadata = repo_metadata or {}
        last_repo_pushed_at = repo_metadata.get("pushed_at") or existing.get("last_repo_pushed_at")
        last_repo_updated_at = repo_metadata.get("updated_at") or existing.get("last_repo_updated_at")

        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO repo_state 
                   (repo_full_name, last_commit_sha, last_commit_msg, last_commit_author, last_commit_date,
                    last_checked_at, first_seen_at, last_repo_pushed_at, last_repo_updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name) DO UPDATE SET
                   last_commit_sha=excluded.last_commit_sha,
                   last_commit_msg=excluded.last_commit_msg,
                   last_commit_author=excluded.last_commit_author,
                   last_commit_date=excluded.last_commit_date,
                   last_checked_at=excluded.last_checked_at,
                   last_repo_pushed_at=excluded.last_repo_pushed_at,
                   last_repo_updated_at=excluded.last_repo_updated_at,
                   repo_unavailable_until=NULL,
                   repo_unavailable_status=NULL,
                   repo_unavailable_reason=NULL,
                   repo_unavailable_checked_at=NULL""",
                (
                    repo,
                    commit.sha,
                    commit.message,
                    commit.author,
                    commit.date,
                    now,
                    first_seen_at,
                    last_repo_pushed_at,
                    last_repo_updated_at,
                )
            )
            conn.commit()

    def mark_repo_metadata_checked(self, repo: str, repo_metadata: dict | None = None):
        """Record a commit scan metadata checkpoint without changing the latest commit."""
        now = datetime.now(timezone.utc).isoformat()
        existing = self.get_repo_state(repo) or {}
        first_seen_at = existing.get("first_seen_at", now)
        repo_metadata = repo_metadata or {}

        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO repo_state
                   (repo_full_name, last_checked_at, first_seen_at, last_repo_pushed_at, last_repo_updated_at)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name) DO UPDATE SET
                   last_checked_at=excluded.last_checked_at,
                   last_repo_pushed_at=excluded.last_repo_pushed_at,
                   last_repo_updated_at=excluded.last_repo_updated_at,
                   repo_unavailable_until=NULL,
                   repo_unavailable_status=NULL,
                   repo_unavailable_reason=NULL,
                   repo_unavailable_checked_at=NULL""",
                (
                    repo,
                    now,
                    first_seen_at,
                    repo_metadata.get("pushed_at") or existing.get("last_repo_pushed_at"),
                    repo_metadata.get("updated_at") or existing.get("last_repo_updated_at"),
                )
            )
            conn.commit()

    def mark_repo_pr_checked(self, repo: str, repo_metadata: dict | None = None):
        """Record a PR scan metadata checkpoint without changing commit catch-up timestamps."""
        now = datetime.now(timezone.utc).isoformat()
        existing = self.get_repo_state(repo) or {}
        first_seen_at = existing.get("first_seen_at", now)
        repo_metadata = repo_metadata or {}

        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO repo_state
                   (repo_full_name, last_checked_at, first_seen_at, last_repo_updated_at, last_pr_repo_updated_at, last_pr_checked_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name) DO UPDATE SET
                   last_repo_updated_at=excluded.last_repo_updated_at,
                   last_pr_repo_updated_at=excluded.last_pr_repo_updated_at,
                   last_pr_checked_at=excluded.last_pr_checked_at,
                   repo_unavailable_until=NULL,
                   repo_unavailable_status=NULL,
                   repo_unavailable_reason=NULL,
                   repo_unavailable_checked_at=NULL""",
                (
                    repo,
                    now,
                    first_seen_at,
                    repo_metadata.get("updated_at") or existing.get("last_repo_updated_at"),
                    repo_metadata.get("updated_at") or existing.get("last_pr_repo_updated_at"),
                    now,
                )
            )
            conn.commit()
    
    def was_notification_sent(self, repo: str, sha: str) -> bool:
        """Check if we already sent a notification for this commit."""
        conn = self._get_db()
        cursor = conn.execute(
            "SELECT 1 FROM sent_notifications WHERE repo_full_name = ? AND commit_sha = ?",
            (repo, sha)
        )
        return cursor.fetchone() is not None
    
    def record_notification(
        self,
        repo: str,
        sha: str,
        author: str = "",
        stats: dict = None,
        message: str = "",
        url: str = "",
        commit_date: str = "",
        branch_or_ref: str = "",
    ):
        """Record that we sent a notification and store commit stats."""
        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            try:
                conn.execute(
                    "INSERT OR IGNORE INTO sent_notifications (repo_full_name, commit_sha, sent_at) VALUES (?, ?, ?)",
                    (repo, sha, now)
                )

                # Store detailed commit stats and review metadata when available.
                if stats or author or message or url:
                    stats = stats or {}
                    commit_sha_full = str(stats.get("commit_sha_full") or sha)
                    commit_title = str(stats.get("commit_title") or message or "").splitlines()[0][:500]
                    commit_message_body = str(stats.get("commit_message_body") or "")
                    changed_file_paths = str(stats.get("changed_file_paths") or "")
                    patch_url = str(stats.get("patch_url") or (f"{url}.patch" if url else ""))
                    diff_url = str(stats.get("diff_url") or (f"{url}.diff" if url else ""))
                    raw_json = str(stats.get("raw_json") or "")
                    conn.execute(
                        """INSERT OR REPLACE INTO commit_stats
                           (repo_full_name, commit_sha, author, additions, deletions, changes,
                            files_changed, commit_date, commit_message, commit_url, commit_sha_full,
                            commit_title, commit_message_body, changed_file_paths, patch_url, diff_url,
                            branch_or_ref, parent_count, is_merge_commit, raw_json)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (
                            repo,
                            sha,
                            author,
                            stats.get("additions", 0),
                            stats.get("deletions", 0),
                            stats.get("changes", 0),
                            stats.get("total_files", 0),
                            commit_date or now,
                            message,
                            url,
                            commit_sha_full,
                            commit_title,
                            commit_message_body,
                            changed_file_paths,
                            patch_url,
                            diff_url,
                            branch_or_ref,
                            stats.get("parent_count", 0),
                            stats.get("is_merge_commit", 0),
                            raw_json,
                        )
                    )
                    self._save_commit_files(conn, repo, sha, commit_sha_full, stats.get("files") or [])

                conn.commit()
            except Exception:
                # Don't leave a half-written transaction on the thread-local connection
                # for a later unrelated commit() to flush (review #10).
                conn.rollback()
                raise

    @staticmethod
    def _save_commit_files(
        conn: sqlite3.Connection,
        repo: str,
        sha: str,
        commit_sha_full: str,
        files: list[dict],
    ) -> None:
        """Persist one row per changed commit file for export indexing."""
        if not files:
            return
        conn.execute(
            "DELETE FROM commit_files WHERE repo_full_name = ? AND commit_sha = ?",
            (repo, sha),
        )
        for file_item in files:
            file_path = str(file_item.get("file_path") or file_item.get("filename") or "").strip()
            if not file_path:
                continue
            conn.execute(
                """INSERT OR REPLACE INTO commit_files
                   (repo_full_name, commit_sha, commit_sha_full, file_path, status,
                    additions, deletions, changes, patch_url, raw_url)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    repo,
                    sha,
                    commit_sha_full,
                    file_path,
                    file_item.get("status", ""),
                    file_item.get("additions", 0),
                    file_item.get("deletions", 0),
                    file_item.get("changes", 0),
                    file_item.get("patch_url", ""),
                    file_item.get("raw_url", ""),
                ),
            )

    @staticmethod
    def normalize_github_username(username: str) -> str:
        """Return a clean GitHub username, or blank when the value is not a login."""
        username = str(username or "").strip().lstrip("@")
        if not username or username.lower() == "unknown" or len(username) > 39:
            return ""
        if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?", username):
            return ""
        return username

    def record_discovered_user_if_new(
        self,
        username: str,
        source_type: str,
        source_repo: str,
        source_ref: str,
        source_url: str,
        update_existing: bool = True,
    ) -> tuple[bool, str]:
        """Persist a discovered GitHub user and report whether this is the first sighting."""
        username = self.normalize_github_username(username)
        if not username:
            return False, ""

        username_key = username.lower()
        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            cursor = conn.execute(
                """INSERT OR IGNORE INTO discovered_users
                   (username_key, username, first_seen_at, last_seen_at, source_type, source_repo, source_ref, source_url)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (username_key, username, now, now, source_type, source_repo, source_ref, source_url),
            )
            is_new = cursor.rowcount == 1
            if not is_new and update_existing:
                conn.execute(
                    """UPDATE discovered_users SET
                       last_seen_at = ?,
                       source_type = ?,
                       source_repo = ?,
                       source_ref = ?,
                       source_url = ?
                       WHERE username_key = ?""",
                    (now, source_type, source_repo, source_ref, source_url, username_key),
                )
            conn.commit()

        return is_new, username

    def sync_discovered_users_from_repo_list(self) -> dict[str, Any]:
        """Ensure every owner in the configured repo list exists in discovered_users."""
        repos = self.load_repos()
        owners: dict[str, tuple[str, str]] = {}
        invalid_owners: list[str] = []

        for repo in repos:
            if "/" not in repo:
                continue
            raw_owner = repo.split("/", 1)[0]
            owner = self.normalize_github_username(raw_owner)
            if not owner:
                invalid_owners.append(raw_owner)
                continue

            owner_key = owner.lower()
            if owner_key not in owners:
                owners[owner_key] = (owner, repo)

        added_users: list[str] = []
        existing_users: list[str] = []
        for _, (owner, source_repo) in owners.items():
            is_new, normalized_username = self.record_discovered_user_if_new(
                owner,
                "repo_list",
                source_repo,
                REPO_LIST_FILE,
                f"https://github.com/{source_repo}",
                update_existing=False,
            )
            if is_new:
                added_users.append(normalized_username)
            else:
                existing_users.append(normalized_username)

        return {
            "repo_count": len(repos),
            "owner_count": len(owners),
            "added_users": added_users,
            "existing_users": existing_users,
            "invalid_owners": invalid_owners,
            "repo_file": str(self.get_repo_list_path()),
        }

    def add_account_or_repo_to_monitoring(self, target: str) -> dict[str, Any]:
        """Record a GitHub account and add missing repos to the configured repo list."""
        target = str(target or "").strip()
        result: dict[str, Any] = {
            "target": target,
            "account": "",
            "requested_repos": [],
            "added_repos": [],
            "existing_repos": [],
            "invalid_repos": [],
            "user_added": False,
            "error": "",
        }

        if not target:
            result["error"] = "Usage: !lbaddrepo <github-user-or-owner/repo>"
            return result

        normalized_repo = self.normalize_repo_name(target)
        fetch_error = ""
        if "/" in normalized_repo:
            account = self.normalize_github_username(normalized_repo.split("/", 1)[0])
            if not account:
                result["error"] = "Invalid repository owner."
                return result
            repos_to_add = [normalized_repo]
        else:
            account = self.normalize_github_username(target)
            if not account:
                result["error"] = "Invalid GitHub username or organization name."
                return result
            repos_to_add, fetch_error = self.get_public_repos_for_account(account, LBADDREPO_MAX_REPOS)

        result["account"] = account
        result["requested_repos"] = repos_to_add

        source_repo = repos_to_add[0] if repos_to_add else ""
        is_new, normalized_username = self.record_discovered_user_if_new(
            account,
            "manual_addrepo",
            source_repo,
            "!lbaddrepo",
            f"https://github.com/{account}",
            update_existing=True,
        )
        result["account"] = normalized_username or account
        result["user_added"] = is_new

        if repos_to_add:
            append_result = self.append_repos_to_list(repos_to_add)
            result["added_repos"] = append_result["added"]
            result["existing_repos"] = append_result["existing"]
            result["invalid_repos"] = append_result["invalid"]
        elif fetch_error:
            result["error"] = fetch_error

        return result
    
    # ================================
    # LEADERBOARD / STATS QUERIES
    # ================================
    
    def get_top_developers(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get top developers by commit count."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT author, COUNT(*) as commits, SUM(additions) as additions, 
                       SUM(deletions) as deletions, SUM(changes) as changes,
                       COUNT(DISTINCT repo_full_name) as repos
                FROM commit_stats 
                WHERE commit_date > ? AND author != ''
                GROUP BY author 
                ORDER BY commits DESC 
                LIMIT ?""",
            (since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    
    def get_most_active_repos(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get most active repos by commit count."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT repo_full_name, COUNT(*) as commits, COUNT(DISTINCT author) as contributors,
                       SUM(additions) as additions, SUM(deletions) as deletions
                FROM commit_stats 
                WHERE commit_date > ?
                GROUP BY repo_full_name 
                ORDER BY commits DESC 
                LIMIT ?""",
            (since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    
    def get_top_contributors_by_lines(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get top contributors by lines changed (additions + deletions)."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT author, 
                       SUM(additions + deletions) as total_lines,
                       SUM(additions) as additions,
                       SUM(deletions) as deletions,
                       COUNT(*) as commits
                FROM commit_stats 
                WHERE commit_date > ? AND author != ''
                GROUP BY author 
                ORDER BY total_lines DESC 
                LIMIT ?""",
            (since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    
    def get_biggest_commits(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get biggest commits by total changes."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT repo_full_name, commit_sha, author, 
                       (additions + deletions) as total_changes,
                       additions, deletions, files_changed, commit_date
                FROM commit_stats 
                WHERE commit_date > ? AND author != ''
                ORDER BY total_changes DESC 
                LIMIT ?""",
            (since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    
    def get_pr_stats(self, days: int = 30) -> dict:
        """Get PR statistics."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        
        # Top PR requesters
        cursor = conn.execute(
            """SELECT pr_author, COUNT(*) as count 
                FROM pr_state 
                WHERE created_at > ? AND pr_author != ''
                GROUP BY pr_author 
                ORDER BY count DESC 
                LIMIT 10""",
            (since,)
        )
        top_requesters = cursor.fetchall()
        
        # Top merged PR authors. The GitHub pulls list does not include a merger login.
        cursor = conn.execute(
            """SELECT pr_author, COUNT(*) as count 
                FROM pr_state 
                WHERE updated_at > ? AND pr_author != '' AND pr_merged = 1
                GROUP BY pr_author 
                ORDER BY count DESC 
                LIMIT 10""",
            (since,)
        )
        top_mergers = cursor.fetchall()
        
        # PR state counts
        cursor = conn.execute(
            """SELECT pr_state, COUNT(*) as count 
                FROM pr_state 
                WHERE updated_at > ?
                GROUP BY pr_state""",
            (since,)
        )
        state_counts = dict(cursor.fetchall())
        
        return {
            "top_requesters": top_requesters,
            "top_mergers": top_mergers,
            "state_counts": state_counts
        }

    def get_top_developers_combined(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get top developers by combined commits and PR activity."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()

        # Combined query using UNION ALL to count both commits and PRs
        cursor = conn.execute(
            """SELECT 
                author,
                SUM(commits) as total_commits,
                SUM(prs) as total_prs,
                SUM(total_lines) as total_lines,
                COUNT(DISTINCT repos) as repo_count
            FROM (
                -- Commit activity
                SELECT 
                    author,
                    COUNT(*) as commits,
                    0 as prs,
                    SUM(additions + deletions) as total_lines,
                    COUNT(DISTINCT repo_full_name) as repos
                FROM commit_stats 
                WHERE commit_date > ? AND author != ''
                GROUP BY author
                UNION ALL
                -- PR submission activity
                SELECT 
                    pr_author as author,
                    0 as commits,
                    COUNT(*) as prs,
                    0 as total_lines,
                    COUNT(DISTINCT repo_full_name) as repos
                FROM pr_state 
                WHERE created_at > ? AND pr_author != ''
                GROUP BY pr_author
            )
            GROUP BY author
            ORDER BY (total_commits + total_prs) DESC
            LIMIT ?""",
            (since, since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def get_top_pr_submitters(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get top PR submitters with detailed stats."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT 
                pr_author,
                COUNT(*) as total_prs,
                SUM(CASE WHEN pr_state = 'open' THEN 1 ELSE 0 END) as open_prs,
                SUM(CASE WHEN pr_merged = 1 THEN 1 ELSE 0 END) as merged_prs,
                SUM(CASE WHEN pr_state = 'closed' AND pr_merged = 0 THEN 1 ELSE 0 END) as rejected_prs,
                SUM(CASE WHEN pr_state = 'deleted' THEN 1 ELSE 0 END) as deleted_prs,
                COUNT(DISTINCT repo_full_name) as repo_count
            FROM pr_state 
            WHERE created_at > ? AND pr_author != ''
            GROUP BY pr_author 
            ORDER BY total_prs DESC 
            LIMIT ?""",
            (since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def get_top_repos_combined(self, days: int = 30, limit: int = 20) -> list[dict]:
        """Get most active repos by combined commits and PRs."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT 
                repo_full_name,
                SUM(commits) as total_commits,
                SUM(prs) as total_prs,
                (SUM(commits) + SUM(prs)) as total_activity,
                SUM(contributors) as unique_contributors
            FROM (
                -- Commit activity per repo
                SELECT 
                    repo_full_name,
                    COUNT(*) as commits,
                    0 as prs,
                    COUNT(DISTINCT author) as contributors
                FROM commit_stats 
                WHERE commit_date > ?
                GROUP BY repo_full_name
                UNION ALL
                -- PR activity per repo
                SELECT 
                    repo_full_name,
                    0 as commits,
                    COUNT(*) as prs,
                    COUNT(DISTINCT pr_author) as contributors
                FROM pr_state 
                WHERE created_at > ?
                GROUP BY repo_full_name
            )
            GROUP BY repo_full_name
            ORDER BY total_activity DESC
            LIMIT ?""",
            (since, since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def get_developer_details(self, author: str, days: int = 30) -> dict:
        """Get detailed stats for a single developer."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()

        # Commit stats
        cursor = conn.execute(
            """SELECT 
                COUNT(*) as commits,
                SUM(additions) as additions,
                SUM(deletions) as deletions,
                COUNT(DISTINCT repo_full_name) as repo_count
            FROM commit_stats 
            WHERE commit_date > ? AND author = ?""",
            (since, author)
        )
        commit_stats = dict(zip([desc[0] for desc in cursor.description], cursor.fetchone()))

        # PR stats
        cursor = conn.execute(
            """SELECT 
                COUNT(*) as total_prs,
                SUM(CASE WHEN pr_merged = 1 THEN 1 ELSE 0 END) as merged_prs,
                COUNT(DISTINCT repo_full_name) as pr_repo_count
            FROM pr_state 
            WHERE created_at > ? AND pr_author = ?""",
            (since, author)
        )
        pr_stats = dict(zip([desc[0] for desc in cursor.description], cursor.fetchone()))

        return {
            "author": author,
            "commits": commit_stats.get("commits", 0),
            "additions": commit_stats.get("additions", 0),
            "deletions": commit_stats.get("deletions", 0),
            "commit_repos": commit_stats.get("repo_count", 0),
            "total_prs": pr_stats.get("total_prs", 0),
            "merged_prs": pr_stats.get("merged_prs", 0),
            "pr_repos": pr_stats.get("pr_repo_count", 0)
        }

    def get_all_developers_summary(self, days: int = 30, limit: int = 50) -> list[dict]:
        """Get summary list of all developers with their repo and PR counts."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT 
                author,
                COUNT(*) as commits,
                COUNT(DISTINCT repo_full_name) as repo_count,
                (SELECT COUNT(*) FROM pr_state WHERE pr_state.pr_author = commit_stats.author AND created_at > ?) as pr_count
            FROM commit_stats 
            WHERE commit_date > ? AND author != ''
            GROUP BY author 
            ORDER BY commits DESC 
            LIMIT ?""",
            (since, since, limit)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def get_last_commits(self, limit: int = 10) -> list[dict]:
        """Get the last N commits from sent_notifications with details."""
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT sn.repo_full_name, sn.commit_sha, sn.sent_at,
                       cs.author, cs.additions, cs.deletions, cs.changes, cs.files_changed
                FROM sent_notifications sn
                LEFT JOIN commit_stats cs ON sn.repo_full_name = cs.repo_full_name AND sn.commit_sha = cs.commit_sha
                ORDER BY sn.sent_at DESC
                LIMIT ?""",
            (limit,)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def get_recent_prs(self, state_filter: str | None = None, limit: int = 10) -> list[dict]:
        """Get recent PRs, optionally filtered by state (open/closed/merged)."""
        conn = self._get_db()

        if state_filter == "merged":
            cursor = conn.execute(
                """SELECT repo_full_name, pr_number, pr_title, pr_author, pr_state, pr_merged,
                          NULL as merged_by, updated_at as last_updated_at
                    FROM pr_state
                    WHERE pr_merged = 1
                    ORDER BY updated_at DESC
                    LIMIT ?""",
                (limit,)
            )
        elif state_filter == "rejected":
            cursor = conn.execute(
                """SELECT repo_full_name, pr_number, pr_title, pr_author, pr_state, pr_merged,
                          NULL as merged_by, updated_at as last_updated_at
                    FROM pr_state
                    WHERE pr_state = 'closed' AND pr_merged = 0
                    ORDER BY updated_at DESC
                    LIMIT ?""",
                (limit,)
            )
        else:
            # All recent PRs (default)
            cursor = conn.execute(
                """SELECT repo_full_name, pr_number, pr_title, pr_author, pr_state, pr_merged,
                          NULL as merged_by, updated_at as last_updated_at
                    FROM pr_state
                    ORDER BY updated_at DESC
                    LIMIT ?""",
                (limit,)
            )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def get_recent_repos(self, limit: int = 10, offset: int = 0) -> list[dict]:
        """Get recently added repos (by first_seen_at), with pagination support."""
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT repo_full_name, last_commit_sha, last_commit_author, last_commit_date, first_seen_at, last_checked_at
                FROM repo_state
                ORDER BY first_seen_at DESC
                LIMIT ? OFFSET ?""",
            (limit, offset)
        )
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    @staticmethod
    def _rows_as_dicts(cursor: sqlite3.Cursor) -> list[dict]:
        """Return cursor rows as dictionaries."""
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    @staticmethod
    def _clean_export_text(value: Any, max_length: int = 700) -> str:
        """Normalize multiline text for compact CSV cells."""
        text = re.sub(r"\s+", " ", str(value or "")).strip()
        if len(text) <= max_length:
            return text
        return text[: max_length - 3].rstrip() + "..."

    @staticmethod
    def _csv_bool(value: Any) -> str:
        """Return lowercase boolean text for CSV fields."""
        return "true" if bool(value) and str(value).lower() not in ("0", "false", "none", "") else "false"

    @staticmethod
    def _sql_text_expr(columns: set[str], column: str, default: str = "", alias: str | None = None, table_alias: str = "cs") -> str:
        """Return a SELECT expression that tolerates older SQLite schemas."""
        alias = alias or column
        escaped_default = default.replace("'", "''")
        if column in columns:
            return f"COALESCE({table_alias}.{column}, '{escaped_default}') as {alias}"
        return f"'{escaped_default}' as {alias}"

    @staticmethod
    def _sql_int_expr(columns: set[str], column: str, default: int = 0, alias: str | None = None, table_alias: str = "cs") -> str:
        """Return an integer SELECT expression that tolerates older SQLite schemas."""
        alias = alias or column
        if column in columns:
            return f"COALESCE({table_alias}.{column}, {int(default)}) as {alias}"
        return f"{int(default)} as {alias}"

    @staticmethod
    def _safe_raw_export_name(repo: str, suffix: str) -> str:
        """Build a filesystem-safe raw JSON export name for a GitHub repo object."""
        repo_key = re.sub(r"[^A-Za-z0-9_.-]+", "__", str(repo or "").strip("/"))
        suffix_key = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(suffix or "").strip())
        return f"{repo_key}__{suffix_key}.json"

    @staticmethod
    def _split_semicolon_values(value: Any) -> list[str]:
        """Split a semicolon-delimited DB cell into clean values."""
        return [part.strip() for part in str(value or "").split(";") if part.strip()]

    def match_api_keywords(self, *values: Any) -> list[str]:
        """Return configured API watch keywords found in the supplied text."""
        text = "\n".join(str(value or "") for value in values if value is not None)
        lowered = text.lower()
        matches = []
        for keyword in LBEXPORT_API_KEYWORDS:
            keyword_text = str(keyword or "").strip()
            if keyword_text and keyword_text.lower() in lowered:
                matches.append(keyword_text)
        return sorted(dict.fromkeys(matches), key=str.lower)

    def join_api_keywords(self, *values: Any) -> str:
        """Return semicolon-delimited API watch keyword matches."""
        return ";".join(self.match_api_keywords(*values))

    def is_high_priority_repo(self, repo: str) -> bool:
        """Return True when a repo is on the configured high-priority export list."""
        return str(repo or "").lower() in LBEXPORT_HIGH_PRIORITY_REPO_KEYS

    def derive_priority_hint(
        self,
        repo: str,
        api_keywords: str | list[str],
        changed_file_paths: Any = "",
        title: str = "",
        body: str = "",
        kind: str = "",
        changed_files: int = 0,
        state_or_status: str = "",
    ) -> str:
        """Assign a lightweight triage priority to an export row."""
        if isinstance(api_keywords, str):
            keyword_list = self._split_semicolon_values(api_keywords)
        else:
            keyword_list = [str(item) for item in api_keywords if str(item or "").strip()]

        repo_key = str(repo or "").lower()
        path_text = str(changed_file_paths or "")
        combined_text = "\n".join([path_text, str(title or ""), str(body or "")]).lower()
        public_api_path_hit = any(hint.lower() in combined_text for hint in LBEXPORT_PUBLIC_API_PATH_HINTS)
        high_priority_repo = self.is_high_priority_repo(repo)

        if high_priority_repo and keyword_list:
            return "high"
        if repo_key in PR_PRIORITY_REPOS and str(state_or_status or "").lower() in PR_PRIORITY_STATES:
            return "high"
        if public_api_path_hit:
            return "high"
        if high_priority_repo:
            return "medium"
        if changed_files and changed_files >= 25:
            return "medium"
        if keyword_list:
            return "medium"
        if str(kind or "").lower() == "repo" and changed_files and changed_files >= 10:
            return "medium"
        return "low"

    def _table_exists(self, table: str) -> bool:
        """Return True when a SQLite table exists."""
        conn = self._get_db()
        schema = self._schema_for_table(table)
        schemas = [schema] if schema else self._iter_db_schemas()
        for schema_name in schemas:
            cursor = conn.execute(
                f"SELECT 1 FROM {schema_name}.sqlite_master WHERE type = 'table' AND name = ?",
                (table,),
            )
            if cursor.fetchone() is not None:
                return True
        return False

    def _table_columns(self, table: str) -> set[str]:
        """Return the column names for a SQLite table."""
        if not self._table_exists(table):
            return set()
        conn = self._get_db()
        schema = self._schema_for_table(table)
        schemas = [schema] if schema else self._iter_db_schemas()
        for schema_name in schemas:
            rows = conn.execute(f"PRAGMA {schema_name}.table_info({table})").fetchall()
            if rows:
                return {row[1] for row in rows}
        return set()

    @staticmethod
    def _pr_status_filter(export_type: str) -> str | None:
        """Return the PR status filter for an export category."""
        if export_type == "merges":
            return "merged"
        if export_type == "deleted":
            return "deleted"
        return None

    def _pr_export_select_exprs(self, columns: set[str], table_alias: str = "p") -> dict[str, str]:
        """Build PR SELECT expressions that work before and after schema upgrades."""
        return {
            "body": self._sql_text_expr(columns, "pr_body", alias="pr_body", table_alias=table_alias),
            "comments": self._sql_int_expr(columns, "comments_count", alias="comments_count", table_alias=table_alias),
            "draft": self._sql_int_expr(columns, "pr_draft", alias="pr_draft", table_alias=table_alias),
            "closed_at": self._sql_text_expr(columns, "closed_at", alias="closed_at", table_alias=table_alias),
            "merged_at": self._sql_text_expr(columns, "merged_at", alias="merged_at", table_alias=table_alias),
            "base_branch": self._sql_text_expr(columns, "base_branch", alias="base_branch", table_alias=table_alias),
            "head_branch": self._sql_text_expr(columns, "head_branch", alias="head_branch", table_alias=table_alias),
            "labels": self._sql_text_expr(columns, "labels", alias="labels", table_alias=table_alias),
            "changed_files": self._sql_int_expr(columns, "changed_files", alias="changed_files", table_alias=table_alias),
            "additions": self._sql_int_expr(columns, "additions", alias="additions", table_alias=table_alias),
            "deletions": self._sql_int_expr(columns, "deletions", alias="deletions", table_alias=table_alias),
            "merge_commit_sha": self._sql_text_expr(columns, "merge_commit_sha", alias="merge_commit_sha", table_alias=table_alias),
        }

    def get_review_export_rows(self, export_type: str, since: datetime, until: Optional[datetime] = None) -> list[dict]:
        """Return source-link rows for a bounded review export."""
        if export_type == "repo":
            return self.get_commit_export_rows(since, until)
        if export_type == "newrepos":
            return self.get_new_repo_export_rows(since, until)
        return self.get_pr_export_rows(export_type, since, until)

    def get_commit_export_rows(self, since: datetime, until: Optional[datetime] = None) -> list[dict]:
        """Export commit/source repo updates caught by the monitor."""
        if not self._table_exists("sent_notifications"):
            return []

        commit_columns = self._table_columns("commit_stats")
        message_expr = self._sql_text_expr(commit_columns, "commit_message", table_alias="cs")
        url_expr = self._sql_text_expr(commit_columns, "commit_url", table_alias="cs")
        commit_sha_full_expr = self._sql_text_expr(commit_columns, "commit_sha_full", alias="commit_sha_full", table_alias="cs")
        commit_title_expr = self._sql_text_expr(commit_columns, "commit_title", alias="commit_title", table_alias="cs")
        commit_body_expr = self._sql_text_expr(commit_columns, "commit_message_body", alias="commit_message_body", table_alias="cs")
        changed_paths_expr = self._sql_text_expr(commit_columns, "changed_file_paths", alias="changed_file_paths", table_alias="cs")
        patch_url_expr = self._sql_text_expr(commit_columns, "patch_url", alias="patch_url", table_alias="cs")
        diff_url_expr = self._sql_text_expr(commit_columns, "diff_url", alias="diff_url", table_alias="cs")
        branch_expr = self._sql_text_expr(commit_columns, "branch_or_ref", alias="branch_or_ref", table_alias="cs")
        parent_count_expr = self._sql_int_expr(commit_columns, "parent_count", alias="parent_count", table_alias="cs")
        is_merge_expr = self._sql_int_expr(commit_columns, "is_merge_commit", alias="is_merge_commit", table_alias="cs")
        where_parts = ["sn.sent_at >= ?"]
        params: list[Any] = [since.isoformat()]
        if until is not None:
            where_parts.append("sn.sent_at < ?")
            params.append(until.isoformat())
        conn = self._get_db()
        cursor = conn.execute(
            f"""SELECT sn.repo_full_name, sn.commit_sha, sn.sent_at,
                        COALESCE(cs.author, '') as author,
                        COALESCE(cs.additions, 0) as additions,
                       COALESCE(cs.deletions, 0) as deletions,
                        COALESCE(cs.changes, 0) as changes,
                        COALESCE(cs.files_changed, 0) as files_changed,
                        {message_expr},
                        {url_expr},
                        {commit_sha_full_expr},
                        {commit_title_expr},
                        {commit_body_expr},
                        {changed_paths_expr},
                        {patch_url_expr},
                        {diff_url_expr},
                        {branch_expr},
                        {parent_count_expr},
                        {is_merge_expr},
                        COALESCE(cs.commit_date, '') as commit_date
                FROM sent_notifications sn
                LEFT JOIN commit_stats cs
                  ON sn.repo_full_name = cs.repo_full_name
                 AND sn.commit_sha = cs.commit_sha
                WHERE {" AND ".join(where_parts)}
                ORDER BY sn.sent_at DESC""",
            params,
        )

        rows = []
        for item in self._rows_as_dicts(cursor):
            repo = item.get("repo_full_name") or ""
            sha = item.get("commit_sha") or ""
            sha_full = item.get("commit_sha_full") or sha
            sha_short = sha[:12] if sha else ""
            url = item.get("commit_url") or (f"https://github.com/{repo}/commit/{sha}" if repo and sha else "")
            commit_title = self._clean_export_text(item.get("commit_title"), max_length=300)
            commit_message_first_line = self._clean_export_text(item.get("commit_message"), max_length=500)
            commit_message_body = self._clean_export_text(item.get("commit_message_body"), max_length=1000)
            changed_file_paths = item.get("changed_file_paths") or self.get_commit_changed_file_paths(repo, sha)
            changed_files = int(item.get("files_changed") or 0)
            patch_url = item.get("patch_url") or (f"{url}.patch" if url else "")
            diff_url = item.get("diff_url") or (f"{url}.diff" if url else "")
            api_keywords = self.join_api_keywords(
                repo,
                commit_title,
                commit_message_first_line,
                commit_message_body,
                changed_file_paths,
            )
            priority_hint = self.derive_priority_hint(
                repo,
                api_keywords,
                changed_file_paths=changed_file_paths,
                title=commit_title or commit_message_first_line,
                body=commit_message_body,
                kind="repo",
                changed_files=changed_files,
            )
            description = commit_title or commit_message_first_line or f"Commit {sha_short}"
            comments = [
                f"+{item.get('additions', 0)} -{item.get('deletions', 0)}",
                f"{changed_files} files",
                f"observed {item.get('sent_at', '')}",
            ]
            rows.append(
                {
                    "url": url,
                    "repo": repo,
                    "author": item.get("author") or "",
                    "description": description,
                    "comments": "; ".join(part for part in comments if part),
                    "commit_title": commit_title,
                    "commit_message_first_line": commit_message_first_line,
                    "commit_message_body": commit_message_body,
                    "changed_files": changed_files,
                    "changed_file_paths": changed_file_paths,
                    "additions": item.get("additions", 0),
                    "deletions": item.get("deletions", 0),
                    "patch_url": patch_url,
                    "diff_url": diff_url,
                    "commit_date": item.get("commit_date") or "",
                    "observed_at": item.get("sent_at") or "",
                    "branch_or_ref": item.get("branch_or_ref") or "",
                    "is_merge_commit": self._csv_bool(item.get("is_merge_commit")),
                    "parent_count": item.get("parent_count", 0),
                    "commit_sha_full": sha_full,
                    "commit_sha_short": sha_short,
                    "api_keywords": api_keywords,
                    "priority_hint": priority_hint,
                }
            )
        return rows

    def get_new_repo_export_rows(self, since: datetime, until: Optional[datetime] = None) -> list[dict]:
        """Export newly discovered repositories."""
        if not self._table_exists("repo_state"):
            return []

        where_parts = ["first_seen_at >= ?"]
        params: list[Any] = [since.isoformat()]
        if until is not None:
            where_parts.append("first_seen_at < ?")
            params.append(until.isoformat())
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT repo_full_name, first_seen_at, last_commit_sha, last_commit_author, last_commit_date
                FROM repo_state
                WHERE """ + " AND ".join(where_parts) + """
                ORDER BY first_seen_at DESC""",
            params,
        )

        rows = []
        for item in self._rows_as_dicts(cursor):
            repo = item.get("repo_full_name") or ""
            owner = repo.split("/", 1)[0] if "/" in repo else ""
            comments = [
                f"first seen {item.get('first_seen_at', '')}",
                f"last commit {item.get('last_commit_sha', '')[:12]}",
                f"last author {item.get('last_commit_author', '')}",
            ]
            rows.append(
                {
                    "url": f"https://github.com/{repo}" if repo else "",
                    "repo": repo,
                    "author": owner,
                    "description": "New repository discovered",
                    "comments": "; ".join(part for part in comments if part and not part.endswith(" ")),
                    "observed_at": item.get("first_seen_at", ""),
                    "priority_hint": self.derive_priority_hint(repo, "", kind="newrepos"),
                }
            )
        return rows

    def get_pr_export_rows(self, export_type: str, since: datetime, until: Optional[datetime] = None) -> list[dict]:
        """Export PR source links, optionally filtered to merge/deleted events."""
        status_filter = self._pr_status_filter(export_type)
        rows = self._get_pr_export_rows_from_history(since, status_filter, until)
        if rows:
            return rows

        rows = self._get_pr_export_rows_from_notifications(since, status_filter, until)
        if rows:
            return rows

        return self._get_pr_export_rows_from_state(since, status_filter, until)

    def _get_pr_export_rows_from_history(self, since: datetime, status_filter: str | None, until: Optional[datetime] = None) -> list[dict]:
        """Export PR rows from explicit status-history events."""
        if not self._table_exists("pr_status_history") or not self._table_exists("pr_state"):
            return []

        pr_columns = self._table_columns("pr_state")
        pr_expr = self._pr_export_select_exprs(pr_columns, "p")
        where_parts = ["h.changed_at >= ?"]
        params: list[Any] = [since.isoformat()]
        if status_filter:
            where_parts.append("h.new_status = ?")
            params.append(status_filter)
        if until is not None:
            where_parts.append("h.changed_at < ?")
            params.append(until.isoformat())

        conn = self._get_db()
        cursor = conn.execute(
            f"""SELECT COALESCE(p.repo_full_name, h.repo_full_name) as repo_full_name,
                       h.pr_number,
                       COALESCE(p.pr_title, '') as pr_title,
                       COALESCE(p.pr_author, '') as pr_author,
                        COALESCE(p.pr_state, h.new_status) as pr_state,
                        COALESCE(p.pr_merged, 0) as pr_merged,
                        COALESCE(p.pr_url, '') as pr_url,
                        {pr_expr["body"]},
                        {pr_expr["comments"]},
                        COALESCE(p.created_at, '') as created_at,
                        COALESCE(p.updated_at, h.changed_at) as updated_at,
                        {pr_expr["closed_at"]},
                        {pr_expr["merged_at"]},
                        {pr_expr["draft"]},
                        {pr_expr["base_branch"]},
                        {pr_expr["head_branch"]},
                        {pr_expr["labels"]},
                        {pr_expr["changed_files"]},
                        {pr_expr["additions"]},
                        {pr_expr["deletions"]},
                        {pr_expr["merge_commit_sha"]},
                        h.old_status,
                        h.new_status as event_type,
                        h.changed_at as observed_at
                FROM pr_status_history h
                LEFT JOIN pr_state p
                  ON h.repo_full_name = p.repo_full_name
                 AND h.pr_number = p.pr_number
                WHERE {" AND ".join(where_parts)}
                ORDER BY h.changed_at DESC""",
            params,
        )
        return self._format_pr_export_rows(self._rows_as_dicts(cursor))

    def _get_pr_export_rows_from_notifications(self, since: datetime, status_filter: str | None, until: Optional[datetime] = None) -> list[dict]:
        """Export PR rows from sent-notification events as a fallback."""
        if not self._table_exists("pr_notifications") or not self._table_exists("pr_state"):
            return []

        pr_columns = self._table_columns("pr_state")
        pr_expr = self._pr_export_select_exprs(pr_columns, "p")
        where_parts = ["pn.sent_at >= ?"]
        params: list[Any] = [since.isoformat()]
        if status_filter:
            where_parts.append("pn.notification_type = ?")
            params.append(status_filter)
        if until is not None:
            where_parts.append("pn.sent_at < ?")
            params.append(until.isoformat())

        conn = self._get_db()
        cursor = conn.execute(
            f"""SELECT p.repo_full_name,
                       pn.pr_number,
                       COALESCE(p.pr_title, '') as pr_title,
                       COALESCE(p.pr_author, '') as pr_author,
                        COALESCE(p.pr_state, pn.notification_type) as pr_state,
                        COALESCE(p.pr_merged, 0) as pr_merged,
                        COALESCE(p.pr_url, '') as pr_url,
                        {pr_expr["body"]},
                        {pr_expr["comments"]},
                        COALESCE(p.created_at, '') as created_at,
                        COALESCE(p.updated_at, pn.sent_at) as updated_at,
                        {pr_expr["closed_at"]},
                        {pr_expr["merged_at"]},
                        {pr_expr["draft"]},
                        {pr_expr["base_branch"]},
                        {pr_expr["head_branch"]},
                        {pr_expr["labels"]},
                        {pr_expr["changed_files"]},
                        {pr_expr["additions"]},
                        {pr_expr["deletions"]},
                        {pr_expr["merge_commit_sha"]},
                        NULL as old_status,
                        pn.notification_type as event_type,
                        pn.sent_at as observed_at
                FROM pr_notifications pn
                JOIN pr_state p
                  ON pn.repo_full_name = p.repo_full_name
                 AND pn.pr_number = p.pr_number
                WHERE {" AND ".join(where_parts)}
                ORDER BY pn.sent_at DESC""",
            params,
        )
        return self._format_pr_export_rows(self._rows_as_dicts(cursor))

    def _get_pr_export_rows_from_state(self, since: datetime, status_filter: str | None, until: Optional[datetime] = None) -> list[dict]:
        """Export PR rows directly from current state when event tables are empty."""
        if not self._table_exists("pr_state"):
            return []

        pr_columns = self._table_columns("pr_state")
        pr_expr = self._pr_export_select_exprs(pr_columns, "pr_state")
        where_parts = ["COALESCE(updated_at, last_checked_at, created_at) >= ?"]
        params: list[Any] = [since.isoformat()]
        if status_filter == "merged":
            where_parts.append("pr_merged = 1")
        elif status_filter == "deleted":
            where_parts.append("pr_state = 'deleted'")
        if until is not None:
            where_parts.append("COALESCE(updated_at, last_checked_at, created_at) < ?")
            params.append(until.isoformat())

        conn = self._get_db()
        cursor = conn.execute(
            f"""SELECT repo_full_name,
                       pr_number,
                       COALESCE(pr_title, '') as pr_title,
                       COALESCE(pr_author, '') as pr_author,
                        COALESCE(pr_state, '') as pr_state,
                        COALESCE(pr_merged, 0) as pr_merged,
                        COALESCE(pr_url, '') as pr_url,
                        {pr_expr["body"]},
                        {pr_expr["comments"]},
                        COALESCE(created_at, '') as created_at,
                        COALESCE(updated_at, last_checked_at, created_at) as updated_at,
                        {pr_expr["closed_at"]},
                        {pr_expr["merged_at"]},
                        {pr_expr["draft"]},
                        {pr_expr["base_branch"]},
                        {pr_expr["head_branch"]},
                        {pr_expr["labels"]},
                        {pr_expr["changed_files"]},
                        {pr_expr["additions"]},
                        {pr_expr["deletions"]},
                        {pr_expr["merge_commit_sha"]},
                        NULL as old_status,
                        CASE
                           WHEN pr_state = 'deleted' THEN 'deleted'
                           WHEN pr_merged = 1 THEN 'merged'
                           WHEN pr_state = 'closed' THEN 'rejected'
                           WHEN pr_state = 'open' THEN 'open'
                           ELSE 'pr'
                       END as event_type,
                       COALESCE(updated_at, last_checked_at, created_at) as observed_at
                FROM pr_state
                WHERE {" AND ".join(where_parts)}
                ORDER BY observed_at DESC""",
            params,
        )
        return self._format_pr_export_rows(self._rows_as_dicts(cursor))

    def _format_pr_export_rows(self, items: list[dict]) -> list[dict]:
        """Format raw PR rows into the lbexport CSV shape."""
        rows = []
        for item in items:
            repo = item.get("repo_full_name") or ""
            pr_number = item.get("pr_number") or ""
            event_type = str(item.get("event_type") or "pr").strip().lower()
            title = self._clean_export_text(item.get("pr_title"), max_length=250) or "No title"
            url = item.get("pr_url") or (f"https://github.com/{repo}/pull/{pr_number}" if repo and pr_number else "")
            description = f"{event_type}: PR #{pr_number} {title}".strip()
            pr_body = self._clean_export_text(item.get("pr_body"), max_length=500)
            changed_file_paths = self.get_pr_changed_file_paths(repo, pr_number)
            changed_files = int(item.get("changed_files") or 0)
            old_status = item.get("old_status")
            current_seen_state = event_type
            if event_type == "pr":
                if item.get("pr_state") == "deleted":
                    current_seen_state = "deleted"
                elif bool(item.get("pr_merged")):
                    current_seen_state = "merged"
                else:
                    current_seen_state = str(item.get("pr_state") or "pr")
            latest_state_transition = f"{old_status} -> {current_seen_state}" if old_status else current_seen_state
            api_keywords = self.join_api_keywords(
                repo,
                title,
                pr_body,
                item.get("labels"),
                item.get("base_branch"),
                item.get("head_branch"),
                changed_file_paths,
            )
            priority_hint = self.derive_priority_hint(
                repo,
                api_keywords,
                changed_file_paths=changed_file_paths,
                title=title,
                body=pr_body,
                kind="pr",
                changed_files=changed_files,
                state_or_status=current_seen_state,
            )

            comments = []
            if old_status:
                comments.append(latest_state_transition)
            try:
                comments_count = int(item.get("comments_count") or 0)
            except (TypeError, ValueError):
                comments_count = 0
            if comments_count:
                comments.append(f"{comments_count} comments")
            if pr_body:
                comments.append(pr_body)
            observed_at = item.get("observed_at") or item.get("updated_at")
            if observed_at:
                comments.append(f"observed {observed_at}")

            rows.append(
                {
                    "url": url,
                    "repo": repo,
                    "author": item.get("pr_author") or "",
                    "description": description,
                    "comments": "; ".join(comments),
                    "pr_number": pr_number,
                    "pr_title": title,
                    "pr_body_first_500": pr_body,
                    "state": item.get("pr_state") or "",
                    "merged": self._csv_bool(item.get("pr_merged")),
                    "draft": self._csv_bool(item.get("pr_draft")),
                    "created_at": item.get("created_at") or "",
                    "updated_at": item.get("updated_at") or "",
                    "closed_at": item.get("closed_at") or "",
                    "merged_at": item.get("merged_at") or "",
                    "base_branch": item.get("base_branch") or "",
                    "head_branch": item.get("head_branch") or "",
                    "labels": item.get("labels") or "",
                    "changed_files": changed_files,
                    "additions": item.get("additions", 0),
                    "deletions": item.get("deletions", 0),
                    "merge_commit_sha": item.get("merge_commit_sha") or "",
                    "latest_state_transition": latest_state_transition,
                    "previous_seen_state": old_status or "",
                    "current_seen_state": current_seen_state,
                    "api_keywords": api_keywords,
                    "priority_hint": priority_hint,
                }
            )
        return rows

    def get_commit_changed_file_paths(self, repo: str, sha: str) -> str:
        """Return semicolon-delimited changed files for a stored commit."""
        if not repo or not sha or not self._table_exists("commit_files"):
            return ""
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT file_path FROM commit_files
               WHERE repo_full_name = ? AND commit_sha = ?
               ORDER BY file_path""",
            (repo, sha),
        )
        return ";".join(row[0] for row in cursor.fetchall() if row[0])

    def get_pr_changed_file_paths(self, repo: str, pr_number: Any) -> str:
        """Return semicolon-delimited changed files for a stored PR."""
        if not repo or not pr_number or not self._table_exists("pr_files"):
            return ""
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT file_path FROM pr_files
               WHERE repo_full_name = ? AND pr_number = ?
               ORDER BY file_path""",
            (repo, pr_number),
        )
        return ";".join(row[0] for row in cursor.fetchall() if row[0])

    def get_latest_pr_state_export_rows(self, since: datetime, until: Optional[datetime] = None) -> list[dict]:
        """Build latest_pr_state.csv rows from the current PR state table."""
        rows = self._get_pr_export_rows_from_state(since, None, until)
        latest_rows = []
        for row in rows:
            latest_rows.append(
                {
                    "url": row.get("url", ""),
                    "repo": row.get("repo", ""),
                    "pr_number": row.get("pr_number", ""),
                    "pr_title": row.get("pr_title", ""),
                    "latest_state": row.get("current_seen_state", ""),
                    "merged": row.get("merged", ""),
                    "draft": row.get("draft", ""),
                    "latest_observed_at": row.get("updated_at") or row.get("observed_at") or "",
                    "previous_seen_state": row.get("previous_seen_state", ""),
                    "latest_state_transition": row.get("latest_state_transition", ""),
                    "base_branch": row.get("base_branch", ""),
                    "head_branch": row.get("head_branch", ""),
                    "labels": row.get("labels", ""),
                    "priority_hint": row.get("priority_hint", ""),
                }
            )
        latest_rows.sort(key=lambda item: str(item.get("latest_observed_at", "")), reverse=True)
        latest_rows.sort(
            key=lambda item: {"high": 0, "medium": 1, "low": 2}.get(
                str(item.get("priority_hint", "")).lower(),
                3,
            )
        )
        return latest_rows

    def get_changed_files_index_rows(self, since: datetime, until: Optional[datetime] = None) -> list[dict]:
        """Build changed_files_index.csv rows from persisted commit and PR file metadata."""
        rows: list[dict] = []
        conn = self._get_db()

        if self._table_exists("commit_files"):
            commit_where_parts = ["sn.sent_at >= ?"]
            commit_params: list[Any] = [since.isoformat()]
            if until is not None:
                commit_where_parts.append("sn.sent_at < ?")
                commit_params.append(until.isoformat())
            cursor = conn.execute(
                f"""SELECT cf.repo_full_name, cf.commit_sha, cf.commit_sha_full, cf.file_path,
                          cf.status, cf.additions, cf.deletions, cf.patch_url, cf.raw_url,
                          COALESCE(cs.commit_url, '') as commit_url,
                          COALESCE(sn.sent_at, '') as observed_at
                   FROM commit_files cf
                   JOIN sent_notifications sn
                     ON cf.repo_full_name = sn.repo_full_name
                    AND cf.commit_sha = sn.commit_sha
                   LEFT JOIN commit_stats cs
                     ON cf.repo_full_name = cs.repo_full_name
                    AND cf.commit_sha = cs.commit_sha
                   WHERE {" AND ".join(commit_where_parts)}
                   ORDER BY sn.sent_at DESC, cf.repo_full_name, cf.file_path""",
                commit_params,
            )
            for item in self._rows_as_dicts(cursor):
                matched_keywords = self.join_api_keywords(item.get("file_path"))
                rows.append(
                    {
                        "url": item.get("commit_url") or f"https://github.com/{item.get('repo_full_name')}/commit/{item.get('commit_sha_full') or item.get('commit_sha')}",
                        "repo": item.get("repo_full_name", ""),
                        "kind": "commit",
                        "sha_or_pr": item.get("commit_sha_full") or item.get("commit_sha", ""),
                        "file_path": item.get("file_path", ""),
                        "status": item.get("status", ""),
                        "additions": item.get("additions", 0),
                        "deletions": item.get("deletions", 0),
                        "patch_url": item.get("patch_url", ""),
                        "raw_url": item.get("raw_url", ""),
                        "matched_keywords": matched_keywords,
                        "observed_at": item.get("observed_at", ""),
                    }
                )

        if self._table_exists("pr_files") and self._table_exists("pr_state"):
            pr_where_parts = ["COALESCE(p.updated_at, p.last_checked_at, p.created_at) >= ?"]
            pr_params: list[Any] = [since.isoformat()]
            if until is not None:
                pr_where_parts.append("COALESCE(p.updated_at, p.last_checked_at, p.created_at) < ?")
                pr_params.append(until.isoformat())
            cursor = conn.execute(
                f"""SELECT pf.repo_full_name, pf.pr_number, pf.file_path, pf.status,
                          pf.additions, pf.deletions, pf.patch_url, pf.raw_url,
                          COALESCE(p.pr_url, '') as pr_url,
                          COALESCE(p.updated_at, p.last_checked_at, p.created_at, '') as observed_at
                   FROM pr_files pf
                   JOIN pr_state p
                     ON pf.repo_full_name = p.repo_full_name
                    AND pf.pr_number = p.pr_number
                   WHERE {" AND ".join(pr_where_parts)}
                   ORDER BY observed_at DESC, pf.repo_full_name, pf.pr_number, pf.file_path""",
                pr_params,
            )
            for item in self._rows_as_dicts(cursor):
                matched_keywords = self.join_api_keywords(item.get("file_path"))
                rows.append(
                    {
                        "url": item.get("pr_url") or f"https://github.com/{item.get('repo_full_name')}/pull/{item.get('pr_number')}",
                        "repo": item.get("repo_full_name", ""),
                        "kind": "pr",
                        "sha_or_pr": f"PR#{item.get('pr_number')}",
                        "file_path": item.get("file_path", ""),
                        "status": item.get("status", ""),
                        "additions": item.get("additions", 0),
                        "deletions": item.get("deletions", 0),
                        "patch_url": item.get("patch_url", ""),
                        "raw_url": item.get("raw_url", ""),
                        "matched_keywords": matched_keywords,
                        "observed_at": item.get("observed_at", ""),
                    }
                )

        return rows

    def get_api_watch_hit_rows(
        self,
        rows_by_type: dict[str, list[dict]],
        changed_file_rows: list[dict],
    ) -> list[dict]:
        """Build api_watch_hits.csv from row keyword matches and file-path matches."""
        rows: list[dict] = []
        seen: set[tuple[str, str, str]] = set()
        for export_type, source_rows in rows_by_type.items():
            kind = "commit" if export_type == "repo" else ("newrepo" if export_type == "newrepos" else "pr")
            for row in source_rows:
                matched = row.get("api_keywords") or ""
                if not matched:
                    continue
                title = row.get("commit_title") or row.get("pr_title") or row.get("description") or ""
                changed_paths = row.get("changed_file_paths") or self.get_pr_changed_file_paths(row.get("repo", ""), row.get("pr_number", ""))
                key = (str(row.get("url", "")), kind, matched)
                if key in seen:
                    continue
                seen.add(key)
                rows.append(
                    {
                        "url": row.get("url", ""),
                        "repo": row.get("repo", ""),
                        "kind": kind,
                        "title": title,
                        "matched_keywords": matched,
                        "changed_file_paths": changed_paths,
                        "observed_at": row.get("observed_at") or row.get("updated_at") or row.get("created_at") or "",
                        "priority_hint": row.get("priority_hint", ""),
                    }
                )

        for file_row in changed_file_rows:
            matched = file_row.get("matched_keywords") or ""
            if not matched:
                continue
            key = (str(file_row.get("url", "")), str(file_row.get("kind", "")), matched)
            if key in seen:
                continue
            seen.add(key)
            rows.append(
                {
                    "url": file_row.get("url", ""),
                    "repo": file_row.get("repo", ""),
                    "kind": file_row.get("kind", ""),
                    "title": file_row.get("file_path", ""),
                    "matched_keywords": matched,
                    "changed_file_paths": file_row.get("file_path", ""),
                    "observed_at": file_row.get("observed_at", ""),
                    "priority_hint": self.derive_priority_hint(
                        file_row.get("repo", ""),
                        matched,
                        changed_file_paths=file_row.get("file_path", ""),
                    ),
                }
            )

        rows.sort(key=lambda item: str(item.get("observed_at", "")), reverse=True)
        rows.sort(
            key=lambda item: {"high": 0, "medium": 1, "low": 2}.get(
                str(item.get("priority_hint", "")).lower(),
                3,
            )
        )
        return rows

    def get_high_priority_rows(self, rows_by_type: dict[str, list[dict]]) -> list[dict]:
        """Build high_priority.csv from configured priority repos and high-priority hits."""
        rows: list[dict] = []
        for export_type, source_rows in rows_by_type.items():
            kind = "commit" if export_type == "repo" else ("newrepo" if export_type == "newrepos" else "pr")
            for row in source_rows:
                priority_hint = str(row.get("priority_hint") or "")
                if not self.is_high_priority_repo(row.get("repo", "")) and priority_hint.lower() != "high":
                    continue
                rows.append(
                    {
                        "url": row.get("url", ""),
                        "repo": row.get("repo", ""),
                        "kind": kind,
                        "title": row.get("commit_title") or row.get("pr_title") or row.get("description") or "",
                        "state_or_sha": row.get("current_seen_state") or row.get("commit_sha_short") or "",
                        "matched_keywords": row.get("api_keywords", ""),
                        "changed_file_paths": row.get("changed_file_paths") or self.get_pr_changed_file_paths(row.get("repo", ""), row.get("pr_number", "")),
                        "observed_at": row.get("observed_at") or row.get("updated_at") or row.get("created_at") or "",
                        "priority_hint": priority_hint,
                    }
                )
        return rows

    def get_raw_export_payloads(self, since: datetime, until: Optional[datetime] = None) -> dict[str, str]:
        """Return raw GitHub JSON payloads to include inside all-category ZIP exports."""
        payloads: dict[str, str] = {}
        conn = self._get_db()

        if self._table_exists("commit_stats") and "raw_json" in self._table_columns("commit_stats"):
            commit_where_parts = ["sn.sent_at >= ?", "COALESCE(cs.raw_json, '') != ''"]
            commit_params: list[Any] = [since.isoformat()]
            if until is not None:
                commit_where_parts.append("sn.sent_at < ?")
                commit_params.append(until.isoformat())
            cursor = conn.execute(
                f"""SELECT cs.repo_full_name, cs.commit_sha, COALESCE(cs.commit_sha_full, cs.commit_sha) as commit_sha_full,
                          cs.raw_json
                   FROM commit_stats cs
                   JOIN sent_notifications sn
                     ON cs.repo_full_name = sn.repo_full_name
                    AND cs.commit_sha = sn.commit_sha
                   WHERE {" AND ".join(commit_where_parts)}""",
                commit_params,
            )
            for item in self._rows_as_dicts(cursor):
                raw_path = "raw/commits/" + self._safe_raw_export_name(
                    item.get("repo_full_name", ""),
                    item.get("commit_sha_full") or item.get("commit_sha") or "commit",
                )
                payloads[raw_path] = item.get("raw_json") or ""

        pr_columns = self._table_columns("pr_state")
        if self._table_exists("pr_state") and "raw_json" in pr_columns:
            pr_where_parts = [
                "COALESCE(updated_at, last_checked_at, created_at) >= ?",
                "(COALESCE(raw_json, '') != '' OR COALESCE(files_raw_json, '') != '')",
            ]
            pr_params: list[Any] = [since.isoformat()]
            if until is not None:
                pr_where_parts.append("COALESCE(updated_at, last_checked_at, created_at) < ?")
                pr_params.append(until.isoformat())
            cursor = conn.execute(
                f"""SELECT repo_full_name, pr_number, raw_json, files_raw_json
                   FROM pr_state
                   WHERE {" AND ".join(pr_where_parts)}""",
                pr_params,
            )
            for item in self._rows_as_dicts(cursor):
                repo = item.get("repo_full_name", "")
                pr_number = item.get("pr_number", "")
                if item.get("raw_json"):
                    payloads["raw/pulls/" + self._safe_raw_export_name(repo, str(pr_number))] = item.get("raw_json") or ""
                if item.get("files_raw_json"):
                    payloads["raw/pull-files/" + self._safe_raw_export_name(repo, f"{pr_number}.files")] = item.get("files_raw_json") or ""

        return payloads

    @staticmethod
    def _compute_hash_key(*fields: Any) -> str:
        """Compute a deterministic SQLite key from stable fields."""
        raw = "|".join(str(field or "") for field in fields)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @staticmethod
    def normalize_signature_value(value: Any) -> str:
        """Normalize a signature pattern for dedupe while preserving readable bytes."""
        text = str(value or "").replace("\r\n", "\n").replace("\r", "\n")
        text = re.sub(r"\s+", " ", text).strip()
        return text

    @staticmethod
    def is_probable_signature_value(value: Any) -> bool:
        """Return True when a Sig/Sigs string looks like a byte-pattern signature."""
        normalized = GitHubMonitor.normalize_signature_value(value)
        if len(normalized) < 4:
            return False
        if normalized.lower().startswith(("http://", "https://")):
            return False

        tokens = [token.strip() for token in re.split(r"[\s,]+", normalized) if token.strip()]
        sig_tokens = [
            token
            for token in tokens
            if re.fullmatch(r"(?i)([0-9a-f]{2}|\?\?|[0-9a-f?]{2})", token)
        ]
        if len(sig_tokens) >= 4:
            return True
        if len(sig_tokens) >= 2 and "?" in normalized:
            return True
        if len(re.findall(r"\\x[0-9a-fA-F]{2}", normalized)) >= 4:
            return True
        return False

    @staticmethod
    def signature_key_for_value(value: Any) -> tuple[str, str]:
        """Return (sig_key, normalized_value) for a signature literal."""
        normalized = GitHubMonitor.normalize_signature_value(value)
        return GitHubMonitor._compute_hash_key(normalized.lower()), normalized

    @staticmethod
    def _line_is_commented_before_match(text: str, match_start: int) -> bool:
        """Best-effort skip for line comments before a Sig/Sigs assignment."""
        line_start = text.rfind("\n", 0, match_start) + 1
        prefix = text[line_start:match_start]
        comment_pos = prefix.find("//")
        return comment_pos >= 0

    @staticmethod
    def _csharp_string_prefix(text: str, quote_index: int) -> str:
        """Return immediate @/$ string-prefix characters before a quote."""
        chars: list[str] = []
        index = quote_index - 1
        while index >= 0 and text[index] in "@$":
            chars.append(text[index])
            index -= 1
        return "".join(reversed(chars))

    @staticmethod
    def _skip_csharp_string(text: str, start: int) -> int:
        """Return the index just after a C# string literal that starts at a quote."""
        quote_count = 0
        while start + quote_count < len(text) and text[start + quote_count] == '"':
            quote_count += 1

        if quote_count >= 3:
            end_marker = '"' * quote_count
            end = text.find(end_marker, start + quote_count)
            return len(text) if end < 0 else end + quote_count

        prefix = GitHubMonitor._csharp_string_prefix(text, start)
        verbatim = "@" in prefix
        i = start + 1
        while i < len(text):
            char = text[i]
            if verbatim:
                if char == '"':
                    if i + 1 < len(text) and text[i + 1] == '"':
                        i += 2
                        continue
                    return i + 1
                i += 1
                continue

            if char == "\\":
                i += 2
                continue
            if char == '"':
                return i + 1
            i += 1

        return len(text)

    @staticmethod
    def _extract_csharp_string_literals(text: str) -> list[str]:
        """Extract string literal values from a C# expression."""
        values: list[str] = []
        i = 0
        while i < len(text):
            if text.startswith("//", i):
                newline = text.find("\n", i + 2)
                i = len(text) if newline < 0 else newline + 1
                continue
            if text.startswith("/*", i):
                end = text.find("*/", i + 2)
                i = len(text) if end < 0 else end + 2
                continue
            if text[i] != '"':
                i += 1
                continue

            quote_count = 0
            while i + quote_count < len(text) and text[i + quote_count] == '"':
                quote_count += 1

            if quote_count >= 3:
                end_marker = '"' * quote_count
                end = text.find(end_marker, i + quote_count)
                if end < 0:
                    break
                values.append(text[i + quote_count:end].strip("\n"))
                i = end + quote_count
                continue

            prefix = GitHubMonitor._csharp_string_prefix(text, i)
            verbatim = "@" in prefix
            i += 1
            chars: list[str] = []
            while i < len(text):
                char = text[i]
                if verbatim:
                    if char == '"':
                        if i + 1 < len(text) and text[i + 1] == '"':
                            chars.append('"')
                            i += 2
                            continue
                        i += 1
                        break
                    chars.append(char)
                    i += 1
                    continue

                if char == "\\":
                    if i + 1 >= len(text):
                        break
                    escape = text[i + 1]
                    escape_map = {
                        '"': '"',
                        "\\": "\\",
                        "n": "\n",
                        "r": "\r",
                        "t": "\t",
                        "0": "\0",
                    }
                    chars.append(escape_map.get(escape, escape))
                    i += 2
                    continue
                if char == '"':
                    i += 1
                    break
                chars.append(char)
                i += 1

            values.append("".join(chars))

        return values

    @staticmethod
    def _extract_assignment_expression(text: str, assignment_value_start: int) -> str:
        """Extract the RHS expression for a Sig/Sigs assignment."""
        start = assignment_value_start
        while start < len(text) and text[start].isspace():
            start += 1

        end_limit = min(len(text), start + SIG_SCAN_ASSIGNMENT_SCAN_CHARS)
        depth = 0
        saw_string = False
        i = start
        while i < end_limit:
            if text.startswith("//", i):
                newline = text.find("\n", i + 2, end_limit)
                i = end_limit if newline < 0 else newline + 1
                continue
            if text.startswith("/*", i):
                comment_end = text.find("*/", i + 2, end_limit)
                i = end_limit if comment_end < 0 else comment_end + 2
                continue

            char = text[i]
            if char == '"':
                saw_string = True
                i = GitHubMonitor._skip_csharp_string(text, i)
                continue
            if char in "([{":
                depth += 1
            elif char in ")]}":
                depth = max(0, depth - 1)
            elif saw_string and depth == 0 and char in ";,\n":
                return text[start:i]
            i += 1

        return text[start:end_limit]

    @staticmethod
    def _clean_signature_alias(value: Any) -> str:
        """Return a compact alias/name for display."""
        text = str(value or "").strip().strip(",;")
        text = re.sub(r"\s+", " ", text)
        if text.startswith("nameof(") and text.endswith(")"):
            text = text[7:-1].strip()
        return text[:120]

    @staticmethod
    def _derive_signature_alias(lines: list[str], line_index: int, file_path: str) -> str:
        """Find a nearby Name/Key/Id-style value to use as an AKA label."""
        name_field_regex = "|".join(re.escape(field) for field in SIG_ALIAS_FIELDS)
        quoted_pattern = re.compile(
            rf"\b(?:{name_field_regex})\s*=\s*(?:@|\$|@\$|\$@)?\"([^\"]+)\"",
            re.IGNORECASE,
        )
        nameof_pattern = re.compile(
            rf"\b(?:{name_field_regex})\s*=\s*nameof\(([^)]+)\)",
            re.IGNORECASE,
        )
        constructor_pattern = re.compile(r"\bnew\s+\w[\w.<>,\s]*\(\s*(?:@|\$|@\$|\$@)?\"([^\"]+)\"")
        variable_pattern = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*=\s*new\b")

        start = max(0, line_index - 12)
        end = min(len(lines), line_index + 8)
        ordered_indexes = list(range(line_index, start - 1, -1)) + list(range(line_index + 1, end))

        for index in ordered_indexes:
            line = lines[index]
            for pattern in (quoted_pattern, nameof_pattern, constructor_pattern):
                match = pattern.search(line)
                if match:
                    alias = GitHubMonitor._clean_signature_alias(match.group(1))
                    if alias:
                        return alias

        for index in range(line_index, start - 1, -1):
            match = variable_pattern.search(lines[index])
            if match:
                alias = GitHubMonitor._clean_signature_alias(match.group(1))
                if alias and alias.lower() not in {"sig", "sigs"}:
                    return alias

        return Path(file_path).stem[:120]

    @staticmethod
    def _derive_signature_alias_from_lhs(lhs: str, lines: list[str], line_index: int, file_path: str) -> str:
        """Use the left-hand side of a scanner assignment as the AKA label."""
        cleaned = re.sub(r"\s+", "", str(lhs or ""))
        cleaned = re.sub(r"\[[^\]]*\]", "", cleaned)
        cleaned = cleaned.strip(".")
        if cleaned:
            alias = cleaned.split(".")[-1]
            alias = GitHubMonitor._clean_signature_alias(alias)
            if alias and alias.lower() not in {"sig", "sigs", "signature", "address", "addr", "ptr"}:
                return alias

        return GitHubMonitor._derive_signature_alias(lines, line_index, file_path)

    @staticmethod
    def _extract_attribute_block(text: str, attribute_start: int, max_chars: int = 2500) -> tuple[str, int]:
        """Extract a C# attribute block that starts at '['."""
        end_limit = min(len(text), attribute_start + max_chars)
        depth = 0
        i = attribute_start
        while i < end_limit:
            if text.startswith("//", i):
                newline = text.find("\n", i + 2, end_limit)
                i = end_limit if newline < 0 else newline + 1
                continue
            if text.startswith("/*", i):
                comment_end = text.find("*/", i + 2, end_limit)
                i = end_limit if comment_end < 0 else comment_end + 2
                continue

            char = text[i]
            if char == '"':
                i = GitHubMonitor._skip_csharp_string(text, i)
                continue
            if char == "[":
                depth += 1
            elif char == "]":
                depth = max(0, depth - 1)
                if depth == 0:
                    return text[attribute_start : i + 1], i + 1
            i += 1

        return text[attribute_start:end_limit], end_limit

    @staticmethod
    def _derive_signature_alias_after_attribute(text: str, block_end: int, lines: list[str], line_index: int, file_path: str) -> str:
        """Find the field/property/method that follows a [Signature(...)] attribute."""
        tail = text[block_end : min(len(text), block_end + 1200)]
        tail = re.sub(r"^\s*(?:\[[^\]]+\]\s*)+", "", tail, flags=re.DOTALL)
        statement_lines: list[str] = []
        for raw_line in tail.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            if line.startswith("["):
                continue
            statement_lines.append(line)
            if any(marker in line for marker in (";", "=", "{", "=>", ")")):
                break
            if len(statement_lines) >= 6:
                break

        statement = " ".join(statement_lines)
        ignored = {
            "if",
            "for",
            "foreach",
            "while",
            "switch",
            "using",
            "return",
            "new",
            "get",
            "set",
            "init",
            "nameof",
            "typeof",
            "sizeof",
        }

        for pattern in (
            r"\b([A-Za-z_][A-Za-z0-9_]*)\s*(?:=|;|\{|=>)",
            r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(",
        ):
            candidates = [
                GitHubMonitor._clean_signature_alias(match.group(1))
                for match in re.finditer(pattern, statement)
            ]
            for candidate in reversed(candidates):
                if candidate and candidate.lower() not in ignored:
                    return candidate

        return GitHubMonitor._derive_signature_alias(lines, line_index, file_path)

    @staticmethod
    def extract_signature_matches_from_text(text: str, file_path: str) -> list[SignatureMatch]:
        """Extract literal signature assignments, attributes, and scanner-call byte patterns."""
        matches: list[SignatureMatch] = []
        seen_match_keys: set[tuple[str, str, int]] = set()
        seen_sig_line_keys: set[tuple[str, int]] = set()
        lines = text.splitlines()

        def add_match(
            value: Any,
            alias: str,
            field_name: str,
            line_number: int,
            context: str,
        ) -> None:
            normalized = GitHubMonitor.normalize_signature_value(value)
            if not GitHubMonitor.is_probable_signature_value(normalized):
                return
            sig_key, normalized_signature = GitHubMonitor.signature_key_for_value(normalized)
            sig_line_key = (sig_key, line_number)
            if sig_line_key in seen_sig_line_keys:
                return
            local_key = (sig_key, alias.lower(), line_number)
            if local_key in seen_match_keys:
                return
            seen_match_keys.add(local_key)
            seen_sig_line_keys.add(sig_line_key)
            matches.append(
                SignatureMatch(
                    signature_text=normalized,
                    normalized_signature=normalized_signature,
                    sig_key=sig_key,
                    signature_name=alias,
                    signature_field=field_name[:120],
                    line_number=line_number,
                    context=context[:1000],
                )
            )

        assignment_pattern = re.compile(r"\b(?P<field>Sigs|Sig)\s*=", re.IGNORECASE)

        for match in assignment_pattern.finditer(text):
            if GitHubMonitor._line_is_commented_before_match(text, match.start()):
                continue

            field_name = match.group("field")
            expression = GitHubMonitor._extract_assignment_expression(text, match.end())
            literal_values = GitHubMonitor._extract_csharp_string_literals(expression)
            if not literal_values:
                continue

            if field_name.lower() == "sig":
                values = ["".join(literal_values)] if "+" in expression and len(literal_values) > 1 else [literal_values[0]]
            else:
                values = literal_values

            line_number = text.count("\n", 0, match.start()) + 1
            line_index = max(0, min(len(lines) - 1, line_number - 1)) if lines else 0
            context_start = max(0, line_index - SIG_SCAN_CONTEXT_LINES)
            context_end = min(len(lines), line_index + SIG_SCAN_CONTEXT_LINES + 1)
            context = "\n".join(lines[context_start:context_end]).strip()
            alias = GitHubMonitor._derive_signature_alias(lines, line_index, file_path)

            for value in values:
                add_match(value, alias, field_name, line_number, context)

        attribute_pattern = re.compile(r"\[\s*(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)*Signature(?:Attribute)?\s*\(", re.IGNORECASE)
        for match in attribute_pattern.finditer(text):
            if GitHubMonitor._line_is_commented_before_match(text, match.start()):
                continue

            attribute_block, block_end = GitHubMonitor._extract_attribute_block(text, match.start())
            literal_values = GitHubMonitor._extract_csharp_string_literals(attribute_block)
            if not literal_values:
                continue

            line_number = text.count("\n", 0, match.start()) + 1
            line_index = max(0, min(len(lines) - 1, line_number - 1)) if lines else 0
            context_start = max(0, line_index - SIG_SCAN_CONTEXT_LINES)
            context_end = min(len(lines), line_index + SIG_SCAN_CONTEXT_LINES + 6)
            context = "\n".join(lines[context_start:context_end]).strip()

            alias = ""
            alias_match = re.search(r"\b(?:DetourName|Name|Key|Identifier)\s*=\s*nameof\(([^)]+)\)", attribute_block, re.IGNORECASE)
            if alias_match:
                alias = GitHubMonitor._clean_signature_alias(alias_match.group(1).split(".")[-1])
            if not alias:
                alias_match = re.search(r"\b(?:DetourName|Name|Key|Identifier)\s*=\s*(?:@|\$|@\$|\$@)?\"([^\"]+)\"", attribute_block, re.IGNORECASE)
                if alias_match:
                    alias = GitHubMonitor._clean_signature_alias(alias_match.group(1))
            if not alias:
                alias = GitHubMonitor._derive_signature_alias_after_attribute(text, block_end, lines, line_index, file_path)

            add_match(literal_values[0], alias, "SignatureAttribute", line_number, context)

        scanner_call_pattern = re.compile(
            r"(?P<lhs>\b(?:this\s*\.\s*)?[A-Za-z_][A-Za-z0-9_]*(?:\s*\.\s*[A-Za-z_][A-Za-z0-9_]*)*)"
            r"\s*=\s*"
            r"(?P<scanner>\b(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)*sig[A-Za-z0-9_]*\s*\.\s*)"
            rf"(?P<method>{SIG_SCAN_METHOD_PATTERN})\s*\(",
            re.IGNORECASE,
        )

        for match in scanner_call_pattern.finditer(text):
            if GitHubMonitor._line_is_commented_before_match(text, match.start()):
                continue

            expression = GitHubMonitor._extract_assignment_expression(text, match.start("scanner"))
            literal_values = GitHubMonitor._extract_csharp_string_literals(expression)
            if not literal_values:
                continue

            line_number = text.count("\n", 0, match.start()) + 1
            line_index = max(0, min(len(lines) - 1, line_number - 1)) if lines else 0
            context_start = max(0, line_index - SIG_SCAN_CONTEXT_LINES)
            context_end = min(len(lines), line_index + SIG_SCAN_CONTEXT_LINES + 1)
            context = "\n".join(lines[context_start:context_end]).strip()
            alias = GitHubMonitor._derive_signature_alias_from_lhs(match.group("lhs"), lines, line_index, file_path)
            scanner_name = re.sub(r"\s+", "", match.group("scanner")).strip(".")
            field_name = f"{scanner_name}.{match.group('method')}" if scanner_name else match.group("method")

            add_match(literal_values[0], alias, field_name, line_number, context)

        general_scanner_call_pattern = re.compile(
            r"(?P<scanner>\b(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)*(?:sig[A-Za-z0-9_]*|scanner|signatureScanner)\s*\.\s*)"
            rf"(?P<method>{SIG_SCAN_METHOD_PATTERN})\s*\(",
            re.IGNORECASE,
        )

        for match in general_scanner_call_pattern.finditer(text):
            if GitHubMonitor._line_is_commented_before_match(text, match.start()):
                continue

            expression = GitHubMonitor._extract_assignment_expression(text, match.start("scanner"))
            literal_values = GitHubMonitor._extract_csharp_string_literals(expression)
            if not literal_values:
                continue

            line_number = text.count("\n", 0, match.start()) + 1
            line_index = max(0, min(len(lines) - 1, line_number - 1)) if lines else 0
            context_start = max(0, line_index - SIG_SCAN_CONTEXT_LINES)
            context_end = min(len(lines), line_index + SIG_SCAN_CONTEXT_LINES + 1)
            context = "\n".join(lines[context_start:context_end]).strip()
            alias = GitHubMonitor._derive_signature_alias(lines, line_index, file_path)
            scanner_name = re.sub(r"\s+", "", match.group("scanner")).strip(".")
            field_name = f"{scanner_name}.{match.group('method')}" if scanner_name else match.group("method")

            add_match(literal_values[0], alias, field_name, line_number, context)

        return matches

    @staticmethod
    def extract_signature_matches_from_search_item(item: dict, file_path: str) -> list[SignatureMatch]:
        """Extract signature matches directly from GitHub code-search text fragments."""
        matches: list[SignatureMatch] = []
        seen: set[tuple[str, str, str]] = set()
        text_matches = item.get("text_matches") if isinstance(item, dict) else []
        if not isinstance(text_matches, list):
            return matches

        for text_match in text_matches:
            if not isinstance(text_match, dict):
                continue
            fragment = str(text_match.get("fragment") or "")
            if not fragment:
                continue

            for match in GitHubMonitor.extract_signature_matches_from_text(fragment, file_path):
                dedupe_key = (match.sig_key, match.signature_name.lower(), match.signature_field.lower())
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)
                match.line_number = 0
                match.context = fragment[:1000]
                matches.append(match)

        return matches

    def get_signature_refresh_repos(self) -> list[str]:
        """Return monitored repos with GitHub activity at or after IGNORE_BEFORE_DATE."""
        repos = self.load_repos()
        if not repos:
            return []

        if IGNORE_BEFORE_DATETIME is None:
            selected = repos
        else:
            active_repo_keys: set[str] = set()
            conn = self._get_db()

            def mark_if_recent(repo_name: Any, *timestamps: Any) -> None:
                repo_text = str(repo_name or "").strip()
                if not repo_text:
                    return
                for timestamp in timestamps:
                    parsed = self.parse_github_timestamp(str(timestamp or ""))
                    if parsed is not None and parsed >= IGNORE_BEFORE_DATETIME:
                        active_repo_keys.add(repo_text.lower())
                        return

            cursor = conn.execute(
                """SELECT repo_full_name, last_commit_date, last_repo_pushed_at
                   FROM repo_state"""
            )
            for row in cursor.fetchall():
                mark_if_recent(row[0], *row[1:])

            if self._table_exists("commit_stats"):
                cursor = conn.execute("SELECT repo_full_name, commit_date FROM commit_stats")
                for row in cursor.fetchall():
                    mark_if_recent(row[0], row[1])

            selected = [repo for repo in repos if repo.lower() in active_repo_keys]

        return selected

    def get_signature_repo_activity_map(self) -> dict[str, float]:
        """Return latest known activity timestamps for repos to prioritize signature scans."""
        activity: dict[str, float] = {}
        conn = self._get_db()

        def record_activity(repo_name: Any, *timestamps: Any) -> None:
            repo_key = str(repo_name or "").strip().lower()
            if not repo_key:
                return
            latest = activity.get(repo_key, 0.0)
            for timestamp in timestamps:
                parsed = self.parse_github_timestamp(str(timestamp or ""))
                if parsed is None:
                    continue
                latest = max(latest, parsed.timestamp())
            if latest > 0:
                activity[repo_key] = latest

        cursor = conn.execute(
            """SELECT repo_full_name, last_commit_date, last_repo_pushed_at, last_repo_updated_at,
                      last_pr_repo_updated_at
               FROM repo_state"""
        )
        for row in cursor.fetchall():
            record_activity(row[0], *row[1:])

        if self._table_exists("commit_stats"):
            cursor = conn.execute("SELECT repo_full_name, commit_date FROM commit_stats")
            for row in cursor.fetchall():
                record_activity(row[0], row[1])

        if self._table_exists("pr_state"):
            cursor = conn.execute(
                """SELECT repo_full_name, created_at, updated_at, closed_at, merged_at
                   FROM pr_state"""
            )
            for row in cursor.fetchall():
                record_activity(row[0], *row[1:])

        return activity

    def sort_signature_repos(self, repos: list[str]) -> list[str]:
        """Prefer recently active/high-priority repos, while rotating old scan state."""
        if not repos:
            return []

        conn = self._get_db()
        cursor = conn.execute(
            """SELECT repo_full_name, last_checked_at, matches_found
               FROM game_signature_repo_scans
               WHERE parser_version = ?""",
            (SIG_SCAN_PARSER_VERSION,),
        )
        scan_state = {
            str(row[0] or "").lower(): {
                "last_checked_at": str(row[1] or ""),
                "matches_found": int(row[2] or 0),
            }
            for row in cursor.fetchall()
        }
        activity_map = self.get_signature_repo_activity_map()

        def repo_sort_key(repo: str) -> tuple[int, int, int, float, str, str]:
            repo_key = repo.lower()
            state = scan_state.get(repo_key) or {}
            last_checked = str(state.get("last_checked_at") or "")
            matches_found = int(state.get("matches_found") or 0)
            scan_rank = 0 if not last_checked else (1 if matches_found <= 0 else 2)
            high_priority_rank = 0 if self.is_high_priority_repo(repo) else 1
            activity_ts = activity_map.get(repo_key, 0.0)
            active_since_cutoff_rank = 1
            if IGNORE_BEFORE_DATETIME is not None and activity_ts >= IGNORE_BEFORE_DATETIME.timestamp():
                active_since_cutoff_rank = 0
            elif IGNORE_BEFORE_DATETIME is None and activity_ts > 0:
                active_since_cutoff_rank = 0
            return (
                active_since_cutoff_rank,
                -activity_ts,
                high_priority_rank,
                scan_rank,
                last_checked,
                repo_key,
            )

        return sorted(repos, key=repo_sort_key)

    def record_signature_repo_scan(self, repo: str, files_found: int, matches_found: int) -> None:
        """Record that a repo was reached by the signature refresh."""
        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO game_signature_repo_scans
                   (repo_full_name, parser_version, last_checked_at, files_found, matches_found)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name, parser_version) DO UPDATE SET
                   last_checked_at=excluded.last_checked_at,
                   files_found=excluded.files_found,
                   matches_found=excluded.matches_found""",
                (repo, SIG_SCAN_PARSER_VERSION, now, max(0, int(files_found)), max(0, int(matches_found))),
            )
            conn.commit()
            self._checkpoint_wal_schema(
                conn,
                self._schema_for_table("game_signature_repo_scans") or "main",
                label="signature database",
            )

    def has_signature_repo_scan(self, repo: str) -> bool:
        """Return whether the current parser has already scanned a repo for signatures."""
        repo = str(repo or "").strip()
        if not repo:
            return False
        conn = self._get_db()
        row = conn.execute(
            """SELECT 1
               FROM game_signature_repo_scans
               WHERE repo_full_name = ?
                 AND parser_version = ?
               LIMIT 1""",
            (repo, SIG_SCAN_PARSER_VERSION),
        ).fetchone()
        return row is not None

    def record_signature_file_scan(self, repo: str, file_path: str, match_count: int, last_error: str = "") -> None:
        """Record that one candidate file was inspected by the current parser."""
        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO game_signature_file_scans
                   (repo_full_name, file_path, parser_version, last_checked_at, match_count, last_error)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name, file_path, parser_version) DO UPDATE SET
                   last_checked_at=excluded.last_checked_at,
                   match_count=excluded.match_count,
                   last_error=excluded.last_error""",
                (repo, file_path, SIG_SCAN_PARSER_VERSION, now, max(0, int(match_count)), last_error[:200]),
            )
            conn.commit()
            self._checkpoint_wal_schema(
                conn,
                self._schema_for_table("game_signature_file_scans") or "main",
                label="signature database",
            )

    def sort_signature_candidates(self, repo: str, candidates: dict[str, dict]) -> list[dict]:
        """Prefer files not yet inspected by this parser version, then oldest scans."""
        if not candidates:
            return []

        conn = self._get_db()
        cursor = conn.execute(
            """SELECT file_path, last_checked_at, match_count
               FROM game_signature_file_scans
               WHERE repo_full_name = ? AND parser_version = ?""",
            (repo, SIG_SCAN_PARSER_VERSION),
        )
        scan_state = {
            str(row[0] or "").lower(): {
                "last_checked_at": str(row[1] or ""),
                "match_count": int(row[2] or 0),
            }
            for row in cursor.fetchall()
        }

        def candidate_sort_key(item: dict) -> tuple[int, str, str]:
            path = str(item.get("path") or "")
            state = scan_state.get(path.lower())
            if not state:
                return (0, "", path.lower())
            if state.get("match_count", 0) <= 0:
                return (1, state.get("last_checked_at", ""), path.lower())
            return (2, state.get("last_checked_at", ""), path.lower())

        return sorted(candidates.values(), key=candidate_sort_key)

    def search_signature_file_candidates(
        self,
        repo: str,
        wait_for_scan_blocker: bool = True,
        request_delay_seconds: float | None = None,
    ) -> tuple[dict[str, dict], int]:
        """Use GitHub code search to find candidate files containing signature references."""
        candidates: dict[str, dict] = {}
        error_count = 0
        per_request_delay = None if request_delay_seconds is None else max(0.0, float(request_delay_seconds))

        for term in SIG_SCAN_SEARCH_TERMS:
            for page in range(1, SIG_SCAN_MAX_SEARCH_PAGES + 1):
                query_parts = [term, f"repo:{repo}", "in:file"]
                if SIG_SCAN_SEARCH_FILE_QUALIFIER:
                    query_parts.append(SIG_SCAN_SEARCH_FILE_QUALIFIER)
                params = {
                    "q": " ".join(query_parts),
                    "per_page": SIG_SCAN_PER_PAGE,
                    "page": page,
                }
                resp = self._make_api_request(
                    SEARCH_URL,
                    params=params,
                    timeout=30,
                    extra_headers={"Accept": "application/vnd.github.text-match+json"},
                    wait_for_scan_blocker=wait_for_scan_blocker,
                )
                if resp is None:
                    error_count += 1
                    if per_request_delay:
                        time.sleep(per_request_delay)
                    break
                if resp.status_code != 200:
                    error_count += 1
                    reason = self.get_github_error_message(resp)
                    _log_print(f"[SIG SCAN] Search failed for {repo} ({term}) page {page}: {resp.status_code} {reason}")
                    if per_request_delay:
                        time.sleep(per_request_delay)
                    break

                try:
                    data = resp.json()
                except Exception as exc:
                    error_count += 1
                    _log_print(f"[SIG SCAN] Could not parse search response for {repo}: {exc}")
                    if per_request_delay:
                        time.sleep(per_request_delay)
                    break

                items = data.get("items") if isinstance(data, dict) else []
                if not isinstance(items, list):
                    if per_request_delay:
                        time.sleep(per_request_delay)
                    break

                for item in items:
                    if not isinstance(item, dict):
                        continue
                    path = str(item.get("path") or "")
                    api_url = str(item.get("url") or "")
                    if not path or not api_url:
                        continue
                    candidates[f"{repo.lower()}:{path.lower()}"] = item

                if per_request_delay:
                    time.sleep(per_request_delay)
                if len(items) < SIG_SCAN_PER_PAGE:
                    break
                if per_request_delay is None and SIG_SCAN_DELAY_SECONDS > 0:
                    time.sleep(SIG_SCAN_DELAY_SECONDS)

        return candidates, error_count

    @staticmethod
    def extract_blob_ref_from_github_url(source_url: str) -> str:
        """Return the GitHub blob ref from a source URL, when one is present."""
        match = re.search(r"github\.com/[^/]+/[^/]+/blob/([^/#?]+)/", str(source_url or ""), re.IGNORECASE)
        return match.group(1) if match else ""

    def get_commit_activity_time(
        self,
        repo: str,
        sha: str,
        wait_for_scan_blocker: bool = True,
    ) -> Optional[datetime]:
        """Fetch the commit timestamp for a source SHA."""
        sha = str(sha or "").strip()
        if not sha:
            return None

        data = self._get_json_with_cache(
            f"{GITHUB_API_BASE}/repos/{repo}/commits/{sha}",
            timeout=30,
            wait_for_scan_blocker=wait_for_scan_blocker,
        )
        if not isinstance(data, dict):
            return None

        commit = data.get("commit") if isinstance(data.get("commit"), dict) else {}
        committer = commit.get("committer") if isinstance(commit.get("committer"), dict) else {}
        author = commit.get("author") if isinstance(commit.get("author"), dict) else {}
        return self.parse_github_timestamp(committer.get("date") or author.get("date"))

    def get_latest_file_activity_time(
        self,
        repo: str,
        file_path: str,
        ref: str = "",
        wait_for_scan_blocker: bool = True,
    ) -> Optional[datetime]:
        """Fetch the latest commit timestamp touching a source file."""
        file_path = str(file_path or "").strip()
        if not file_path:
            return None

        params = {"path": file_path, "per_page": 1}
        if ref:
            params["sha"] = ref

        data = self._get_json_with_cache(
            f"{GITHUB_API_BASE}/repos/{repo}/commits",
            params=params,
            timeout=30,
            wait_for_scan_blocker=wait_for_scan_blocker,
        )
        if not isinstance(data, list) or not data:
            return None

        item = data[0] if isinstance(data[0], dict) else {}
        commit = item.get("commit") if isinstance(item.get("commit"), dict) else {}
        committer = commit.get("committer") if isinstance(commit.get("committer"), dict) else {}
        author = commit.get("author") if isinstance(commit.get("author"), dict) else {}
        return self.parse_github_timestamp(committer.get("date") or author.get("date"))

    def get_signature_source_activity_time(
        self,
        repo: str,
        file_path: str,
        source_url: str,
        wait_for_scan_blocker: bool = True,
    ) -> Optional[datetime]:
        """Return the best known GitHub activity timestamp for a signature source file."""
        ref = self.extract_blob_ref_from_github_url(source_url)
        # A blob URL pins the repository revision, not the file's last change.
        # Ask for this path's history at that revision, including immutable SHAs.
        return self.get_latest_file_activity_time(
            repo,
            file_path,
            ref=ref,
            wait_for_scan_blocker=wait_for_scan_blocker,
        )

    def is_signature_source_cutoff_eligible(
        self,
        repo: str,
        file_path: str,
        source_url: str,
        wait_for_scan_blocker: bool = True,
    ) -> tuple[bool, str, str]:
        """Return whether a signature source file is new enough for IGNORE_BEFORE_DATE."""
        if IGNORE_BEFORE_DATETIME is None:
            return True, "", ""

        activity_time = self.get_signature_source_activity_time(
            repo,
            file_path,
            source_url,
            wait_for_scan_blocker=wait_for_scan_blocker,
        )
        if activity_time is None:
            return False, "", "source date unknown before cutoff"
        if activity_time < IGNORE_BEFORE_DATETIME:
            return False, activity_time.isoformat(), "source older than IGNORE_BEFORE_DATE"
        return True, activity_time.isoformat(), ""

    def fetch_github_file_text(self, content_api_url: str, wait_for_scan_blocker: bool = True) -> tuple[str, str]:
        """Fetch and decode a GitHub contents API file payload."""
        data = self._get_json_with_cache(
            content_api_url,
            timeout=30,
            wait_for_scan_blocker=wait_for_scan_blocker,
        )

        if not isinstance(data, dict):
            return "", ""
        if data.get("type") and data.get("type") != "file":
            return "", str(data.get("html_url") or "")

        html_url = str(data.get("html_url") or "")
        content = data.get("content")
        encoding = str(data.get("encoding") or "").lower()
        if isinstance(content, str) and encoding == "base64":
            try:
                raw_bytes = base64.b64decode("".join(content.splitlines()), validate=False)
                return raw_bytes.decode("utf-8", errors="replace"), html_url
            except Exception:
                return "", html_url
        if isinstance(content, str):
            return content, html_url
        return "", html_url

    def record_signature_matches(
        self,
        repo: str,
        file_path: str,
        source_url: str,
        matches: list[SignatureMatch],
        suppress_alerts: bool = False,
    ) -> dict[str, Any]:
        """Persist deduped signature values and their source references."""
        result: dict[str, Any] = {
            "new_signatures": 0,
            "signature_alerts_queued": 0,
            "references_added": 0,
            "references_updated": 0,
            "alerts_queued": 0,
            "alerts_suppressed": 0,
            "new_signature_alerts": [],
        }
        if not matches:
            return result

        now = datetime.now(timezone.utc).isoformat()
        source_user = repo.split("/", 1)[0] if "/" in repo else ""
        touched_sig_keys: set[str] = set()
        new_signature_alerts: list[SignatureNotification] = []

        with self._db_write_lock:
            conn = self._get_db()
            for item in matches:
                line_url = f"{source_url}#L{item.line_number}" if source_url and item.line_number else source_url
                existing_sig = conn.execute(
                    "SELECT 1 FROM game_signatures WHERE sig_key = ?",
                    (item.sig_key,),
                ).fetchone()
                alert_pending = 0
                alert_payload = None
                if existing_sig is None:
                    result["new_signatures"] += 1
                    if suppress_alerts:
                        result["alerts_suppressed"] += 1
                    else:
                        _sig_notif = SignatureNotification(
                            signature_text=item.signature_text,
                            sig_key=item.sig_key,
                            signature_name=item.signature_name,
                            signature_field=item.signature_field,
                            repo=repo,
                            file_path=file_path,
                            source_url=line_url,
                            line_number=item.line_number,
                            context=item.context,
                            timestamp=now,
                        )
                        new_signature_alerts.append(_sig_notif)
                        # Durable outbox: persist the alert so a failed delivery can be retried (review #2).
                        alert_pending = 1
                        alert_payload = json.dumps(asdict(_sig_notif))

                conn.execute(
                    """INSERT INTO game_signatures
                       (sig_key, signature_text, normalized_signature, first_seen_at, last_seen_at,
                        last_source_repo, last_source_path, last_source_url, mention_count,
                        alert_pending, alert_payload)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                       ON CONFLICT(sig_key) DO UPDATE SET
                       last_seen_at=excluded.last_seen_at,
                       last_source_repo=excluded.last_source_repo,
                       last_source_path=excluded.last_source_path,
                       last_source_url=excluded.last_source_url""",
                    (
                        item.sig_key,
                        item.signature_text,
                        item.normalized_signature,
                        now,
                        now,
                        repo,
                        file_path,
                        line_url,
                        alert_pending,
                        alert_payload,
                    ),
                )

                alias_key = item.signature_name.lower()
                ref_key = self._compute_hash_key(item.sig_key, repo.lower(), file_path.lower(), item.signature_field.lower(), alias_key)
                existing_ref = conn.execute(
                    "SELECT 1 FROM game_signature_refs WHERE ref_key = ?",
                    (ref_key,),
                ).fetchone()
                if existing_ref is None:
                    result["references_added"] += 1
                else:
                    result["references_updated"] += 1

                conn.execute(
                    """INSERT INTO game_signature_refs
                       (ref_key, sig_key, signature_name, signature_field, repo_full_name, source_user,
                        file_path, line_number, source_url, context, observed_at, last_seen_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(ref_key) DO UPDATE SET
                       signature_name=excluded.signature_name,
                       line_number=excluded.line_number,
                       source_url=excluded.source_url,
                       context=excluded.context,
                       last_seen_at=excluded.last_seen_at""",
                    (
                        ref_key,
                        item.sig_key,
                        item.signature_name,
                        item.signature_field,
                        repo,
                        source_user,
                        file_path,
                        item.line_number,
                        line_url,
                        item.context,
                        now,
                        now,
                    ),
                )
                touched_sig_keys.add(item.sig_key)

            for sig_key in touched_sig_keys:
                conn.execute(
                    """UPDATE game_signatures
                       SET mention_count = (
                           SELECT COUNT(*)
                           FROM game_signature_refs
                           WHERE sig_key = ?
                       )
                       WHERE sig_key = ?""",
                    (sig_key, sig_key),
                )
            conn.commit()
            self._checkpoint_wal_schema(
                conn,
                self._schema_for_table("game_signatures") or "main",
                label="signature database",
            )

        result["new_signature_alerts"] = new_signature_alerts
        result["alerts_queued"] = self.queue_signature_alerts(new_signature_alerts)
        return result

    def queue_signature_alerts(self, notifications: list[SignatureNotification]) -> int:
        """Schedule Discord alerts for newly inserted signatures from worker threads."""
        if not notifications or not self.bot or not SIG_ALERTS_ENABLED:
            return 0
        if not CHANNEL_SIG_FEED and not SIG_DISCORD_WEBHOOK_URL:
            return 0

        loop = getattr(self.bot, "loop", None)
        if loop is None or not loop.is_running():
            return 0

        queued = 0
        for notification in notifications:
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self.bot.send_signature_notification(notification),
                    loop,
                )
                future.add_done_callback(
                    lambda completed, alert=notification: self._handle_signature_alert_result(completed, alert)
                )
                queued += 1
            except Exception as exc:
                _log_print(f"[SIG ALERT] Could not queue signature alert for {notification.repo}: {exc}")
        return queued

    def _handle_signature_alert_result(self, future, notification: SignatureNotification) -> None:
        """Handle background signature-alert delivery from the Discord loop (review #2)."""
        try:
            sent_ok = future.result()
        except Exception as exc:
            _log_print(f"[SIG ALERT] Signature alert delivery crashed for {notification.repo}: {exc}")
            return

        if sent_ok:
            # Durable outbox: mark delivered so it isn't retried on the next refresh.
            self._clear_pending_signature_alert(notification.sig_key)
        else:
            _log_print(
                f"[SIG ALERT] Signature alert delivery failed for {notification.repo} "
                f"{notification.file_path}:{notification.line_number}; left pending for retry"
            )

    def _clear_pending_signature_alert(self, sig_key: str) -> None:
        """Mark a signature alert as delivered so it isn't retried (review #2)."""
        try:
            with self._db_write_lock:
                conn = self._get_db()
                conn.execute(
                    "UPDATE game_signatures SET alert_pending = 0, alert_payload = NULL WHERE sig_key = ?",
                    (sig_key,),
                )
                conn.commit()
        except Exception as exc:
            _log_print(f"[SIG ALERT] Could not clear pending alert for {sig_key}: {exc}")

    def requeue_pending_signature_alerts(self) -> int:
        """Re-queue signature alerts whose previous delivery failed (durable retry, review #2)."""
        if not self.bot or not SIG_ALERTS_ENABLED:
            return 0
        try:
            with self._db_write_lock:
                conn = self._get_db()
                rows = conn.execute(
                    "SELECT alert_payload FROM game_signatures "
                    "WHERE alert_pending = 1 AND alert_payload IS NOT NULL"
                ).fetchall()
        except Exception as exc:
            _log_print(f"[SIG ALERT] Could not load pending alerts: {exc}")
            return 0
        pending: list[SignatureNotification] = []
        for row in rows:
            try:
                notification = SignatureNotification(**json.loads(row[0]))
            except Exception as exc:
                _log_print(f"[SIG ALERT] Skipping unparseable pending alert: {exc}")
                continue
            if self.is_before_ignore_cutoff(notification.timestamp):
                continue
            allowed, _, _ = self.is_signature_source_cutoff_eligible(
                notification.repo, notification.file_path, notification.source_url,
            )
            if allowed:
                pending.append(notification)
        if not pending:
            return 0
        _log_print(f"[SIG ALERT] Re-queuing {len(pending)} previously-undelivered signature alert(s)")
        return self.queue_signature_alerts(pending)

    def refresh_game_signatures(
        self,
        max_repos: int | None = None,
        max_file_fetches_per_repo: int | None = None,
        max_file_fetches_per_refresh: int | None = None,
        full_repo_list: bool = False,
        wait_for_scan_blocker: bool = True,
        request_delay_seconds: float | None = None,
        max_cooldown_waits: int | None = None,
        max_cooldown_wait_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Refresh collected signature literals from monitored GitHub repositories."""
        # Durable retry: re-send any signature alerts whose prior delivery failed (review #2).
        self.requeue_pending_signature_alerts()
        repo_limit = SIG_SCAN_MAX_REPOS_PER_REFRESH if max_repos is None else max(0, int(max_repos))
        file_fetches_per_repo_limit = (
            SIG_SCAN_MAX_FILE_FETCHES_PER_REPO
            if max_file_fetches_per_repo is None
            else max(0, int(max_file_fetches_per_repo))
        )
        file_fetches_per_refresh_limit = (
            SIG_SCAN_MAX_FILE_FETCHES_PER_REFRESH
            if max_file_fetches_per_refresh is None
            else max(0, int(max_file_fetches_per_refresh))
        )
        per_request_delay = None if request_delay_seconds is None else max(0.0, float(request_delay_seconds))
        file_delay = SIG_SCAN_DELAY_SECONDS if per_request_delay is None else per_request_delay
        cooldown_wait_limit = (
            SIG_SCAN_MAX_COOLDOWN_WAITS
            if max_cooldown_waits is None
            else max(0, int(max_cooldown_waits))
        )
        cooldown_wait_seconds_limit = (
            SIG_SCAN_MAX_COOLDOWN_WAIT_SECONDS
            if max_cooldown_wait_seconds is None
            else max(0, int(max_cooldown_wait_seconds))
        )

        result: dict[str, Any] = {
            "repos_targeted": 0,
            "repos_checked": 0,
            "files_found": 0,
            "files_scanned": 0,
            "fragment_files_scanned": 0,
            "matches_found": 0,
            "fragment_matches_found": 0,
            "new_signatures": 0,
            "signature_alerts_queued": 0,
            "references_added": 0,
            "references_updated": 0,
            "search_errors": 0,
            "file_errors": 0,
            "file_fetches": 0,
            "file_fetches_skipped": 0,
            "source_cutoff_skipped": 0,
            "source_date_unknown_skipped": 0,
            "signature_alerts_suppressed": 0,
            "cooldown_waits": 0,
            "pause": "",
            "signature_wal_checkpoint": "",
            "signature_db_journal_mode": "",
            "cutoff": self.format_ignore_cutoff(),
            "repo_limit": repo_limit,
            "file_fetches_per_repo_limit": file_fetches_per_repo_limit,
            "file_fetches_per_refresh_limit": file_fetches_per_refresh_limit,
            "full_repo_list": full_repo_list,
            "selection_mode": (
                "all repos from repo list"
                if IGNORE_BEFORE_DATETIME is None
                else ("all cutoff-eligible repos" if full_repo_list else "cutoff-eligible repos")
            ),
            "quiet_window_ignored": not wait_for_scan_blocker,
            "request_delay_seconds": file_delay,
            "cooldown_wait_limit": cooldown_wait_limit,
            "cooldown_wait_seconds_limit": cooldown_wait_seconds_limit,
            "repos_targeted_names": [],
            "repos_checked_names": [],
        }

        source_repos = self.get_signature_refresh_repos()
        repos = self.sort_signature_repos(source_repos)
        result["repos_available"] = len(repos)
        if repo_limit > 0:
            repos = repos[:repo_limit]
        result["repos_targeted"] = len(repos)
        result["repos_targeted_names"] = repos[:8]
        repo_index = 0
        cooldown_waits = 0
        while repo_index < len(repos):
            repo = repos[repo_index]
            try:
                repo_match_start = int(result["matches_found"])
                suppress_repo_alerts = (
                    SIG_ALERT_SUPPRESS_FIRST_SCAN_REPOS
                    and IGNORE_BEFORE_DATETIME is not None
                    and not self.has_signature_repo_scan(repo)
                )
                if suppress_repo_alerts and LOG_IGNORED_OLD_ACTIVITY:
                    _log_print(
                        f"[SIG ALERT] Suppressing first-scan signature alerts for {repo}; "
                        "matches will be stored as baseline"
                    )
                candidates, search_errors = self.search_signature_file_candidates(
                    repo,
                    wait_for_scan_blocker=wait_for_scan_blocker,
                    request_delay_seconds=per_request_delay,
                )
                result["search_errors"] += search_errors
                result["repos_checked"] += 1
                if len(result["repos_checked_names"]) < 8:
                    result["repos_checked_names"].append(repo)
                result["files_found"] += len(candidates)

                repo_file_fetches = 0
                ordered_candidates = self.sort_signature_candidates(repo, candidates)
                for item_index, item in enumerate(ordered_candidates):
                    file_path = str(item.get("path") or "")
                    api_url = str(item.get("url") or "")
                    if not file_path or not api_url:
                        continue

                    source_url = str(item.get("html_url") or "")
                    source_allowed, source_activity, source_skip_reason = self.is_signature_source_cutoff_eligible(
                        repo,
                        file_path,
                        source_url,
                        wait_for_scan_blocker=wait_for_scan_blocker,
                    )
                    if not source_allowed:
                        result["source_cutoff_skipped"] += 1
                        if not source_activity:
                            result["source_date_unknown_skipped"] += 1
                        self.record_signature_file_scan(repo, file_path, 0, source_skip_reason)
                        if LOG_IGNORED_OLD_ACTIVITY:
                            detail = f" ({source_activity})" if source_activity else ""
                            _log_print(
                                f"[SIG SCAN] Skipped {repo}/{file_path}: "
                                f"{source_skip_reason}{detail}; cutoff {self.format_ignore_cutoff()}"
                            )
                        continue

                    fragment_matches: list[SignatureMatch] = []
                    if SIG_SCAN_FRAGMENT_FIRST:
                        fragment_matches = self.extract_signature_matches_from_search_item(item, file_path)
                        if fragment_matches:
                            result["fragment_files_scanned"] += 1
                            result["matches_found"] += len(fragment_matches)
                            result["fragment_matches_found"] += len(fragment_matches)
                            write_result = self.record_signature_matches(
                                repo,
                                file_path,
                                source_url,
                                fragment_matches,
                                suppress_alerts=suppress_repo_alerts,
                            )
                            result["new_signatures"] += write_result["new_signatures"]
                            result["signature_alerts_queued"] += write_result.get("alerts_queued", 0)
                            result["signature_alerts_suppressed"] += write_result.get("alerts_suppressed", 0)
                            result["references_added"] += write_result["references_added"]
                            result["references_updated"] += write_result["references_updated"]
                            self.record_signature_file_scan(repo, file_path, len(fragment_matches), "fragment")

                    if file_fetches_per_repo_limit and repo_file_fetches >= file_fetches_per_repo_limit:
                        result["file_fetches_skipped"] += len(ordered_candidates) - item_index
                        break
                    if file_fetches_per_refresh_limit and result["file_fetches"] >= file_fetches_per_refresh_limit:
                        result["file_fetches_skipped"] += 1
                        continue

                    result["file_fetches"] += 1
                    repo_file_fetches += 1
                    text, html_url = self.fetch_github_file_text(
                        api_url,
                        wait_for_scan_blocker=wait_for_scan_blocker,
                    )
                    if file_delay > 0:
                        time.sleep(file_delay)
                    if not text:
                        result["file_errors"] += 1
                        self.record_signature_file_scan(repo, file_path, 0, "empty or unavailable")
                        continue

                    matches = self.extract_signature_matches_from_text(text, file_path)
                    result["files_scanned"] += 1
                    result["matches_found"] += len(matches)
                    if matches:
                        source_url = html_url or str(item.get("html_url") or "")
                        write_result = self.record_signature_matches(
                            repo,
                            file_path,
                            source_url,
                            matches,
                            suppress_alerts=suppress_repo_alerts,
                        )
                        result["new_signatures"] += write_result["new_signatures"]
                        result["signature_alerts_queued"] += write_result.get("alerts_queued", 0)
                        result["signature_alerts_suppressed"] += write_result.get("alerts_suppressed", 0)
                        result["references_added"] += write_result["references_added"]
                        result["references_updated"] += write_result["references_updated"]

                    self.record_signature_file_scan(repo, file_path, len(matches))

                self.record_signature_repo_scan(repo, len(candidates), int(result["matches_found"]) - repo_match_start)
                repo_index += 1
            except GitHubRateLimitPause as exc:
                can_wait = (
                    cooldown_waits < cooldown_wait_limit
                    and exc.wait_seconds <= cooldown_wait_seconds_limit
                )
                if can_wait:
                    cooldown_waits += 1
                    result["cooldown_waits"] = cooldown_waits
                    wait_seconds = max(1, exc.wait_seconds + 1)
                    _log_print(f"[SIG SCAN] GitHub cooldown during signature refresh; waiting {wait_seconds}s before retrying {repo}")
                    time.sleep(wait_seconds)
                    continue

                result["pause"] = f"{exc.reason} ({exc.wait_seconds}s)"
                break
            except Exception as exc:
                result["search_errors"] += 1
                _log_print(f"[SIG SCAN] Error refreshing {repo}: {exc}")
                repo_index += 1

        signature_schema = self._schema_for_table("game_signatures") or "main"
        result["signature_db_journal_mode"] = self._get_schema_journal_mode(self._get_db(), signature_schema)
        checkpoint_result = self.checkpoint_signature_db(force=True)
        if checkpoint_result is not None:
            result["signature_wal_checkpoint"] = (
                f"busy={checkpoint_result[0]}, log={checkpoint_result[1]}, "
                f"checkpointed={checkpoint_result[2]}"
            )

        return result

    def get_signature_total_count(self) -> int:
        """Return the number of unique collected signature values."""
        conn = self._get_db()
        cursor = conn.execute("SELECT COUNT(*) FROM game_signatures")
        return int(cursor.fetchone()[0] or 0)

    def get_signature_rows(self, limit: int | None = None, offset: int = 0) -> list[dict]:
        """Return collected signatures with AKA labels and source summaries."""
        conn = self._get_db()
        limit_sql = ""
        params: list[Any] = []
        if limit is not None:
            limit_sql = "LIMIT ? OFFSET ?"
            params.extend([max(1, int(limit)), max(0, int(offset))])

        cursor = conn.execute(
            f"""SELECT
                    gs.sig_key,
                    gs.signature_text,
                    gs.normalized_signature,
                    gs.first_seen_at,
                    gs.last_seen_at,
                    gs.last_source_url,
                    gs.mention_count,
                    COALESCE((
                        SELECT GROUP_CONCAT(signature_name)
                        FROM (
                            SELECT DISTINCT signature_name
                            FROM game_signature_refs gr
                            WHERE gr.sig_key = gs.sig_key
                              AND COALESCE(signature_name, '') != ''
                            ORDER BY signature_name
                            LIMIT 12
                        )
                    ), '') AS aliases,
                    COALESCE((
                        SELECT GROUP_CONCAT(repo_full_name)
                        FROM (
                            SELECT DISTINCT repo_full_name
                            FROM game_signature_refs gr
                            WHERE gr.sig_key = gs.sig_key
                            ORDER BY repo_full_name
                            LIMIT 8
                        )
                    ), '') AS repos,
                    COALESCE((
                        SELECT GROUP_CONCAT(source_user)
                        FROM (
                            SELECT DISTINCT source_user
                            FROM game_signature_refs gr
                            WHERE gr.sig_key = gs.sig_key
                              AND COALESCE(source_user, '') != ''
                            ORDER BY source_user
                            LIMIT 8
                        )
                    ), '') AS users,
                    COALESCE((
                        SELECT COUNT(*)
                        FROM game_signature_refs gr
                        WHERE gr.sig_key = gs.sig_key
                    ), 0) AS reference_count
                FROM game_signatures gs
                ORDER BY gs.last_seen_at DESC, gs.mention_count DESC, gs.signature_text
                {limit_sql}""",
            params,
        )
        return self._rows_as_dicts(cursor)

    def get_signature_ref_rows(self, sig_key: str, limit: int = 6) -> list[dict]:
        """Return source references for one signature value."""
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT signature_name, repo_full_name, source_user, file_path, line_number, source_url, last_seen_at
               FROM game_signature_refs
               WHERE sig_key = ?
               ORDER BY last_seen_at DESC, repo_full_name, file_path
               LIMIT ?""",
            (sig_key, max(1, int(limit))),
        )
        return self._rows_as_dicts(cursor)

    @staticmethod
    def _extract_full_sha_from_commit_url(url: str) -> str:
        """Extract a full 40-character commit SHA from a GitHub commit URL."""
        match = re.search(r"/commit/([0-9a-fA-F]{40})", str(url or ""))
        return match.group(1) if match else ""

    def backfill_commit_export_metadata(self, since: datetime, limit: int, force: bool = False) -> dict[str, Any]:
        """Repull commit details for stored notifications that are missing rich export metadata."""
        result = {"attempted": 0, "updated": 0, "failed": 0, "skipped": 0, "pause": ""}
        if not self._table_exists("sent_notifications"):
            return result

        where_parts = ["sn.sent_at >= ?"]
        params: list[Any] = [since.isoformat()]
        if not force:
            where_parts.append(
                """(cs.commit_sha IS NULL
                    OR COALESCE(cs.raw_json, '') = ''
                    OR COALESCE(cs.changed_file_paths, '') = ''
                    OR COALESCE(cs.commit_sha_full, '') = ''
                    OR COALESCE(cs.patch_url, '') = ''
                    OR COALESCE(cs.diff_url, '') = '')"""
            )
        params.append(max(1, int(limit)))

        conn = self._get_db()
        cursor = conn.execute(
            f"""SELECT sn.repo_full_name, sn.commit_sha, sn.sent_at,
                       COALESCE(cs.author, '') as author,
                       COALESCE(cs.commit_message, '') as commit_message,
                       COALESCE(cs.commit_url, '') as commit_url,
                       COALESCE(cs.commit_date, '') as commit_date,
                       COALESCE(cs.commit_sha_full, '') as commit_sha_full
                FROM sent_notifications sn
                LEFT JOIN commit_stats cs
                  ON sn.repo_full_name = cs.repo_full_name
                 AND sn.commit_sha = cs.commit_sha
                WHERE {" AND ".join(where_parts)}
                ORDER BY sn.sent_at DESC
                LIMIT ?""",
            params,
        )

        for item in self._rows_as_dicts(cursor):
            repo = item.get("repo_full_name") or ""
            sha = item.get("commit_sha") or ""
            if not repo or not sha:
                result["skipped"] += 1
                continue

            sha_ref = (
                item.get("commit_sha_full")
                or self._extract_full_sha_from_commit_url(item.get("commit_url", ""))
                or sha
            )

            try:
                result["attempted"] += 1
                _files, stats, commit_type = self.get_commit_details(repo, sha_ref)
                if not stats:
                    result["failed"] += 1
                    continue

                raw_data = {}
                if stats.get("raw_json"):
                    try:
                        raw_data = json.loads(stats["raw_json"])
                    except (TypeError, json.JSONDecodeError):
                        raw_data = {}

                commit_payload = raw_data.get("commit") or {}
                message = commit_payload.get("message") or item.get("commit_message") or stats.get("commit_title") or ""
                author = ((commit_payload.get("author") or {}).get("name") or item.get("author") or "")[:50]
                commit_date = (commit_payload.get("author") or {}).get("date") or item.get("commit_date") or item.get("sent_at") or ""
                commit_url = raw_data.get("html_url") or item.get("commit_url") or f"https://github.com/{repo}/commit/{sha_ref}"
                stats["commit_sha_full"] = raw_data.get("sha") or stats.get("commit_sha_full") or sha_ref
                stats.setdefault("commit_title", str(message).splitlines()[0] if message else "")
                stats.setdefault("commit_message_body", "\n".join(str(message).splitlines()[1:]).strip())

                self.record_notification(
                    repo,
                    sha,
                    author,
                    stats,
                    str(message).splitlines()[0][:100] if message else "",
                    commit_url,
                    commit_date=commit_date,
                )
                result["updated"] += 1
                if LBEXPORT_BACKFILL_DELAY_SECONDS > 0:
                    time.sleep(LBEXPORT_BACKFILL_DELAY_SECONDS)
            except GitHubRateLimitPause as exc:
                result["pause"] = f"{exc.reason} ({exc.wait_seconds}s)"
                break
            except Exception as exc:
                result["failed"] += 1
                _log_print(f"[LBBACKFILL COMMIT ERROR] {repo} {sha}: {exc}")

        return result

    def backfill_pr_export_metadata(self, since: datetime, limit: int, force: bool = False) -> dict[str, Any]:
        """Repull PR details and file lists for stored PR rows missing rich export metadata."""
        result = {"attempted": 0, "updated": 0, "failed": 0, "skipped": 0, "pause": ""}
        if not self._table_exists("pr_state"):
            return result

        where_parts = ["COALESCE(updated_at, last_checked_at, created_at) >= ?"]
        params: list[Any] = [since.isoformat()]
        if not force:
            where_parts.append(
                """(COALESCE(raw_json, '') = ''
                    OR COALESCE(files_raw_json, '') = ''
                    OR COALESCE(base_branch, '') = ''
                    OR COALESCE(head_branch, '') = ''
                    OR COALESCE(changed_files, 0) = 0)"""
            )
        params.append(max(1, int(limit)))

        conn = self._get_db()
        cursor = conn.execute(
            f"""SELECT repo_full_name, pr_number, pr_title, pr_author, pr_state, pr_merged,
                       pr_url, pr_body, comments_count, created_at, updated_at, closed_at,
                       merged_at, pr_draft, base_branch, head_branch, labels, changed_files,
                       additions, deletions, merge_commit_sha
                FROM pr_state
                WHERE {" AND ".join(where_parts)}
                  AND COALESCE(pr_state, '') != 'deleted'
                ORDER BY COALESCE(updated_at, last_checked_at, created_at) DESC
                LIMIT ?""",
            params,
        )

        for item in self._rows_as_dicts(cursor):
            repo = item.get("repo_full_name") or ""
            pr_number = item.get("pr_number")
            if not repo or not pr_number:
                result["skipped"] += 1
                continue

            try:
                result["attempted"] += 1
                pr = PRInfo(
                    number=int(pr_number),
                    title=item.get("pr_title") or "No title",
                    author=item.get("pr_author") or "Unknown",
                    state=item.get("pr_state") or "",
                    merged=bool(item.get("pr_merged")),
                    url=item.get("pr_url") or f"https://github.com/{repo}/pull/{pr_number}",
                    body=item.get("pr_body") or "",
                    comments_count=int(item.get("comments_count") or 0),
                    created_at=item.get("created_at") or "",
                    updated_at=item.get("updated_at") or "",
                    draft=bool(item.get("pr_draft")),
                    closed_at=item.get("closed_at") or "",
                    merged_at=item.get("merged_at") or "",
                    base_branch=item.get("base_branch") or "",
                    head_branch=item.get("head_branch") or "",
                    labels=item.get("labels") or "",
                    changed_files=int(item.get("changed_files") or 0),
                    additions=int(item.get("additions") or 0),
                    deletions=int(item.get("deletions") or 0),
                    merge_commit_sha=item.get("merge_commit_sha") or "",
                )
                self.enrich_pr_for_export_metadata(repo, pr)
                if not pr.raw_json and not pr.files_raw_json:
                    result["failed"] += 1
                    continue
                self.update_pr_state_in_db(repo, pr)
                result["updated"] += 1
                if LBEXPORT_BACKFILL_DELAY_SECONDS > 0:
                    time.sleep(LBEXPORT_BACKFILL_DELAY_SECONDS)
            except GitHubRateLimitPause as exc:
                result["pause"] = f"{exc.reason} ({exc.wait_seconds}s)"
                break
            except Exception as exc:
                result["failed"] += 1
                _log_print(f"[LBBACKFILL PR ERROR] {repo} PR#{pr_number}: {exc}")

        return result

    def backfill_review_export_metadata(
        self,
        since: datetime,
        backfill_type: str = "all",
        limit: int = LBEXPORT_BACKFILL_MAX_ITEMS,
        force: bool = False,
    ) -> dict[str, Any]:
        """Repull stored GitHub details so older export rows can gain rich metadata."""
        backfill_type = str(backfill_type or "all").lower()
        summary: dict[str, Any] = {
            "type": backfill_type,
            "limit": limit,
            "force": force,
            "commits": {"attempted": 0, "updated": 0, "failed": 0, "skipped": 0, "pause": ""},
            "prs": {"attempted": 0, "updated": 0, "failed": 0, "skipped": 0, "pause": ""},
        }

        if backfill_type in ("all", "repo"):
            summary["commits"] = self.backfill_commit_export_metadata(since, limit, force)
        if backfill_type in ("all", "pr"):
            summary["prs"] = self.backfill_pr_export_metadata(since, limit, force)
        return summary

    def build_lbexport_summary_markdown(
        self,
        rows_by_type: dict[str, list[dict]],
        derived_rows: dict[str, list[dict]],
        window_label: str,
        generated_at: str,
        generated_at_unix: int,
    ) -> str:
        """Build a compact human-readable summary for all-category exports."""
        lines = [
            "# Github Scraper Review Export",
            "",
            f"- Generated: {generated_at} UTC",
            f"- Generated Unix: {generated_at_unix}",
            f"- Next since command: `!lbexportsince {generated_at_unix} all`",
            f"- Window: {window_label}",
            f"- Export schema: {LBEXPORT_SCHEMA_VERSION}",
            "",
            "## Row Counts",
            "",
        ]
        for export_type in LBEXPORT_ALL_TYPES:
            lines.append(f"- {export_type}: {len(rows_by_type.get(export_type, []))}")
        for name, rows in derived_rows.items():
            lines.append(f"- {name}: {len(rows)}")

        repo_counts: dict[str, int] = defaultdict(int)
        for source_rows in rows_by_type.values():
            for row in source_rows:
                repo = row.get("repo")
                if repo:
                    repo_counts[str(repo)] += 1
        if repo_counts:
            lines.extend(["", "## Top Changed Repositories", ""])
            for repo, count in sorted(repo_counts.items(), key=lambda item: item[1], reverse=True)[:10]:
                lines.append(f"- {repo}: {count}")

        high_rows = derived_rows.get("high_priority", [])
        if high_rows:
            lines.extend(["", "## High Priority Rows", ""])
            for row in high_rows[:10]:
                title = self._clean_export_text(row.get("title"), max_length=120)
                lines.append(f"- [{row.get('repo')}] {title} ({row.get('priority_hint')}) - {row.get('url')}")

        api_rows = derived_rows.get("api_watch_hits", [])
        if api_rows:
            lines.extend(["", "## API Keyword Hits", ""])
            for row in api_rows[:15]:
                title = self._clean_export_text(row.get("title"), max_length=120)
                lines.append(f"- [{row.get('repo')}] {row.get('matched_keywords')}: {title}")

        large_commits = [
            row for row in rows_by_type.get("repo", [])
            if int(row.get("changed_files") or 0) >= 10 or int(row.get("additions") or 0) + int(row.get("deletions") or 0) >= 500
        ]
        if large_commits:
            lines.extend(["", "## Large Commits", ""])
            for row in large_commits[:10]:
                lines.append(
                    f"- [{row.get('repo')}] {row.get('commit_sha_short')}: "
                    f"{row.get('changed_files')} files, +{row.get('additions')} -{row.get('deletions')}"
                )

        lines.extend(["", "## Suggested Next Review Targets", ""])
        if high_rows:
            for row in high_rows[:5]:
                lines.append(f"- {row.get('repo')}: {row.get('title')} - {row.get('url')}")
        elif api_rows:
            for row in api_rows[:5]:
                lines.append(f"- {row.get('repo')}: {row.get('title')} - {row.get('url')}")
        else:
            lines.append("- No high-priority or API keyword hits in this export window.")

        return "\n".join(lines) + "\n"

    def _detect_commit_type(self, message: str, stats: dict) -> CommitType:
        """Detect commit type based on message content."""
        msg_lower = message.lower()
        
        if any(kw in msg_lower for kw in ["revert", "rollback", "undo", "reset", "restore"]):
            return CommitType.ROLLBACK
        if any(kw in msg_lower for kw in ["delete", "remove", "drop", "clean", "prune", "purge"]):
            return CommitType.DELETE
        if stats.get("deletions", 0) > stats.get("additions", 0) * 2 and stats.get("deletions", 0) > 50:
            return CommitType.DELETE
        if stats.get("changes", 0) > 100 or stats.get("total_files", 0) > 10:
            return CommitType.UPDATE
        
        return CommitType.NORMAL
    
    def get_commit_details(self, repo: str, sha: str, wait_for_scan_blocker: bool = True) -> tuple[list[str], dict, CommitType]:
        """Get files, stats, and commit type from a commit."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/commits/{sha}"
        resp = self._make_api_request(url, timeout=30, wait_for_scan_blocker=wait_for_scan_blocker)
        
        if resp is None or resp.status_code != 200:
            return [], {}, CommitType.NORMAL
        
        try:
            data = resp.json()
            files = data.get("files", [])
            filenames = [f.get("filename", "") for f in files if f.get("filename")]
            message = str((data.get("commit") or {}).get("message") or "")
            message_lines = message.splitlines()
            commit_title = message_lines[0] if message_lines else ""
            commit_message_body = "\n".join(message_lines[1:]).strip()
            html_url = str(data.get("html_url") or f"https://github.com/{repo}/commit/{sha}")
            parents = data.get("parents") or []
            file_records = []
            for file_item in files:
                filename = file_item.get("filename")
                if not filename:
                    continue
                file_records.append(
                    {
                        "file_path": filename,
                        "status": file_item.get("status", ""),
                        "additions": file_item.get("additions", 0),
                        "deletions": file_item.get("deletions", 0),
                        "changes": file_item.get("changes", 0),
                        "patch_url": f"{html_url}.patch",
                        "raw_url": file_item.get("raw_url", ""),
                    }
                )
             
            stats = {
                "additions": sum(f.get("additions", 0) for f in files),
                "deletions": sum(f.get("deletions", 0) for f in files),
                "changes": sum(f.get("changes", 0) for f in files),
                "total_files": len(files),
                "changed_file_paths": ";".join(filenames),
                "files": file_records,
                "commit_sha_full": data.get("sha", sha),
                "commit_title": commit_title,
                "commit_message_body": commit_message_body,
                "patch_url": f"{html_url}.patch",
                "diff_url": f"{html_url}.diff",
                "parent_count": len(parents),
                "is_merge_commit": 1 if len(parents) > 1 else 0,
                "raw_json": json.dumps(data, ensure_ascii=False),
            }
             
            commit_type = self._detect_commit_type(message, stats)
            return filenames, stats, commit_type
        except Exception:
            return [], {}, CommitType.NORMAL

    def get_owner_repo_metadata(
        self, owner: str, target_repos: list[str], wait_for_scan_blocker: bool = True,
    ) -> dict[str, dict]:
        """Fetch repo metadata for one GitHub owner/account and return target repos by lowercase full_name."""
        if not target_repos:
            return {}

        target_keys = {repo.lower() for repo in target_repos}
        cached = self._owner_metadata_cache.get(owner.casefold())
        if cached and time.monotonic() - cached[0] < OWNER_SCAN_CACHE_SECONDS and target_keys.issubset(cached[1]):
            return {key: value for key, value in cached[2].items() if key in target_keys}
        metadata: dict[str, dict] = {}

        endpoint_candidates = [
            (f"{GITHUB_API_BASE}/users/{owner}/repos", {"type": "owner"}),
            (f"{GITHUB_API_BASE}/orgs/{owner}/repos", {"type": "all"}),
        ]

        for url, extra_params in endpoint_candidates:
            saw_successful_page = False

            for page in range(1, OWNER_SCAN_MAX_PAGES + 1):
                params = {
                    "per_page": OWNER_SCAN_PAGE_SIZE,
                    "page": page,
                    "sort": "pushed",
                    "direction": "desc",
                    **extra_params,
                }

                data = self._get_json_with_cache(
                    url, params=params, timeout=30, wait_for_scan_blocker=wait_for_scan_blocker,
                )
                if data is None:
                    break
                if not isinstance(data, list):
                    break

                saw_successful_page = True
                for item in data:
                    full_name = str(item.get("full_name") or "")
                    full_key = full_name.lower()
                    if full_key not in target_keys:
                        continue

                    metadata[full_key] = {
                        "full_name": full_name,
                        "pushed_at": item.get("pushed_at"),
                        "updated_at": item.get("updated_at"),
                        "default_branch": item.get("default_branch"),
                        "archived": bool(item.get("archived", False)),
                        "disabled": bool(item.get("disabled", False)),
                    }

                if target_keys.issubset(metadata.keys()) or len(data) < OWNER_SCAN_PAGE_SIZE:
                    break

                if OWNER_SCAN_PAGE_DELAY_SECONDS > 0:
                    time.sleep(OWNER_SCAN_PAGE_DELAY_SECONDS)

            if saw_successful_page:
                if OWNER_SCAN_CACHE_SECONDS > 0:
                    if len(self._owner_metadata_cache) >= 1024:
                        self._owner_metadata_cache.pop(next(iter(self._owner_metadata_cache)))
                    self._owner_metadata_cache[owner.casefold()] = (time.monotonic(), target_keys, metadata)
                missing_count = len(target_keys - set(metadata.keys()))
                if missing_count:
                    _log_print(f"[OWNER SCAN] {owner}: metadata found for {len(metadata)}/{len(target_keys)} target repos; {missing_count} will fall back to per-repo checks")
                return metadata

        return metadata

    @staticmethod
    def contains_discovery_term(text: str, terms: list[str]) -> bool:
        """Match complete words/phrases, ignoring case and runs of whitespace."""
        for term in terms:
            pattern = r"(?<!\w)" + r"\s+".join(re.escape(word) for word in term.split()) + r"(?!\w)"
            if re.search(pattern, text, flags=re.IGNORECASE):
                return True
        return False

    def has_discovery_context(self, repo: str, metadata: dict) -> bool:
        """Check metadata and README for profile context independent of signatures."""
        metadata_text = " ".join((
            str(metadata.get("full_name") or "").replace("_", " ").replace("-", " "),
            str(metadata.get("description") or ""),
            " ".join(str(topic) for topic in metadata.get("topics") or []),
        ))
        if self.contains_discovery_term(metadata_text, DISCOVERY_CONTEXT_TERMS):
            return True
        readme = self._get_json_with_cache(
            f"{GITHUB_API_BASE}/repos/{repo}/readme", wait_for_scan_blocker=False,
        )
        if not isinstance(readme, dict) or readme.get("encoding") != "base64":
            return False
        encoded = str(readme.get("content") or "")
        if len(encoded) > 1_500_000:
            return False
        try:
            text = base64.b64decode(encoded).decode("utf-8", errors="replace")
        except (ValueError, TypeError):
            return False
        return self.contains_discovery_term(text, DISCOVERY_CONTEXT_TERMS)

    def run_discovery_cycle(self) -> dict[str, int]:
        """Discover recent repositories using independent code and keyword searches."""
        counts = {"added": 0, "old_or_unknown": 0, "unrelated": 0, "errors": 0, "deferred": 0}
        if not DISCOVERY_ENABLED:
            return counts
        if self._should_skip_cycle_for_credentials("DISCOVERY"):
            counts["deferred"] = 1
            return counts
        if self._should_skip_cycle_for_scan_blocker("DISCOVERY"):
            counts["deferred"] = 1
            return counts
        pause_remaining, pause_reason = self._get_api_pause_state()
        if pause_remaining > 0:
            counts["deferred"] = 1
            _log_print(f"[DISCOVERY] Deferred for {pause_remaining}s: {pause_reason}")
            return counts
        # Repository search supports pushed:; code search does not. Every new
        # candidate is also checked against live metadata and its latest commit.
        queries: list[tuple[str, str, bool]] = []
        pushed_filter = (
            f" pushed:>={IGNORE_BEFORE_DATETIME.strftime('%Y-%m-%d')}"
            if IGNORE_BEFORE_DATETIME is not None else ""
        )
        for keyword in DISCOVERY_KEYWORDS:
            for context in DISCOVERY_CONTEXT_TERMS:
                queries.append((
                    "repositories",
                    f'"{keyword}" "{context}" in:name,description,readme fork:true{pushed_filter}',
                    True,
                ))
            # The keyword may occur in a source file while a context term appears
            # only in the README.
            queries.append(("code", f'"{keyword}" in:file', True))
        if DISCOVERY_QUERY.strip():
            queries.append(("code", DISCOVERY_QUERY.strip(), False))
        if not queries:
            return counts

        known = {repo.casefold() for repo in self.load_repos()}
        checked_activity: dict[str, tuple[dict, Optional[CommitInfo]]] = {}
        checked_context: dict[str, bool] = {}
        start = self._discovery_query_cursor % len(queries)
        deadline = time.monotonic() + DISCOVERY_MAX_SECONDS
        _log_print(
            f"[DISCOVERY] Starting {len(queries)} queries; cutoff {self.format_ignore_cutoff()}; "
            f"keywords: {', '.join(DISCOVERY_KEYWORDS) or 'disabled'}"
        )
        try:
            for offset in range(len(queries)):
                if time.monotonic() >= deadline:
                    _log_print("[DISCOVERY] Time budget reached; continuing on a later discovery cycle")
                    return counts
                index = (start + offset) % len(queries)
                self._discovery_query_cursor = (index + 1) % len(queries)
                kind, query, needs_context = queries[index]
                query_key = f"{kind}:{query}"
                resume_offset = self._discovery_item_offsets.get(query_key, 0)
                query_candidates: set[str] = set()
                stop_query = False
                for page in range(1, DISCOVERY_MAX_PAGES + 1):
                    if time.monotonic() >= deadline:
                        _log_print("[DISCOVERY] Time budget reached; continuing on a later discovery cycle")
                        return counts
                    params = {"q": query, "per_page": 100, "page": page}
                    if kind == "repositories":
                        params.update({"sort": "updated", "order": "desc"})
                    resp = self._make_api_request(
                        f"{GITHUB_API_BASE}/search/{kind}", params=params,
                        timeout=30, wait_for_scan_blocker=False,
                    )
                    if resp is None or resp.status_code != 200:
                        counts["errors"] += 1
                        status = resp.status_code if resp is not None else "no response"
                        _log_print(f"[DISCOVERY WARN] {kind} search failed ({status}): {query}")
                        break
                    payload = resp.json()
                    if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
                        counts["errors"] += 1
                        break
                    items = payload["items"]
                    if payload.get("incomplete_results"):
                        _log_print(f"[DISCOVERY WARN] GitHub returned incomplete results: {query}")
                    for item_index, item in enumerate(items):
                        item_offset = (page - 1) * 100 + item_index
                        if item_offset < resume_offset:
                            continue
                        self._discovery_item_offsets[query_key] = item_offset
                        if time.monotonic() >= deadline:
                            _log_print("[DISCOVERY] Time budget reached; continuing on a later discovery cycle")
                            return counts
                        if not isinstance(item, dict):
                            continue
                        candidate = item.get("repository") if kind == "code" else item
                        if not isinstance(candidate, dict):
                            continue
                        repo = self.normalize_repo_name(candidate.get("full_name") or "")
                        key = repo.casefold()
                        if not repo or key in known or key in query_candidates:
                            continue
                        if len(query_candidates) >= DISCOVERY_MAX_CANDIDATES_PER_QUERY:
                            stop_query = True
                            break
                        query_candidates.add(key)
                        try:
                            unavailable, _, _ = self.is_repo_unavailable_active(repo)
                            if unavailable:
                                continue
                            if key not in checked_activity:
                                metadata = self.get_repository_metadata(repo, wait_for_scan_blocker=False)
                                latest = None
                                if isinstance(metadata, dict) and not self.is_before_ignore_cutoff(metadata.get("pushed_at")):
                                    latest = self.get_latest_commit(repo, wait_for_scan_blocker=False)
                                checked_activity[key] = (metadata if isinstance(metadata, dict) else {}, latest)
                                if latest is None or self.is_before_ignore_cutoff(latest.date):
                                    counts["old_or_unknown"] += 1
                            metadata, latest = checked_activity[key]
                            if latest is None or self.is_before_ignore_cutoff(latest.date):
                                continue
                            if needs_context:
                                if key not in checked_context:
                                    checked_context[key] = self.has_discovery_context(repo, metadata)
                                    if not checked_context[key]:
                                        counts["unrelated"] += 1
                                if not checked_context[key]:
                                    continue
                            result = self.append_repos_to_list([repo])
                            known.add(key)
                            if result["added"]:
                                self.update_repo_state(repo, latest, is_new=True, repo_metadata=metadata)
                                counts["added"] += 1
                                _log_print(f"[DISCOVERY] Added {repo}; latest commit {latest.date}; query: {query}")
                                if counts["added"] >= DISCOVERY_MAX_NEW_REPOS:
                                    self._discovery_item_offsets[query_key] = item_offset + 1
                                    _log_print("[DISCOVERY] New-repository limit reached; remaining queries rotate next cycle")
                                    return counts
                        except GitHubRepoUnavailable as exc:
                            self.mark_repo_unavailable(repo, exc.status_code, exc.reason, exc.endpoint)
                            counts["errors"] += 1
                    if stop_query or len(items) < 100:
                        break
                    if page == DISCOVERY_MAX_PAGES:
                        _log_print(f"[DISCOVERY] Page limit reached; search coverage is partial: {query}")
                if stop_query:
                    _log_print(f"[DISCOVERY] Candidate limit reached; search coverage is partial: {query}")
                else:
                    self._discovery_item_offsets[query_key] = 0
            self._discovery_query_cursor = (start + 1) % len(queries)
        except GitHubRateLimitPause as exc:
            counts["deferred"] = 1
            _log_print(f"[DISCOVERY] Paused for {exc.wait_seconds}s: {exc.reason}; retry on next cycle")
        except Exception as exc:
            counts["errors"] += 1
            _log_print(f"[DISCOVERY ERROR] {exc}")
        finally:
            _log_print(
                f"[DISCOVERY] Done: {counts['added']} added, {counts['old_or_unknown']} old/unknown, "
                f"{counts['unrelated']} without profile context, {counts['errors']} errors"
            )
            self._close_thread_local_db()
        return counts

    def select_repos_for_commit_check(self, repos: list[str]) -> tuple[list[tuple[str, Optional[dict]]], int, int, int]:
        """Select repos needing a commit endpoint check after owner/account metadata preflight."""
        repos, unavailable_skipped = self.filter_unavailable_repos(repos, "commit")
        if not OWNER_SCAN_ENABLED:
            return [(repo, None) for repo in repos], 0, len(repos), unavailable_skipped

        selected: list[tuple[str, Optional[dict]]] = []
        skipped = 0
        fallback = 0

        for owner, owner_repos in self.group_repos_by_owner(repos).items():
            owner_metadata = self.get_owner_repo_metadata(owner, owner_repos)
            if not owner_metadata:
                fallback += len(owner_repos)
                selected.extend((repo, None) for repo in owner_repos)
                continue

            for repo in owner_repos:
                repo_metadata = owner_metadata.get(repo.lower())
                if not repo_metadata:
                    fallback += 1
                    selected.append((repo, None))
                    continue

                state = self.get_repo_state(repo)
                last_pushed_at = state.get("last_repo_pushed_at") if state else None
                last_commit_sha = state.get("last_commit_sha") if state else None
                current_pushed_at = repo_metadata.get("pushed_at")

                if self.is_before_ignore_cutoff(current_pushed_at):
                    skipped += 1
                    if LOG_IGNORED_OLD_ACTIVITY:
                        _log_print(f"[MONITOR] Cutoff skipped {repo}: pushed_at={current_pushed_at}")
                    continue

                if state and last_commit_sha and current_pushed_at and last_pushed_at == current_pushed_at:
                    self.mark_repo_metadata_checked(repo, repo_metadata)
                    skipped += 1
                    continue

                selected.append((repo, repo_metadata))

        return selected, skipped, fallback, unavailable_skipped

    def is_pr_full_scan_due(self, last_checked_at: str | None) -> bool:
        """Return True when a repo should receive a periodic PR check even if metadata is unchanged."""
        if PR_FULL_SCAN_INTERVAL_HOURS <= 0:
            return False

        last_checked = self.parse_github_timestamp(last_checked_at)
        if last_checked is None:
            return True

        return datetime.now(timezone.utc) - last_checked >= timedelta(hours=PR_FULL_SCAN_INTERVAL_HOURS)

    def select_repos_for_pr_check(self, repos: list[str]) -> tuple[list[tuple[str, Optional[dict]]], int, int, int]:
        """Select repos needing a PR endpoint check after owner/account metadata preflight."""
        repos, unavailable_skipped = self.filter_unavailable_repos(repos, "PR")
        if not OWNER_SCAN_ENABLED:
            return [(repo, None) for repo in repos], 0, len(repos), unavailable_skipped

        selected: list[tuple[str, Optional[dict]]] = []
        skipped = 0
        fallback = 0

        for owner, owner_repos in self.group_repos_by_owner(repos).items():
            owner_metadata = self.get_owner_repo_metadata(owner, owner_repos)
            if not owner_metadata:
                fallback += len(owner_repos)
                selected.extend((repo, None) for repo in owner_repos)
                continue

            for repo in owner_repos:
                repo_metadata = owner_metadata.get(repo.lower())
                if not repo_metadata:
                    fallback += 1
                    selected.append((repo, None))
                    continue

                state = self.get_repo_state(repo)
                last_pr_updated_at = state.get("last_pr_repo_updated_at") if state else None
                last_pr_checked_at = state.get("last_pr_checked_at") if state else None
                current_updated_at = repo_metadata.get("updated_at")
                full_scan_due = self.is_pr_full_scan_due(last_pr_checked_at)

                if state and current_updated_at and last_pr_updated_at == current_updated_at and not full_scan_due:
                    skipped += 1
                    continue

                selected.append((repo, repo_metadata))

        return selected, skipped, fallback, unavailable_skipped
     
    def check_repo(self, repo: str, repo_metadata: dict | None = None) -> tuple[bool, Optional[str | GitHubRateLimitPause]]:
        """Check a single repo for new commits. Returns (is_new, error)."""
        try:
            if IGNORE_BEFORE_DATETIME is not None:
                if repo_metadata is None:
                    repo_metadata = self.get_repository_metadata(repo)
                if not isinstance(repo_metadata, dict):
                    return False, "Could not verify repository activity for cutoff"
                if self.is_before_ignore_cutoff(repo_metadata.get("pushed_at")):
                    return False, None
            latest = self.get_latest_commit(repo)
            if not latest:
                return False, "Failed to fetch commits"

            if self.is_before_ignore_cutoff(latest.date):
                if LOG_IGNORED_OLD_ACTIVITY:
                    _log_print(f"[MONITOR] Cutoff skipped old/unknown commit in {repo}: {latest.date}")
                return False, None
            
            state = self.get_repo_state(repo)
            is_new_repo = state is None or not state.get("last_commit_sha")
            
            if is_new_repo:
                # First time seeing this repo - store state but don't notify
                self.update_repo_state(repo, latest, is_new=True, repo_metadata=repo_metadata)
                _log_print(f"[BASELINE] {repo} - stored recent baseline commit {latest.sha}")
                return False, None
            
            if state["last_commit_sha"] != latest.sha:
                # New commit detected!
                if not self.was_notification_sent(repo, latest.sha):
                    # Get details
                    files, stats, commit_type = self.get_commit_details(repo, latest.full_sha or latest.sha)
                    latest.commit_type = commit_type
                    
                    # Send notification via Discord bot and wait before recording it as sent.
                    future = asyncio.run_coroutine_threadsafe(
                        self.bot.send_monitor_notification(repo, latest, files, stats),
                        self.bot.loop
                    )
                    delivered = future.result(timeout=60)

                    if not delivered:
                        # Do NOT record or advance state: leave the commit unsent so the
                        # next cycle retries it (mirrors the PR path's retry semantics).
                        _log_print(f"[COMMIT ERROR] Discord delivery failed for {repo} @ {latest.sha}; leaving unsent for retry")
                        return False, "Discord delivery failed"

                    self.record_notification(
                        repo,
                        latest.sha,
                        latest.author,
                        stats,
                        latest.message,
                        latest.url,
                        commit_date=latest.date,
                        branch_or_ref=str((repo_metadata or {}).get("default_branch") or ""),
                    )
                    _log_print(f"[NEW COMMIT] {repo} @ {latest.sha} ({commit_type.value})")
                 
                self.update_repo_state(repo, latest, repo_metadata=repo_metadata)
                return True, None
             
            self.update_repo_state(repo, latest, repo_metadata=repo_metadata)
            return False, None
             
        except GitHubRepoUnavailable as e:
            self.mark_repo_unavailable(repo, e.status_code, e.reason, e.endpoint)
            return False, None
        except GitHubRateLimitPause as e:
            return False, e
        except Exception as e:
            return False, str(e)
        finally:
            # Worker threads are torn down each cycle; release their DB connection now (review #3).
            self._close_thread_local_db()
    
    def run_monitor_cycle(self):
        """Run one monitoring cycle checking all repos."""
        if self._should_skip_cycle_for_credentials("MONITOR"):
            return
        if self._should_skip_cycle_for_scan_blocker("MONITOR"):
            return

        pause_remaining, pause_reason = self._get_api_pause_state()
        if pause_remaining > 0:
            _log_print(f"[MONITOR] Skipping commit cycle for {pause_remaining}s due to GitHub {pause_reason}")
            return

        repos = self.load_repos()
        if not repos:
            return
        
        repos_to_check, skipped_count, fallback_count, unavailable_count = self.select_repos_for_commit_check(repos)
        _log_print(
            f"[MONITOR] Checking {len(repos_to_check)} repos "
            f"({skipped_count} unchanged or excluded by cutoff, {fallback_count} fallback, "
            f"{unavailable_count} unavailable cooldown)"
        )

        if not repos_to_check:
            _log_print("[MONITOR] Done: no new changes")
            return

        new_count = 0
        error_count = 0
        rate_limited_count = 0
        longest_pause: GitHubRateLimitPause | None = None
        
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(self.check_repo, repo, repo_metadata): repo
                for repo, repo_metadata in repos_to_check
            }
            for future in as_completed(futures):
                repo = futures[future]
                try:
                    is_new, error = future.result()
                    if isinstance(error, GitHubRateLimitPause):
                        rate_limited_count += 1
                        if longest_pause is None or error.wait_seconds > longest_pause.wait_seconds:
                            longest_pause = error
                    elif error:
                        error_count += 1
                        _log_print(f"[ERROR] {repo}: {error}")
                    elif is_new:
                        new_count += 1
                except Exception as e:
                    error_count += 1
                    _log_print(f"[ERROR] {repo}: Exception - {e}")
        
        if longest_pause is not None:
            _log_print(
                f"[MONITOR] GitHub cooldown active for {longest_pause.wait_seconds}s "
                f"({longest_pause.reason}); suppressed {rate_limited_count} repo checks"
            )
        _log_print(f"[MONITOR] Done: {new_count} new commits, {error_count} errors")

    def get_repo_prs(self, repo: str) -> Optional[list[PRInfo]]:
        """Get open and recently closed PRs for a repo."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/pulls"
        # Get both open and closed PRs, sorted by updated
        params = {"state": "all", "sort": "updated", "direction": "desc", "per_page": PR_FETCH_PER_REPO}
        resp = self._make_api_request(url, params=params, timeout=30)

        if resp is None:
            return None
        if resp.status_code != 200:
            self.raise_repo_unavailable_if_needed(repo, resp, "pulls")
            return None

        try:
            prs_data = resp.json()
            prs = []
            for pr_data in prs_data:
                labels = [
                    str(label.get("name") or "").strip()
                    for label in pr_data.get("labels", [])
                    if isinstance(label, dict) and str(label.get("name") or "").strip()
                ]
                base = pr_data.get("base") or {}
                head = pr_data.get("head") or {}
                pr = PRInfo(
                    number=pr_data["number"],
                    title=pr_data["title"][:100] if pr_data["title"] else "No title",
                    author=pr_data["user"]["login"] if pr_data.get("user") else "Unknown",
                    state=pr_data["state"],
                    merged=bool(pr_data.get("merged") or pr_data.get("merged_at")),
                    url=pr_data["html_url"],
                    body=pr_data.get("body", "")[:500] if pr_data.get("body") else "",
                    comments_count=pr_data.get("comments", 0),
                    created_at=pr_data.get("created_at", ""),
                    updated_at=pr_data.get("updated_at", ""),
                    draft=bool(pr_data.get("draft", False)),
                    closed_at=pr_data.get("closed_at", "") or "",
                    merged_at=pr_data.get("merged_at", "") or "",
                    base_branch=base.get("ref", "") or "",
                    head_branch=head.get("ref", "") or "",
                    labels=";".join(labels),
                    changed_files=int(pr_data.get("changed_files") or 0),
                    additions=int(pr_data.get("additions") or 0),
                    deletions=int(pr_data.get("deletions") or 0),
                    merge_commit_sha=pr_data.get("merge_commit_sha", "") or "",
                    raw_json=json.dumps(pr_data, ensure_ascii=False),
                )
                prs.append(pr)
            return prs
        except Exception as e:
            _log_print(f"[ERROR] Exception parsing PRs for {repo}: {e}")
            return None

    def get_pr_details(self, repo: str, pr_number: int) -> Optional[dict]:
        """Fetch detailed PR metadata used by rich exports."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/pulls/{pr_number}"
        resp = self._make_api_request(url, timeout=30)
        if resp is None or resp.status_code != 200:
            return None
        try:
            data = resp.json()
            return data if isinstance(data, dict) else None
        except Exception as e:
            _log_print(f"[ERROR] Exception parsing PR details for {repo} PR#{pr_number}: {e}")
            return None

    def get_pr_files(self, repo: str, pr_number: int) -> Optional[list[dict]]:
        """Fetch changed file metadata for one PR."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/pulls/{pr_number}/files"
        files: list[dict] = []
        for page in range(1, PR_FILES_FETCH_MAX_PAGES + 1):
            resp = self._make_api_request(url, params={"per_page": 100, "page": page}, timeout=30)
            if resp is None or resp.status_code != 200:
                return files if files else None
            try:
                data = resp.json()
            except Exception as e:
                _log_print(f"[ERROR] Exception parsing PR files for {repo} PR#{pr_number}: {e}")
                return files if files else None
            if not isinstance(data, list):
                return files if files else None
            files.extend(data)
            if len(data) < 100:
                break
        return files

    def enrich_pr_for_export_metadata(self, repo: str, pr: PRInfo) -> None:
        """Best-effort enrichment for PR rows that will be exported or notified."""
        if pr.state == "deleted":
            return

        try:
            details = self.get_pr_details(repo, pr.number)
            if details:
                labels = [
                    str(label.get("name") or "").strip()
                    for label in details.get("labels", [])
                    if isinstance(label, dict) and str(label.get("name") or "").strip()
                ]
                base = details.get("base") or {}
                head = details.get("head") or {}
                pr.title = (details.get("title") or pr.title or "No title")[:100]
                pr.author = ((details.get("user") or {}).get("login") or pr.author or "Unknown")[:50]
                pr.state = details.get("state") or pr.state
                pr.merged = bool(details.get("merged") or details.get("merged_at") or pr.merged)
                pr.url = details.get("html_url") or pr.url
                pr.body = (details.get("body") or pr.body or "")[:500]
                pr.comments_count = int(details.get("comments") or pr.comments_count or 0)
                pr.created_at = details.get("created_at") or pr.created_at
                pr.updated_at = details.get("updated_at") or pr.updated_at
                pr.draft = bool(details.get("draft", pr.draft))
                pr.closed_at = details.get("closed_at") or pr.closed_at
                pr.merged_at = details.get("merged_at") or pr.merged_at
                pr.base_branch = base.get("ref") or pr.base_branch
                pr.head_branch = head.get("ref") or pr.head_branch
                pr.labels = ";".join(labels) if labels else pr.labels
                pr.changed_files = int(details.get("changed_files") or pr.changed_files or 0)
                pr.additions = int(details.get("additions") or pr.additions or 0)
                pr.deletions = int(details.get("deletions") or pr.deletions or 0)
                pr.merge_commit_sha = details.get("merge_commit_sha") or pr.merge_commit_sha
                pr.raw_json = json.dumps(details, ensure_ascii=False)

            files = self.get_pr_files(repo, pr.number)
            if files is not None:
                pr.files = files
                pr.files_raw_json = json.dumps(files, ensure_ascii=False)
                if not pr.changed_files:
                    pr.changed_files = len(files)
                if not pr.additions:
                    pr.additions = sum(int(file_item.get("additions") or 0) for file_item in files)
                if not pr.deletions:
                    pr.deletions = sum(int(file_item.get("deletions") or 0) for file_item in files)
        except GitHubRateLimitPause:
            raise
        except Exception as e:
            _log_print(f"[WARN] Could not enrich PR export metadata for {repo} PR#{pr.number}: {e}")

    def get_pr_state_from_db(self, repo: str, pr_number: int) -> Optional[dict]:
        """Get stored PR state from database."""
        conn = self._get_db()
        cursor = conn.execute(
            "SELECT * FROM pr_state WHERE repo_full_name = ? AND pr_number = ?",
            (repo, pr_number)
        )
        row = cursor.fetchone()
        if row:
            cols = [desc[0] for desc in cursor.description]
            return dict(zip(cols, row))
        return None

    def update_pr_state_in_db(self, repo: str, pr: PRInfo):
        """Update stored PR state in database."""
        now = datetime.now(timezone.utc).isoformat()
        created_at = pr.created_at or now
        updated_at = pr.updated_at or now
        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO pr_state
                   (repo_full_name, pr_number, pr_title, pr_author, pr_state, pr_merged,
                    pr_url, pr_body, comments_count, created_at, updated_at, closed_at, merged_at,
                    pr_draft, base_branch, head_branch, labels, changed_files, additions, deletions,
                    merge_commit_sha, raw_json, files_raw_json, last_checked_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(repo_full_name, pr_number) DO UPDATE SET
                   pr_title=excluded.pr_title,
                   pr_author=excluded.pr_author,
                   pr_state=excluded.pr_state,
                   pr_merged=excluded.pr_merged,
                   pr_url=excluded.pr_url,
                   pr_body=excluded.pr_body,
                   comments_count=excluded.comments_count,
                   closed_at=excluded.closed_at,
                   merged_at=excluded.merged_at,
                   pr_draft=excluded.pr_draft,
                   base_branch=excluded.base_branch,
                   head_branch=excluded.head_branch,
                   labels=excluded.labels,
                   changed_files=excluded.changed_files,
                   additions=excluded.additions,
                   deletions=excluded.deletions,
                   merge_commit_sha=excluded.merge_commit_sha,
                   raw_json=excluded.raw_json,
                   files_raw_json=excluded.files_raw_json,
                   updated_at=excluded.updated_at,
                   last_checked_at=excluded.last_checked_at""",
                (
                    repo,
                    pr.number,
                    pr.title,
                    pr.author,
                    pr.state,
                    pr.merged,
                    pr.url,
                    pr.body,
                    pr.comments_count,
                    created_at,
                    updated_at,
                    pr.closed_at,
                    pr.merged_at,
                    1 if pr.draft else 0,
                    pr.base_branch,
                    pr.head_branch,
                    pr.labels,
                    pr.changed_files,
                    pr.additions,
                    pr.deletions,
                    pr.merge_commit_sha,
                    pr.raw_json,
                    pr.files_raw_json,
                    now,
                )
            )
            self._save_pr_files(conn, repo, pr.number, pr.files or [])
            conn.commit()

    @staticmethod
    def _save_pr_files(conn: sqlite3.Connection, repo: str, pr_number: int, files: list[dict]) -> None:
        """Persist one row per changed PR file for export indexing."""
        if not files:
            return
        conn.execute(
            "DELETE FROM pr_files WHERE repo_full_name = ? AND pr_number = ?",
            (repo, pr_number),
        )
        for file_item in files:
            file_path = str(file_item.get("filename") or file_item.get("file_path") or "").strip()
            if not file_path:
                continue
            conn.execute(
                """INSERT OR REPLACE INTO pr_files
                   (repo_full_name, pr_number, file_path, status, additions, deletions,
                    changes, patch_url, raw_url)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    repo,
                    pr_number,
                    file_path,
                    file_item.get("status", ""),
                    file_item.get("additions", 0),
                    file_item.get("deletions", 0),
                    file_item.get("changes", 0),
                    file_item.get("patch_url", ""),
                    file_item.get("raw_url", ""),
                ),
            )

    def was_pr_notification_sent_db(self, repo: str, pr_number: int, notif_type: str) -> bool:
        """Check if PR notification was already sent."""
        conn = self._get_db()
        cursor = conn.execute(
            """SELECT 1 FROM pr_notifications
               WHERE repo_full_name = ? AND pr_number = ? AND notification_type = ?""",
            (repo, pr_number, notif_type)
        )
        return cursor.fetchone() is not None

    def record_pr_notification_sent(self, repo: str, pr_number: int, notif_type: str):
        """Record that a PR notification was sent."""
        if self.was_pr_notification_sent_db(repo, pr_number, notif_type):
            return

        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                """INSERT INTO pr_notifications (repo_full_name, pr_number, notification_type, sent_at)
                   VALUES (?, ?, ?, ?)""",
                (repo, pr_number, notif_type, now)
            )
            conn.commit()

    def record_pr_status_change(self, repo: str, pr_number: int, old_status: str | None, new_status: str):
        """Record a PR status change in history."""
        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            conn.execute(
                "INSERT INTO pr_status_history (repo_full_name, pr_number, old_status, new_status, changed_at) VALUES (?, ?, ?, ?, ?)",
                (repo, pr_number, old_status, new_status, now)
            )
            conn.commit()

    def get_stored_pr_numbers(self, repo: str) -> set[int]:
        """Get all PR numbers currently stored for a repo."""
        conn = self._get_db()
        cursor = conn.execute(
            "SELECT pr_number FROM pr_state WHERE repo_full_name = ?",
            (repo,)
        )
        return {row[0] for row in cursor.fetchall()}

    def mark_pr_deleted(self, repo: str, pr_number: int):
        """Mark a PR as deleted (no longer visible in API)."""
        now = datetime.now(timezone.utc).isoformat()
        with self._db_write_lock:
            conn = self._get_db()
            # Update the PR state to mark it deleted
            conn.execute(
                """UPDATE pr_state SET 
                    pr_state = 'deleted',
                    updated_at = ?,
                    last_checked_at = ?
                   WHERE repo_full_name = ? AND pr_number = ?""",
                (now, now, repo, pr_number)
            )
            conn.commit()

    def queue_pr_update_if_allowed(
        self,
        updates: list[tuple[PRInfo, str]],
        repo: str,
        pr: PRInfo,
        status: str,
        old_state: str | None,
    ) -> None:
        """Update PR state and queue a notification unless the event is before the cutoff."""
        pr.pr_status = status
        if status == "merged":
            event_time = pr.merged_at
        elif status == "rejected":
            event_time = pr.closed_at
        elif status == "new":
            event_time = pr.created_at
        else:
            event_time = pr.updated_at or pr.created_at
        if self.is_before_ignore_cutoff(event_time):
            self.update_pr_state_in_db(repo, pr)
            if LOG_IGNORED_OLD_ACTIVITY:
                _log_print(
                    f"[PR MONITOR] Ignored old PR {status} for {repo} PR#{pr.number} "
                    f"({event_time}; cutoff {self.format_ignore_cutoff()})"
                )
            return

        self.enrich_pr_for_export_metadata(repo, pr)
        self.update_pr_state_in_db(repo, pr)
        self.record_pr_status_change(repo, pr.number, old_state, status)
        updates.append((pr, status))

    def check_pr_for_repo(self, repo: str) -> list[tuple[PRInfo, str]]:
        """Check PRs for a single repo. Returns list of (PRInfo, status) tuples.

        Tracks all status transitions:
        - new: PR created recently (within 24h)
        - open: PR reopened from closed state
        - merged: PR was merged
        - rejected: PR closed without merge
        - deleted: PR no longer visible (force-pushed or deleted)
        """
        if not PR_MONITORING_ENABLED:
            return []

        prs = self.get_repo_prs(repo)
        if prs is None:
            raise RuntimeError("Failed to fetch PRs")

        updates = []

        # Only consider PRs "new" if created within last 24 hours and after the optional cutoff.
        # This prevents old PRs from triggering notifications when first discovered.
        NEW_PR_AGE_HOURS = 24
        age_threshold = datetime.now(timezone.utc) - timedelta(hours=NEW_PR_AGE_HOURS)

        # Track which PRs we see this check
        seen_pr_numbers = set()

        for pr in prs:
            seen_pr_numbers.add(pr.number)
            # Keep the complete page for deletion detection, but do not enrich or
            # baseline historical PRs just because their repository is new to us.
            if self.is_before_ignore_cutoff(pr.updated_at or pr.created_at):
                continue
            stored = self.get_pr_state_from_db(repo, pr.number)

            if not stored:
                # Check if PR is actually recent before notifying
                is_recent = True
                if pr.created_at:
                    pr_created = self.parse_github_timestamp(pr.created_at)
                    if pr_created is not None:
                        is_recent = pr_created > age_threshold
                    else:
                        is_recent = True  # If we can't parse date, assume recent

                if self.is_before_ignore_cutoff(pr.created_at):
                    is_recent = False

                if is_recent:
                    self.queue_pr_update_if_allowed(updates, repo, pr, "new", None)
                else:
                    # Old PR, track state but don't notify
                    if LOG_IGNORED_OLD_ACTIVITY:
                        cutoff_text = f", cutoff {self.format_ignore_cutoff()}" if IGNORE_BEFORE_DATETIME else ""
                        _log_print(f"[PR MONITOR] Found old PR #{pr.number} in {repo} (created {pr.created_at[:10]}{cutoff_text}), tracking without notification")
                    self.update_pr_state_in_db(repo, pr)
            else:
                was_merged = bool(stored.get("pr_merged", False))
                was_closed = stored.get("pr_state") == "closed"
                was_deleted = stored.get("pr_state") == "deleted"
                old_state = stored.get("pr_state", "unknown")

                if pr.merged and not was_merged:
                    self.queue_pr_update_if_allowed(updates, repo, pr, "merged", old_state)
                elif pr.state == "closed" and not was_closed and not pr.merged:
                    self.queue_pr_update_if_allowed(updates, repo, pr, "rejected", old_state)
                elif pr.state == "open" and (was_closed or was_deleted):
                    self.queue_pr_update_if_allowed(updates, repo, pr, "open", old_state)
                else:
                    # No significant change, just update state
                    self.update_pr_state_in_db(repo, pr)

        # Deleted PR detection is off by default. The pulls list is paginated, so a known PR
        # missing from a limited "recent PRs" page does not prove it was deleted.
        if PR_MARK_DELETED_ENABLED and len(prs) < PR_FETCH_PER_REPO:
            stored_prs = self.get_stored_pr_numbers(repo)
            missing_prs = stored_prs - seen_pr_numbers

            for missing_pr_number in missing_prs:
                stored = self.get_pr_state_from_db(repo, missing_pr_number)
                if stored and self.is_before_ignore_cutoff(stored.get("updated_at") or stored.get("created_at")):
                    continue
                if stored and stored.get("pr_state") not in ("deleted", "merged"):
                    self.mark_pr_deleted(repo, missing_pr_number)
                    self.record_pr_status_change(repo, missing_pr_number, stored.get("pr_state"), "deleted")
                    deleted_pr = PRInfo(
                        number=missing_pr_number,
                        title=stored.get("pr_title", "Unknown"),
                        author=stored.get("pr_author", "Unknown"),
                        state="deleted",
                        merged=bool(stored.get("pr_merged", False)),
                        url=stored.get("pr_url", ""),
                        body=stored.get("pr_body", "") or "",
                        comments_count=stored.get("comments_count", 0) or 0,
                        pr_status="deleted"
                    )
                    updates.append((deleted_pr, "deleted"))
                    _log_print(f"[PR MONITOR] PR #{missing_pr_number} in {repo} marked as deleted (no longer visible)")

        return updates

    def run_pr_monitor_cycle(self):
        """Run one PR monitoring cycle checking all repos."""
        if self._should_skip_cycle_for_credentials("PR MONITOR"):
            return
        if not PR_MONITORING_ENABLED:
            return

        if self._should_skip_cycle_for_scan_blocker("PR MONITOR"):
            return

        pause_remaining, pause_reason = self._get_api_pause_state()
        if pause_remaining > 0:
            _log_print(f"[PR MONITOR] Skipping PR cycle for {pause_remaining}s due to GitHub {pause_reason}")
            return

        repos = self.load_repos()
        if not repos:
            return

        repos_to_check, skipped_count, fallback_count, unavailable_count = self.select_repos_for_pr_check(repos)
        _log_print(
            f"[PR MONITOR] Checking PRs for {len(repos_to_check)} repos "
            f"({skipped_count} unchanged by owner metadata, {fallback_count} fallback, "
            f"{unavailable_count} unavailable cooldown)"
        )

        if not repos_to_check:
            _log_print("[PR MONITOR] Done: no new PR changes")
            return

        # Phase 1: Collect all PR updates into a batch (no sending yet)
        pr_batch: list[tuple[str, PRInfo, str]] = []  # (repo, pr, status)
        error_count = 0

        for repo, repo_metadata in repos_to_check:
            try:
                updates = self.check_pr_for_repo(repo)
                self.mark_repo_pr_checked(repo, repo_metadata)
                for pr, status in updates:
                    if not pr_alert_matches(PR_ALERT_TERMS, pr.title, pr.body):
                        continue
                    # Skip if already notified for this status
                    if self.was_pr_notification_sent_db(repo, pr.number, status):
                        continue
                    pr_batch.append((repo, pr, status))
            except GitHubRateLimitPause as e:
                _log_print(f"[PR MONITOR] Pausing for {e.wait_seconds}s due to {e.reason}")
                break
            except GitHubRepoUnavailable as e:
                self.mark_repo_unavailable(repo, e.status_code, e.reason, e.endpoint)
                continue
            except Exception as e:
                error_count += 1
                _log_print(f"[PR ERROR] {repo}: {e}")

        if not pr_batch:
            _log_print(f"[PR MONITOR] Done: 0 new PR updates, {error_count} errors")
            return

        _log_print(f"[PR MONITOR] Found {len(pr_batch)} new PRs to notify. Posting sequentially...")

        # Phase 2: Send notifications one at a time with delays to avoid rate limits
        new_count = 0
        for repo, pr, status in pr_batch:
            try:
                # Create PR notification
                notification = PRNotification(
                    repo=repo,
                    number=pr.number,
                    title=pr.title,
                    author=pr.author,
                    state=pr.state,
                    merged=pr.merged,
                    url=pr.url,
                    body=pr.body,
                    comments_count=pr.comments_count,
                    pr_status=status,
                    timestamp=datetime.now(timezone.utc).isoformat()
                )

                # Send notification via Discord bot (wait for completion)
                future = asyncio.run_coroutine_threadsafe(
                    self.bot.send_pr_notification(notification),
                    self.bot.loop
                )
                # Wait for the send to complete (with timeout)
                sent_ok = future.result(timeout=30)
                if not sent_ok:
                    error_count += 1
                    _log_print(
                        f"[PR ERROR] Discord delivery failed for {repo} PR#{pr.number} "
                        f"({status}); leaving notification unsent for retry"
                    )
                    time.sleep(1.0)
                    continue

                # Record that we sent this notification
                self.record_pr_notification_sent(repo, pr.number, status)

                new_count += 1
                _log_print(f"[NEW PR {status.upper()}] {repo} PR#{pr.number} ({new_count}/{len(pr_batch)})")

                # Delay between posts to avoid Discord rate limits
                # Use at least the configured delay, longer if we have many messages.
                delay = max(DISCORD_POST_DELAY_SECONDS, 1.5 if len(pr_batch) < 10 else 2.0)
                time.sleep(delay)

            except Exception as e:
                error_count += 1
                _log_print(f"[PR ERROR] Failed to send notification for {repo} PR#{pr.number}: {e}")
                # Continue with next PR even if this one failed
                time.sleep(1.0)

        _log_print(f"[PR MONITOR] Done: {new_count} new PR updates, {error_count} errors")

    def get_last_check_time(self) -> Optional[datetime]:
        """Get the most recent check time from all repos."""
        conn = self._get_db()
        cursor = conn.execute("SELECT MAX(last_checked_at) FROM repo_state")
        row = cursor.fetchone()
        if row and row[0]:
            try:
                return datetime.fromisoformat(row[0])
            except Exception:
                pass
        return None
    
    def check_repo_catchup(self, repo: str, since: datetime) -> list[CommitInfo]:
        """Check a repo for commits since a specific time (for catch-up)."""
        try:
            url = f"{GITHUB_API_BASE}/repos/{repo}/commits"
            params = {"since": since.isoformat(), "per_page": 100}
            resp = self._make_api_request(url, params=params, timeout=30, wait_for_scan_blocker=False)
            
            if resp is None:
                return []
            if resp.status_code != 200:
                self.raise_repo_unavailable_if_needed(repo, resp, "commits")
                return []
            
            commits_data = resp.json()
            commits = []
              
            for commit_data in commits_data:
                full_sha = str(commit_data.get("sha") or "")
                sha = full_sha[:12]
                commit_date = (commit_data["commit"].get("committer") or {}).get("date") or commit_data["commit"]["author"]["date"]
                if self.is_before_ignore_cutoff(commit_date):
                    continue

                # Skip if already notified
                if self.was_notification_sent(repo, sha):
                    continue

                author_login = ((commit_data.get("author") or {}).get("login") or "")[:50]
                commit = CommitInfo(
                    sha=sha,
                    message=commit_data["commit"]["message"].split("\n")[0][:100],
                    author=commit_data["commit"]["author"]["name"][:50],
                    date=commit_date,
                    url=commit_data["html_url"],
                    author_login=author_login,
                    full_sha=full_sha,
                )
                commits.append(commit)
            
            return commits
            
        except GitHubRateLimitPause:
            raise
        except GitHubRepoUnavailable:
            raise
        except Exception as e:
            _log_print(f"[CATCHUP ERROR] {repo}: {e}")
            return []
    
    def run_catchup_scan(self, bot_loop: asyncio.AbstractEventLoop) -> int:
        """Run catch-up scan for missed commits while bot was offline."""
        if self._should_skip_cycle_for_credentials("CATCHUP"):
            return 0
        if self._should_skip_cycle_for_scan_blocker("CATCHUP"):
            return 0

        pause_remaining, pause_reason = self._get_api_pause_state()
        if pause_remaining > 0:
            _log_print(f"[CATCHUP] Skipping catch-up for {pause_remaining}s due to GitHub {pause_reason}")
            return 0

        last_check = self.get_last_check_time()
        if not last_check:
            _log_print("[CATCHUP] No previous check time found, skipping catch-up")
            return 0

        if last_check.tzinfo is None:
            last_check_utc = last_check.replace(tzinfo=timezone.utc)
        else:
            last_check_utc = last_check.astimezone(timezone.utc)
         
        # Only catch up if it's been more than 5 minutes
        time_diff = datetime.now(timezone.utc) - last_check_utc
        if time_diff.total_seconds() < 300:
            _log_print(f"[CATCHUP] Last check was {time_diff.total_seconds():.0f}s ago, skipping")
            return 0

        # Cap catch-up window at 2 hours to prevent request storms after long outages
        max_catchup_seconds = get_env_int("CATCHUP_MAX_WINDOW_SECONDS", 7200)
        if time_diff.total_seconds() > max_catchup_seconds:
            _log_print(f"[CATCHUP] Gap of {time_diff.total_seconds()/60:.0f} min exceeds cap; catching up from {max_catchup_seconds//60} min ago")
            since_time = datetime.now(timezone.utc) - timedelta(seconds=max_catchup_seconds)
        
        _log_print(f"[CATCHUP] Last check was {time_diff.total_seconds()/60:.1f} minutes ago, scanning for missed commits...")
        
        repos = self.load_repos()
        if not repos:
            return 0
        
        notified_count = 0
        if time_diff.total_seconds() <= max_catchup_seconds:
            since_time = last_check_utc - timedelta(minutes=5)  # Buffer for safety

        if IGNORE_BEFORE_DATETIME and since_time < IGNORE_BEFORE_DATETIME:
            since_time = IGNORE_BEFORE_DATETIME
            _log_print(f"[CATCHUP] Applying ignore-before cutoff: {self.format_ignore_cutoff()}")

        catchup_request_delay = get_env_int("CATCHUP_REQUEST_DELAY_MS", 200) / 1000.0

        repos, _ = self.filter_unavailable_repos(repos, "catch-up")
        if OWNER_SCAN_ENABLED:
            selected_repos: list[str] = []
            try:
                for owner, owner_repos in self.group_repos_by_owner(repos).items():
                    metadata = self.get_owner_repo_metadata(owner, owner_repos, wait_for_scan_blocker=False)
                    for repo in owner_repos:
                        pushed = self.parse_github_timestamp((metadata.get(repo.lower()) or {}).get("pushed_at"))
                        # Unknown metadata still gets the bounded commits-since
                        # request; an API failure is not proof of inactivity.
                        if pushed is None or pushed >= since_time:
                            selected_repos.append(repo)
            except GitHubRateLimitPause as exc:
                _log_print(f"[CATCHUP] Metadata preflight paused: {exc.reason}; regular monitor will resume")
                return 0
            _log_print(f"[CATCHUP] Recent-push preflight: checking {len(selected_repos)} repos; skipped {len(repos) - len(selected_repos)} before {since_time.isoformat()}")
            repos = selected_repos

        for repo in repos:
            try:
                is_unavailable, unavailable_until, reason = self.is_repo_unavailable_active(repo)
                if is_unavailable and unavailable_until is not None:
                    self.log_repo_unavailable_skip(repo, unavailable_until, reason, "catch-up")
                    continue
                time.sleep(catchup_request_delay)
                missed_commits = self.check_repo_catchup(repo, since_time)
                for commit in missed_commits:
                    # Get details
                    files, stats, commit_type = self.get_commit_details(
                        repo,
                        commit.full_sha or commit.sha,
                        wait_for_scan_blocker=False,
                    )
                    commit.commit_type = commit_type
                    
                    # Send notification via Discord bot
                    future = asyncio.run_coroutine_threadsafe(
                        self.bot.send_monitor_notification(repo, commit, files, stats),
                        bot_loop
                    )
                    delivered = future.result(timeout=60)

                    if not delivered:
                        # Leave unrecorded so a later catch-up/monitor pass retries it.
                        _log_print(f"[CATCHUP ERROR] Discord delivery failed for {repo} @ {commit.sha}; leaving unsent for retry")
                        continue

                    self.record_notification(
                        repo,
                        commit.sha,
                        commit.author,
                        stats,
                        commit.message,
                        commit.url,
                        commit_date=commit.date,
                    )
                    notified_count += 1
                    _log_print(f"[CATCHUP] {repo} @ {commit.sha} ({commit_type.value})")
                    
                    # Small delay to avoid flooding
                    time.sleep(0.5)
                    
            except GitHubRateLimitPause as e:
                if "website quiet window" in e.reason:
                    _log_print(f"[CATCHUP] Stopping startup catch-up due to {e.reason}; regular monitor will resume after the quiet window")
                else:
                    _log_print(f"[CATCHUP] Pausing catch-up for {e.wait_seconds}s due to GitHub {e.reason}")
                break
            except GitHubRepoUnavailable as e:
                self.mark_repo_unavailable(repo, e.status_code, e.reason, e.endpoint)
                continue
            except Exception as e:
                _log_print(f"[CATCHUP ERROR] {repo}: {e}")
                continue
        
        _log_print(f"[CATCHUP] Notified {notified_count} missed commits")
        return notified_count


class TranslationService:
    """Service for translating text using public translation APIs."""
    
    def __init__(self, provider: str = "libretranslate"):
        self.provider = provider
        self.session: Optional[aiohttp.ClientSession] = None
        self.cache = {}  # Bounded in-memory cache (FIFO eviction; review #13)
        self._cache_max = max(1, get_env_int("TRANSLATION_CACHE_MAX", 2000))
        
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create aiohttp session."""
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=30),
                headers={"User-Agent": "GitHub-Repo-Monitor-Bot/1.0"}
            )
        return self.session
    
    async def detect_language(self, text: str) -> str:
        """Detect the language of text. Returns ISO 639-1 code."""
        if not text or len(text.strip()) < 3:
            return "en"
        
        # Simple heuristic: check for common non-ASCII characters
        text_lower = text.lower()
        
        # Japanese \u2014 match kana only; matching bare Han here would misdetect all
        # Chinese as Japanese since the Chinese branch below never gets reached (review #17)
        if any('\u3040' <= c <= '\u309f' or '\u30a0' <= c <= '\u30ff' for c in text):
            return "ja"

        # Korean
        if any('\uac00' <= c <= '\ud7af' for c in text):
            return "ko"

        # Chinese (Han ideographs; reached only when no kana is present)
        if any('\u4e00' <= c <= '\u9fff' for c in text):
            return "zh"
        
        # Russian/Cyrillic
        if any('\u0400' <= c <= '\u04ff' for c in text):
            return "ru"
        
        # Arabic
        if any('\u0600' <= c <= '\u06ff' for c in text):
            return "ar"
        
        # German common words
        german_words = ['der', 'die', 'das', 'und', 'ist', 'von', 'mit', 'für', 'auf', 'zu', 'ein', 'eine']
        if any(f' {w} ' in f' {text_lower} ' for w in german_words):
            return "de"
        
        # French common words
        french_words = ['le', 'la', 'les', 'et', 'est', 'un', 'une', 'des', 'pour', 'dans', 'ce', 'cette']
        if any(f' {w} ' in f' {text_lower} ' for w in french_words):
            return "fr"
        
        # Spanish common words
        spanish_words = ['el', 'la', 'los', 'las', 'y', 'es', 'un', 'una', 'para', 'en', 'este', 'esta']
        if any(f' {w} ' in f' {text_lower} ' for w in spanish_words):
            return "es"
        
        return "en"  # Default to English
    
    async def translate(self, text: str, target_lang: str = "en", source_lang: str = "auto") -> tuple[Optional[str], str]:
        """
        Translate text to target language.
        Returns (translated_text, detected_source_lang), or (None, source) on failure.
        Only successful responses are cached; a failed optional copy can be skipped.
        """
        if not text or not text.strip():
            return text, source_lang
        
        if source_lang == "auto":
            source_lang = await self.detect_language(text)
        
        # No translation needed if already target language
        if source_lang == target_lang:
            return text, source_lang
        
        # Check cache
        cache_key = f"{text}:{source_lang}:{target_lang}"
        if cache_key in self.cache:
            return self.cache[cache_key], source_lang
        
        try:
            if self.provider == "libretranslate":
                result = await self._translate_libretranslate(text, target_lang, source_lang)
            elif self.provider == "google":
                result = await self._translate_google(text, target_lang, source_lang)
            else:
                raise ValueError("Unsupported translation provider")
            if not isinstance(result, str) or not result.strip():
                raise ValueError("Translation response has no translated text")
            
            # Cache result (bounded: evict oldest entries when over capacity — review #13)
            if cache_key not in self.cache and len(self.cache) >= self._cache_max:
                self.cache.pop(next(iter(self.cache)), None)
            self.cache[cache_key] = result
            return result, source_lang
            
        except Exception as exc:
            # Exception URLs may include the source text or credentials. Keep diagnostics bounded.
            if isinstance(exc, aiohttp.ContentTypeError):
                reason = "service returned a non-JSON response"
            elif isinstance(exc, aiohttp.ClientResponseError):
                reason = f"HTTP {exc.status}"
            elif isinstance(exc, asyncio.TimeoutError):
                reason = "request timed out"
            else:
                reason = type(exc).__name__
            _log_print(f"[TRANSLATION WARN] Translation unavailable ({reason}); skipping optional English copy.")
            return None, source_lang
    
    async def _translate_libretranslate(self, text: str, target: str, source: str) -> Optional[str]:
        """Translate using LibreTranslate API."""
        session = await self._get_session()
        
        payload = {
            "q": text,
            "source": source if source != "auto" else "auto",
            "target": target,
            "format": "text"
        }
        
        async with session.post(LIBRETRANSLATE_URL, json=payload) as resp:
            if resp.status != 200:
                # Try alternative endpoint if main one fails
                alt_url = "https://translate.argosopentech.com/translate"
                async with session.post(alt_url, json=payload) as alt_resp:
                    if alt_resp.status != 200:
                        alt_resp.raise_for_status()
                        raise ValueError("Unexpected translation response status")
                    data = await alt_resp.json()
            else:
                data = await resp.json()
            if not isinstance(data, dict):
                raise ValueError("Invalid translation response")
            return data.get("translatedText")
    
    async def _translate_google(self, text: str, target: str, source: str) -> Optional[str]:
        """Translate using Google Translate-like API (unofficial)."""
        session = await self._get_session()
        
        # Using a free Google Translate alternative
        url = "https://clients5.google.com/translate_a/t"
        params = {
            "client": "dict-chrome-ex",
            "sl": source if source != "auto" else "auto",
            "tl": target,
            "dt": "t",
            "q": text
        }
        
        async with session.get(url, params=params) as resp:
            if resp.status != 200:
                # Fallback to libretranslate
                return await self._translate_libretranslate(text, target, source)
            
            data = await resp.json()
            if isinstance(data, list) and len(data) > 0:
                return data[0][0]
            raise ValueError("Invalid translation response")
    
    async def close(self):
        """Close the translation service."""
        if self.session and not self.session.closed:
            await self.session.close()


@dataclass
class CommitNotification:
    """Commit notification data."""
    repo: str
    sha: str
    message: str
    author: str
    url: str
    files: list[str]
    stats: dict
    commit_type: str
    timestamp: str
    author_login: str = ""


@dataclass
class PRNotification:
    """PR notification data."""
    repo: str
    number: int
    title: str
    author: str
    state: str
    merged: bool
    url: str
    body: str
    comments_count: int
    pr_status: str
    timestamp: str


@dataclass
class AddedUserNotification:
    """New GitHub user discovery notification data."""
    username: str
    source_type: str
    repo: str
    source_ref: str
    source_url: str
    reason: str
    timestamp: str


class RepoMonitorBot(commands.Bot):
    """Discord bot for GitHub Repo Monitor with translation."""
    
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True

        super().__init__(
            command_prefix="!",
            intents=intents,
            help_command=None
        )
        
        self.translation = TranslationService(TRANSLATION_PROVIDER)
        self.start_time = datetime.now(timezone.utc)
        self.monitor: Optional[GitHubMonitor] = None
        self.github_cycle_lock = asyncio.Lock()
        self.github_cycle_label = ""
        self.github_cycle_started_at: Optional[datetime] = None
        self._next_discovery_at = 0.0
        self.startup_catchup_task: Optional[asyncio.Task] = None
        self.signature_refresh_task: Optional[asyncio.Task] = None
        self.signature_alert_lock = asyncio.Lock()
        
    async def setup_hook(self):
        """Called when bot is starting up."""
        _log_print(f"[BOT] Logged in as {self.user.name} ({self.user.id})")
        
        # Initialize GitHub monitor
        if GITHUB_TOKEN_POOL:
            self.monitor = GitHubMonitor(self)
            _log_print(f"[MONITOR] Initialized with {len(GITHUB_TOKEN_POOL)} token(s)")
            _log_print(f"[MONITOR] Owner scan: {'Enabled' if OWNER_SCAN_ENABLED else 'Disabled'}")
            _log_print(f"[MONITOR] Token rotation: {'Enabled' if GITHUB_TOKEN_ROTATION_ENABLED else 'Disabled (primary token preferred)'}")
            _log_print(f"[MONITOR] GitHub request spacing: {GITHUB_MIN_REQUEST_INTERVAL_SECONDS:.2f}s")
            _log_print(f"[MONITOR] Repo unavailable cooldown: {REPO_UNAVAILABLE_COOLDOWN_HOURS:.1f}h")
            _log_print(f"[MONITOR] Serialized GitHub cycles: {'Enabled' if GITHUB_SERIALIZE_MONITOR_CYCLES else 'Disabled'}")
            _log_print(f"[MONITOR] Ignore before: {self.monitor.format_ignore_cutoff()}")
            _log_print(
                f"[DB CHECKPOINT] Global checkpoints: "
                f"{'Enabled' if SQLITE_GLOBAL_CHECKPOINT_ENABLED else 'Disabled'} "
                f"(interval={format_duration_compact(SQLITE_GLOBAL_CHECKPOINT_INTERVAL_SECONDS)}, "
                f"mode={SQLITE_GLOBAL_CHECKPOINT_MODE}, "
                f"pause_scans={'yes' if SQLITE_PAUSE_GITHUB_REQUESTS_DURING_CHECKPOINT else 'no'})"
            )
            if GITHUB_SCAN_BLOCKER_ENABLED:
                blocker_minutes = ", ".join(f"xx:{minute:02d}" for minute in GITHUB_SCAN_BLOCKER_MINUTES)
                _log_print(
                    f"[MONITOR] Website quiet window: {blocker_minutes} "
                    f"(-{GITHUB_SCAN_BLOCKER_BEFORE_SECONDS}s/+{GITHUB_SCAN_BLOCKER_AFTER_SECONDS}s)"
                )
             
            # Run catch-up after Discord is ready so startup is not held by GitHub quiet windows.
            self.startup_catchup_task = asyncio.create_task(self.run_startup_catchup())
            
            # Start regular monitoring background task
            self.monitor_task.start()

            # Start PR monitoring background task (if enabled)
            if PR_MONITORING_ENABLED:
                self.pr_monitor_task.start()

            if DISCOVERY_ENABLED:
                self.discovery_task.start()

            if SIG_ALERTS_ENABLED and (CHANNEL_SIG_FEED or SIG_DISCORD_WEBHOOK_URL):
                self.signature_alert_task.start()

            if SQLITE_GLOBAL_CHECKPOINT_ENABLED:
                self.sqlite_checkpoint_task.start()
                if SQLITE_GLOBAL_CHECKPOINT_ON_STARTUP:
                    asyncio.create_task(self.run_sqlite_checkpoint("startup"))
        else:
            _log_print("[AUTH ERROR] No GitHub tokens configured. Fill GITHUB_TOKEN_1 through "
                       "GITHUB_TOKEN_10 in .env and restart this scanner to enable monitoring.")
        
        # Validate channel configurations
        if not all([CHANNEL_DEV_FEED, CHANNEL_PR_FEED, CHANNEL_EN_DEV, CHANNEL_EN_PR]):
            _log_print("[WARNING] Some channel IDs are not configured!")
            _log_print(f"  CHANNEL_DEV_FEED: {CHANNEL_DEV_FEED}")
            _log_print(f"  CHANNEL_PR_FEED: {CHANNEL_PR_FEED}")
            _log_print(f"  CHANNEL_EN_DEV: {CHANNEL_EN_DEV}")
            _log_print(f"  CHANNEL_EN_PR: {CHANNEL_EN_PR}")
        self.log_discord_route_audit()
        if CHANNEL_PR_MERGES or PR_MERGES_DISCORD_WEBHOOK_URL:
            _log_print("[CHANNELS] PR merges route enabled")
        if CHANNEL_DELETED_PRS or DELETED_PRS_DISCORD_WEBHOOK_URL:
            _log_print("[CHANNELS] Deleted PR route enabled")
        if CHANNEL_ADDED_USER or ADDED_USER_DISCORD_WEBHOOK_URL:
            _log_print("[CHANNELS] Added-user route enabled")
        if CHANNEL_SIG_FEED or SIG_DISCORD_WEBHOOK_URL:
            _log_print("[CHANNELS] Signature alert route enabled")
        for warning in self.get_all_route_warnings():
            _log_print(f"[WARNING] {warning}")

    def log_discord_route_audit(self):
        """Print configured Discord route destinations without exposing webhook tokens."""
        _log_print("[CHANNELS] Discord route audit:")
        for label, channel_id, webhook_url in get_route_rows():
            _log_print(
                f"  {label} -> channel {format_channel_log(channel_id)}, "
                f"webhook {format_webhook_log(webhook_url)}"
            )

    def get_pr_route_self_check_warnings(self) -> list[str]:
        """Validate critical PR route invariants against the live route resolver."""
        warnings: list[str] = []
        deleted_channel_id, deleted_webhook_url, _, _ = self.get_pr_delivery_route("deleted")
        if deleted_channel_id and CHANNEL_PR_FEED and deleted_channel_id == CHANNEL_PR_FEED:
            warnings.append("Deleted PR route resolves to CHANNEL_PR_FEED.")
        if deleted_webhook_url and PR_DISCORD_WEBHOOK_URL and deleted_webhook_url == PR_DISCORD_WEBHOOK_URL:
            warnings.append("Deleted PR route resolves to PR_DISCORD_WEBHOOK.")
        if (CHANNEL_DELETED_PRS or DELETED_PRS_DISCORD_WEBHOOK_URL) and not deleted_channel_id and not deleted_webhook_url:
            warnings.append("Deleted PR route has no active destination after conflict guards.")
        return warnings

    def get_all_route_warnings(self) -> list[str]:
        """Return all Discord route warnings for startup logs and route-check command."""
        return get_route_conflict_warnings() + self.get_pr_route_self_check_warnings()

    async def build_route_health_summary(self) -> str:
        """Return a compact route health summary for status commands."""
        lines: list[str] = []
        for label, channel_id, webhook_url in get_route_rows():
            if channel_id:
                channel = await self.get_channel_safe(channel_id)
                channel_text = f"ok {format_channel_mention(channel_id)}" if channel else f"missing `{channel_id}`"
            else:
                channel_text = "not configured"
            webhook_text = f"webhook {format_webhook_route_text(webhook_url)}" if webhook_url else "webhook none"
            lines.append(f"{label}: {channel_text}; {webhook_text}")

        warnings = self.get_all_route_warnings()
        if warnings:
            lines.append("Warnings: " + "; ".join(warnings[:3]))
        else:
            lines.append("Warnings: none")
        return trim_embed_value("\n".join(lines), 1024)
    
    async def close(self):
        """Cleanup when bot shuts down."""
        if self.discovery_task.is_running():
            self.discovery_task.cancel()
        if self.sqlite_checkpoint_task.is_running():
            self.sqlite_checkpoint_task.cancel()
        if self.signature_alert_task.is_running():
            self.signature_alert_task.cancel()
        if self.signature_refresh_task and not self.signature_refresh_task.done():
            self.signature_refresh_task.cancel()
            try:
                await self.signature_refresh_task
            except asyncio.CancelledError:
                pass
        if self.startup_catchup_task and not self.startup_catchup_task.done():
            self.startup_catchup_task.cancel()
            try:
                await self.startup_catchup_task
            except asyncio.CancelledError:
                pass
        await self.translation.close()
        await super().close()
    
    async def on_ready(self):
        """Called when bot is fully ready."""
        _log_print(f"[BOT] Ready! Connected to {len(self.guilds)} guilds")
        for guild in self.guilds:
            _log_print(f"  - {guild.name} (ID: {guild.id})")
        _log_print(f"[AUTH] {len(AUTHORIZED_USERS)} authorized user(s) configured")

    async def run_startup_catchup(self):
        """Run catch-up in the background after Discord has marked the bot ready."""
        await self.wait_until_ready()
        if not self.monitor:
            return

        _log_print("[CATCHUP] Startup catch-up scheduled in background")
        try:
            await self.run_github_cycle(
                "CATCHUP",
                lambda: self.monitor.run_catchup_scan(self.loop),
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            _log_print(f"[CATCHUP ERROR] Startup catch-up failed: {e}")

    def describe_github_cycle(self) -> str:
        """Return a concise description of the active serialized GitHub cycle."""
        if not GITHUB_SERIALIZE_MONITOR_CYCLES:
            return "GitHub cycle serialization is disabled"
        if not self.github_cycle_lock.locked():
            return "no GitHub cycle is running"

        label = self.github_cycle_label or "GitHub scanner"
        if self.github_cycle_started_at is None:
            return f"{label} is running"

        elapsed = (datetime.now(timezone.utc) - self.github_cycle_started_at).total_seconds()
        return f"{label} has been running for {format_duration_compact(elapsed)}"

    async def run_github_cycle(self, label: str, cycle_func, wait_if_busy: bool = False) -> bool:
        """Run one blocking GitHub monitor cycle without overlapping another cycle."""
        loop = asyncio.get_event_loop()
        if not GITHUB_SERIALIZE_MONITOR_CYCLES:
            await loop.run_in_executor(None, cycle_func)
            return True

        if self.github_cycle_lock.locked():
            if not wait_if_busy:
                _log_print(f"[{label}] Skipping cycle because {self.describe_github_cycle()}")
                return False
            _log_print(f"[{label}] Waiting because {self.describe_github_cycle()}")

        async with self.github_cycle_lock:
            self.github_cycle_label = label
            self.github_cycle_started_at = datetime.now(timezone.utc)
            try:
                await loop.run_in_executor(None, cycle_func)
            finally:
                self.github_cycle_label = ""
                self.github_cycle_started_at = None
        return True

    @staticmethod
    def format_sqlite_checkpoint_result(result: dict[str, Any]) -> str:
        """Return a concise checkpoint summary for logs and Discord commands."""
        return (
            f"mode={result.get('mode')}, "
            f"checkpointed={result.get('checkpointed', 0)}, "
            f"busy={result.get('busy', 0)}, "
            f"errors={result.get('errors', 0)}, "
            f"not_wal={result.get('not_wal', 0)}, "
            f"wal_before={result.get('wal_bytes_before', 0)} bytes, "
            f"wal_after={result.get('wal_bytes_after', 0)} bytes, "
            f"pause_wait={format_duration_compact(result.get('pause_wait_seconds', 0))}, "
            f"elapsed={format_duration_compact(result.get('elapsed_seconds', 0))}"
        )

    async def run_sqlite_checkpoint(self, reason: str = "scheduled") -> dict[str, Any] | None:
        """Run the global SQLite checkpoint in the executor without using GitHub cycle serialization."""
        if not self.monitor:
            return None
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(
            None,
            lambda: self.monitor.checkpoint_all_databases(
                mode=SQLITE_GLOBAL_CHECKPOINT_MODE,
                reason=reason,
            ),
        )
        _log_print(f"[DB CHECKPOINT] Summary: {self.format_sqlite_checkpoint_result(result)}")
        return result
     
    @tasks.loop(seconds=POLL_INTERVAL_SECONDS)
    async def monitor_task(self):
        """Background task to monitor GitHub repos."""
        if self.monitor:
            try:
                await self.run_github_cycle("MONITOR", self.monitor.run_monitor_cycle)
            except Exception as e:
                _log_print(f"[MONITOR ERROR] {e}")
    
    @monitor_task.before_loop
    async def before_monitor_task(self):
        """Wait for bot to be ready before starting monitor."""
        await self.wait_until_ready()
        _log_print(f"[MONITOR] Starting background monitoring (interval: {POLL_INTERVAL_SECONDS}s)")
    
    @monitor_task.after_loop
    async def on_monitor_task_cancel(self):
        """Called when monitor task is cancelled."""
        _log_print("[MONITOR] Background monitoring stopped")

    @tasks.loop(seconds=PR_CHECK_INTERVAL_SECONDS)
    async def pr_monitor_task(self):
        """Background task to monitor GitHub PRs."""
        if self.monitor and PR_MONITORING_ENABLED:
            try:
                await self.run_github_cycle("PR MONITOR", self.monitor.run_pr_monitor_cycle)
            except Exception as e:
                _log_print(f"[PR MONITOR ERROR] {e}")

    @pr_monitor_task.before_loop
    async def before_pr_monitor_task(self):
        """Wait for bot to be ready before starting PR monitor."""
        await self.wait_until_ready()
        _log_print(f"[PR MONITOR] Starting background PR monitoring (interval: {PR_CHECK_INTERVAL_SECONDS}s)")

    @pr_monitor_task.after_loop
    async def on_pr_monitor_task_cancel(self):
        """Called when PR monitor task is cancelled."""
        _log_print("[PR MONITOR] Background PR monitoring stopped")

    @tasks.loop(minutes=1)
    async def discovery_task(self):
        """Run bounded discovery through the existing GitHub cycle scheduler."""
        if not self.monitor or not DISCOVERY_ENABLED or time.monotonic() < self._next_discovery_at:
            return
        try:
            result: dict[str, int] = {}

            def discover():
                result.update(self.monitor.run_discovery_cycle())

            ran = await self.run_github_cycle("DISCOVERY", discover)
            # Retry deferred work each minute, so an hourly schedule cannot
            # repeatedly land in the same website quiet window forever.
            if ran and not result.get("deferred"):
                self._next_discovery_at = time.monotonic() + DISCOVERY_INTERVAL_HOURS * 3600
        except Exception as exc:
            _log_print(f"[DISCOVERY ERROR] {exc}")

    @discovery_task.before_loop
    async def before_discovery_task(self):
        await self.wait_until_ready()
        _log_print(f"[DISCOVERY] Enabled; interval {DISCOVERY_INTERVAL_HOURS}h; keywords: {', '.join(DISCOVERY_KEYWORDS) or 'disabled'}")

    @tasks.loop(seconds=SQLITE_GLOBAL_CHECKPOINT_INTERVAL_SECONDS)
    async def sqlite_checkpoint_task(self):
        """Background task to checkpoint all SQLite databases on a fixed interval."""
        if not self.monitor or not SQLITE_GLOBAL_CHECKPOINT_ENABLED:
            return
        try:
            await self.run_sqlite_checkpoint("scheduled")
        except Exception as e:
            _log_print(f"[DB CHECKPOINT ERROR] {e}")

    @sqlite_checkpoint_task.before_loop
    async def before_sqlite_checkpoint_task(self):
        """Wait for bot readiness before starting SQLite checkpoint maintenance."""
        await self.wait_until_ready()
        _log_print(
            f"[DB CHECKPOINT] Starting global checkpoint maintenance "
            f"(interval: {format_duration_compact(SQLITE_GLOBAL_CHECKPOINT_INTERVAL_SECONDS)}, "
            f"mode: {SQLITE_GLOBAL_CHECKPOINT_MODE})"
        )

    @sqlite_checkpoint_task.after_loop
    async def on_sqlite_checkpoint_task_cancel(self):
        """Called when SQLite checkpoint maintenance is cancelled."""
        _log_print("[DB CHECKPOINT] Global checkpoint maintenance stopped")

    @tasks.loop(seconds=SIG_ALERT_CHECK_INTERVAL_SECONDS)
    async def signature_alert_task(self):
        """Background task to keep checking for newly discovered signatures."""
        if not self.monitor or not SIG_ALERTS_ENABLED:
            return
        if not CHANNEL_SIG_FEED and not SIG_DISCORD_WEBHOOK_URL:
            return

        try:
            await self.run_github_cycle(
                "SIGNATURE ALERTS",
                self.monitor.refresh_game_signatures,
                wait_if_busy=True,
            )
        except Exception as e:
            _log_print(f"[SIG ALERT ERROR] {e}")

    @signature_alert_task.before_loop
    async def before_signature_alert_task(self):
        """Wait for bot readiness before starting signature alert scans."""
        await self.wait_until_ready()
        _log_print(f"[SIG ALERT] Starting signature alert monitor (interval: {SIG_ALERT_CHECK_INTERVAL_SECONDS}s)")

    @signature_alert_task.after_loop
    async def on_signature_alert_task_cancel(self):
        """Called when signature alert monitoring is cancelled."""
        _log_print("[SIG ALERT] Signature alert monitor stopped")

    async def send_monitor_notification(self, repo: str, commit: CommitInfo, files: list[str], stats: dict) -> bool:
        """Send commit notification from the monitor to Discord channels.

        Returns True if the original-feed delivery succeeded (see send_commit_notification).
        """
        # Create notification data
        notification = CommitNotification(
            repo=repo,
            sha=commit.sha,
            message=commit.message,
            author=commit.author,
            url=commit.url,
            files=files,
            stats=stats,
            commit_type=commit.commit_type.value,
            timestamp=commit.date,
            author_login=commit.author_login,
        )
        
        # Send to both original and English channels (with translation if needed)
        return await self.send_commit_notification(notification)
    
    async def get_channel_safe(self, channel_id: Optional[int]) -> Optional[discord.TextChannel]:
        """Safely get a channel by ID, with an API fallback when cache is cold."""
        if not channel_id:
            return None

        channel = self.get_channel(channel_id)
        if channel is None:
            try:
                channel = await self.fetch_channel(channel_id)
            except (discord.NotFound, discord.Forbidden, discord.HTTPException) as exc:
                _log_print(f"[WARN] Could not fetch channel {channel_id}: {exc}")
                return None

        if channel and isinstance(channel, discord.TextChannel):
            return channel

        _log_print(f"[WARN] Channel {channel_id} is not a text channel")
        return None

    async def send_embed_to_webhook(self, webhook_url: str, embed: discord.Embed, label: str) -> bool:
        """Send one embed payload to a Discord webhook URL."""
        if not webhook_url:
            return False

        try:
            session = await self.translation._get_session()
            payload = {"embeds": [embed.to_dict()]}

            async with session.post(
                webhook_url,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=DISCORD_WEBHOOK_TIMEOUT_SECONDS)
            ) as response:
                if response.status in (200, 204):
                    return True

                response_text = (await response.text()).strip().replace("\n", " ")[:500]
                detail = f": {response_text}" if response_text else ""
                _log_print(f"[WARN] {label} returned status {response.status}{detail}")
                return False
        except Exception as exc:
            _log_print(f"[WARN] Failed to send {label}: {exc}")
            return False

    async def send_to_channel_with_retry(self, channel: discord.TextChannel, embed: discord.Embed, label: str, max_retries: int = 2) -> bool:
        """Send embed to a channel with retry logic. Returns True if successful."""
        for attempt in range(1, max_retries + 1):
            try:
                await channel.send(embed=embed)
                return True
            except discord.HTTPException as e:
                if e.status == 429:  # Rate limited
                    retry_after = e.retry_after if hasattr(e, 'retry_after') else 1.0
                    _log_print(f"[WARN] Rate limited sending to {label}, waiting {retry_after:.1f}s (attempt {attempt}/{max_retries})")
                    await asyncio.sleep(retry_after)
                else:
                    _log_print(f"[WARN] HTTP error sending to {label}: {e.status} - {e.text}")
                    if attempt < max_retries:
                        await asyncio.sleep(1.0)
            except Exception as e:
                _log_print(f"[WARN] Error sending to {label}: {e}")
                if attempt < max_retries:
                    await asyncio.sleep(1.0)

        return False
    
    def create_commit_embed(self, commit: CommitNotification, is_translated: bool = False, original_lang: str = "") -> discord.Embed:
        """Create Discord embed for commit notification."""
        # Parse repo name
        repo_parts = commit.repo.split("/")
        username = repo_parts[0] if len(repo_parts) > 0 else "Unknown"
        project = repo_parts[1] if len(repo_parts) > 1 else commit.repo
        
        # Get color based on commit type
        color = COLORS.get(f"commit_{commit.commit_type}", COLORS["commit_normal"])
        
        # Emojis for commit types
        emojis = {
            "normal": "📝",
            "new_repo": "🆕",
            "delete": "🗑️",
            "rollback": "↩️",
            "update": "🔄",
        }
        emoji = emojis.get(commit.commit_type, "📝")
        
        # Title with translation indicator
        title = f"{emoji} {project}"
        if is_translated and original_lang and original_lang != "en":
            title = f"{emoji} {project} (translated from {original_lang.upper()})"
        
        embed = discord.Embed(
            title=title,
            description=commit.message[:500] if commit.message else "No message",
            url=commit.url,
            color=color,
            timestamp=datetime.fromisoformat(commit.timestamp.replace('Z', '+00:00')) if commit.timestamp else datetime.now(timezone.utc)
        )
        
        # Add fields
        embed.add_field(name="👤 User", value=f"[{username}](https://github.com/{username})", inline=True)
        embed.add_field(name="📁 Project", value=f"[{project}](https://github.com/{commit.repo})", inline=True)
        embed.add_field(name="🔖 Commit", value=f"[`{commit.sha}`]({commit.url})", inline=True)
        
        # Files changed
        if commit.files:
            files_text = "\n".join([f"`{f}`" for f in commit.files[:5]])
            if len(commit.files) > 5:
                files_text += f"\n... and {len(commit.files) - 5} more files"
            embed.add_field(name=f"📂 Files ({len(commit.files)})", value=files_text[:1000], inline=False)
        
        # Stats
        if commit.stats:
            stats_text = f"+{commit.stats.get('additions', 0)} / -{commit.stats.get('deletions', 0)} / ~{commit.stats.get('changes', 0)}"
            embed.add_field(name="📊 Stats", value=f"`{stats_text}`", inline=True)
        
        # Download link
        zip_url = f"https://github.com/{commit.repo}/archive/{commit.sha}.zip"
        embed.add_field(name="📦 Download", value=f"[ZIP]({zip_url})", inline=True)
        
        embed.set_footer(text=f"{SCANNER_NAME} • {commit.repo}")
        return embed
    
    def create_pr_embed(self, pr: PRNotification, is_translated: bool = False, original_lang: str = "") -> discord.Embed:
        """Create Discord embed for PR notification."""
        # Parse repo name
        repo_parts = pr.repo.split("/")
        username = repo_parts[0] if len(repo_parts) > 0 else "Unknown"
        project = repo_parts[1] if len(repo_parts) > 1 else pr.repo
        
        # Get color and emoji based on PR status
        color = COLORS.get(f"pr_{pr.pr_status}", COLORS["pr_new"])
        emojis = {
            "new": "🆕",
            "merged": "✅",
            "rejected": "❌",
            "updated": "📝",
            "open": "🔄",
            "deleted": "🗑️",
        }
        emoji = emojis.get(pr.pr_status, "🆕")
        
        # Status descriptions
        descriptions = {
            "new": f"New pull request opened by **{pr.author}**",
            "merged": f"✅ **Pull request merged!** by **{pr.author}**",
            "rejected": f"❌ **Pull request closed** by **{pr.author}**",
            "updated": f"📝 **Pull request updated** by **{pr.author}**",
            "open": f"🔄 **Pull request reopened** by **{pr.author}**",
            "deleted": f"🗑️ **Pull request deleted or no longer visible** by **{pr.author}**",
        }
        description = descriptions.get(pr.pr_status, descriptions["new"])
        
        # Title with translation indicator
        title = f"{emoji} PR #{pr.number}: {pr.title[:50]}"
        if is_translated and original_lang and original_lang != "en":
            title = f"{emoji} PR #{pr.number}: {pr.title[:50]} (from {original_lang.upper()})"
        
        embed = discord.Embed(
            title=title,
            description=description,
            url=pr.url,
            color=color,
            timestamp=datetime.fromisoformat(pr.timestamp.replace('Z', '+00:00')) if pr.timestamp else datetime.now(timezone.utc)
        )
        
        # Add fields
        embed.add_field(name="📁 Repository", value=f"[{project}](https://github.com/{pr.repo})", inline=True)
        embed.add_field(name="👤 Author", value=f"[{pr.author}](https://github.com/{pr.author})", inline=True)
        embed.add_field(name="🔢 PR #", value=f"#{pr.number}", inline=True)
        
        # Body (truncated)
        if pr.body:
            body = pr.body[:300] + "..." if len(pr.body) > 300 else pr.body
            embed.add_field(name="💬 Description", value=body, inline=False)
        
        # Comments and status
        embed.add_field(name="💭 Comments", value=str(pr.comments_count), inline=True)
        status_text = "Merged" if pr.merged else pr.state.capitalize()
        embed.add_field(name="📊 Status", value=status_text, inline=True)
        
        embed.set_footer(text=f"{PR_FEED_NAME} • {pr.repo}")
        return embed

    def get_pr_delivery_route(self, pr_status: str) -> tuple[Optional[int], str, str, str]:
        """Return the channel/webhook pair for a PR status."""
        status = (pr_status or "").lower()
        if status == "merged" and (CHANNEL_PR_MERGES or PR_MERGES_DISCORD_WEBHOOK_URL):
            return CHANNEL_PR_MERGES, PR_MERGES_DISCORD_WEBHOOK_URL, "#pr-merges", "PR merge webhook"
        if status == "deleted":
            route_channel_id = None if DELETED_PRS_CHANNEL_CONFLICTS_PR_FEED else CHANNEL_DELETED_PRS
            route_webhook_url = "" if DELETED_PRS_WEBHOOK_CONFLICTS_PR_FEED else DELETED_PRS_DISCORD_WEBHOOK_URL
            return route_channel_id, route_webhook_url, "#deleted-prs", "deleted PR webhook"
        return CHANNEL_PR_FEED, PR_DISCORD_WEBHOOK_URL, "#pr-feed", "PR webhook"

    @staticmethod
    def get_added_user_source_label(source_type: str) -> str:
        """Return a readable source label for user-discovery notifications."""
        labels = {
            "commit": "commit",
            "pr_new": "new PR",
            "pr_merged": "merged PR",
            "pr_rejected": "closed PR",
            "pr_open": "reopened PR",
            "pr_deleted": "deleted PR",
            "pr_updated": "updated PR",
        }
        return labels.get(source_type, source_type.replace("_", " ") or "activity")

    def create_added_user_embed(self, notification: AddedUserNotification) -> discord.Embed:
        """Create Discord embed for a newly discovered GitHub user."""
        source_label = self.get_added_user_source_label(notification.source_type)
        timestamp = (
            datetime.fromisoformat(notification.timestamp.replace("Z", "+00:00"))
            if notification.timestamp
            else datetime.now(timezone.utc)
        )

        embed = discord.Embed(
            title=f"Added user: {notification.username}",
            description=notification.reason,
            url=f"https://github.com/{notification.username}",
            color=COLORS["added_user"],
            timestamp=timestamp,
        )
        embed.add_field(
            name="GitHub",
            value=f"[{notification.username}](https://github.com/{notification.username})",
            inline=True,
        )
        embed.add_field(
            name="Repository",
            value=f"[{notification.repo}](https://github.com/{notification.repo})",
            inline=True,
        )
        source_value = notification.source_ref
        if notification.source_url:
            source_value = f"[{notification.source_ref}]({notification.source_url})"
        embed.add_field(name="Source", value=f"{source_label}: {source_value}", inline=False)
        embed.set_footer(text=f"{SCANNER_NAME} • added user")
        return embed

    def create_signature_embed(self, notification: SignatureNotification) -> discord.Embed:
        """Create Discord embed for a newly discovered game signature."""
        timestamp = (
            datetime.fromisoformat(notification.timestamp.replace("Z", "+00:00"))
            if notification.timestamp
            else datetime.now(timezone.utc)
        )
        repo_url = f"https://github.com/{notification.repo}" if notification.repo else ""
        alias = notification.signature_name or Path(notification.file_path).stem or "Unknown"
        source_url = notification.source_url or repo_url

        embed = discord.Embed(
            title=f"New signature discovered: {alias[:80]}",
            description="A new unique game signature was added to the signature database.",
            url=source_url or None,
            color=COLORS["sig_new"],
            timestamp=timestamp,
        )
        signature_text = trim_embed_value(notification.signature_text, 860)
        embed.add_field(name="Signature", value=f"```text\n{signature_text}\n```", inline=False)
        embed.add_field(
            name="Repository",
            value=f"[{notification.repo}]({repo_url})" if repo_url else notification.repo,
            inline=True,
        )
        embed.add_field(name="AKA", value=trim_embed_value(alias, 200), inline=True)
        embed.add_field(name="Source Field", value=trim_embed_value(notification.signature_field, 200), inline=True)
        if notification.source_url:
            source_label = notification.file_path
            if notification.line_number:
                source_label = f"{source_label}:{notification.line_number}"
            embed.add_field(
                name="Source",
                value=f"[{trim_embed_value(source_label, 240)}]({notification.source_url})",
                inline=False,
            )
        else:
            embed.add_field(name="Source", value=trim_embed_value(notification.file_path, 300), inline=False)
        if notification.context:
            embed.add_field(name="Context", value=f"```csharp\n{trim_embed_value(notification.context, 850)}\n```", inline=False)
        embed.add_field(name="Signature Key", value=f"`{notification.sig_key[:16]}`", inline=True)
        embed.set_footer(text=f"{SCANNER_NAME} - signature alert")
        return embed

    async def send_signature_notification(self, notification: SignatureNotification) -> bool:
        """Send a newly discovered signature to the signature alert route."""
        if not SIG_ALERTS_ENABLED or (not CHANNEL_SIG_FEED and not SIG_DISCORD_WEBHOOK_URL):
            return False

        async with self.signature_alert_lock:
            channel = await self.get_channel_safe(CHANNEL_SIG_FEED)
            embed = self.create_signature_embed(notification)
            sent_to_channel = False

            if channel:
                sent_to_channel = await self.send_to_channel_with_retry(
                    channel, embed, "#signature-alerts", max_retries=2
                )
                if sent_to_channel:
                    _log_print(f"[DISCORD] Sent signature alert to #signature-alerts: {notification.repo}")

            if not sent_to_channel and SIG_DISCORD_WEBHOOK_URL:
                sent_via_webhook = await self.send_embed_to_webhook(
                    SIG_DISCORD_WEBHOOK_URL,
                    embed,
                    "signature webhook",
                )
                if sent_via_webhook:
                    _log_print(f"[DISCORD] Sent signature alert via webhook: {notification.repo}")
                    if SIG_ALERT_POST_DELAY_SECONDS > 0:
                        await asyncio.sleep(SIG_ALERT_POST_DELAY_SECONDS)
                    return True
                return False

            if sent_to_channel and SIG_ALERT_POST_DELAY_SECONDS > 0:
                await asyncio.sleep(SIG_ALERT_POST_DELAY_SECONDS)
            return sent_to_channel

    async def send_added_user_notification(self, notification: AddedUserNotification) -> bool:
        """Send a newly discovered GitHub user to the added-user route."""
        if not CHANNEL_ADDED_USER and not ADDED_USER_DISCORD_WEBHOOK_URL:
            return False

        channel = await self.get_channel_safe(CHANNEL_ADDED_USER)
        embed = self.create_added_user_embed(notification)
        sent_to_channel = False

        if channel:
            sent_to_channel = await self.send_to_channel_with_retry(
                channel, embed, "#added-user", max_retries=2
            )
            if sent_to_channel:
                _log_print(f"[DISCORD] Sent added user to #added-user: {notification.username}")

        if not sent_to_channel and ADDED_USER_DISCORD_WEBHOOK_URL:
            sent_via_webhook = await self.send_embed_to_webhook(
                ADDED_USER_DISCORD_WEBHOOK_URL,
                embed,
                "added user webhook",
            )
            if sent_via_webhook:
                _log_print(f"[DISCORD] Sent added user via webhook: {notification.username}")
                return True
            return False

        return sent_to_channel

    async def maybe_send_added_user_notification(
        self,
        username: str,
        source_type: str,
        source_repo: str,
        source_ref: str,
        source_url: str,
        reason: str,
    ) -> None:
        """Notify once when normal monitoring discovers a GitHub user."""
        if not self.monitor or not (CHANNEL_ADDED_USER or ADDED_USER_DISCORD_WEBHOOK_URL):
            return

        is_new, normalized_username = self.monitor.record_discovered_user_if_new(
            username,
            source_type,
            source_repo,
            source_ref,
            source_url,
        )
        if not is_new:
            return

        notification = AddedUserNotification(
            username=normalized_username,
            source_type=source_type,
            repo=source_repo,
            source_ref=source_ref,
            source_url=source_url,
            reason=reason,
            timestamp=datetime.now(timezone.utc).isoformat(),
        )
        await self.send_added_user_notification(notification)
    
    async def send_commit_notification(self, commit: CommitNotification) -> bool:
        """Send commit notification to the original feed and translated channel.

        Priority: Bot channels first, webhook as fallback only if bot fails.

        Returns True if the commit reached the original feed (bot channel or webhook
        fallback), False otherwise so callers can leave it unrecorded for retry.
        Failure of the optional translated copy does NOT flip the result to False
        (that would re-notify the original feed forever).
        """
        # Get channels
        orig_channel = await self.get_channel_safe(CHANNEL_DEV_FEED)
        en_channel = await self.get_channel_safe(CHANNEL_EN_DEV)

        if not orig_channel and not en_channel and not DISCORD_WEBHOOK_URL:
            _log_print("[ERROR] No valid channels or commit webhook configured for commit notification")
            return False

        # Detect language
        detected_lang = await self.translation.detect_language(commit.message)
        needs_translation = detected_lang != "en"

        # Send to original feed - BOT FIRST, webhook only as fallback
        embed_orig = self.create_commit_embed(commit, is_translated=False)
        sent_to_orig = False
        sent_via_webhook = False

        if orig_channel:
            sent_to_orig = await self.send_to_channel_with_retry(
                orig_channel, embed_orig, "#dev-feed", max_retries=2
            )
            if sent_to_orig:
                _log_print(f"[DISCORD] Sent commit to #dev-feed: {commit.repo} @ {commit.sha[:7]}")

        # Fallback to webhook only if bot channel failed or not configured
        if not sent_to_orig and DISCORD_WEBHOOK_URL:
            sent_via_webhook = await self.send_embed_to_webhook(
                DISCORD_WEBHOOK_URL,
                embed_orig,
                "commit webhook",
            )
            if sent_via_webhook:
                _log_print(f"[DISCORD] Sent commit via webhook (fallback): {commit.repo} @ {commit.sha[:7]}")

        await self.maybe_send_added_user_notification(
            username=commit.author_login,
            source_type="commit",
            source_repo=commit.repo,
            source_ref=commit.sha[:7],
            source_url=commit.url,
            reason="New GitHub user detected from monitored commit activity.",
        )

        # Send to English channel ONLY if translation is needed - BOT ONLY (no webhook for translations)
        if en_channel and needs_translation and TRANSLATION_ENABLED:
            # Translate the message
            translated_msg, _ = await self.translation.translate(
                commit.message, target_lang="en", source_lang=detected_lang
            )
            if translated_msg is None:
                # Original delivery determines completion; never replay it for an optional copy.
                return sent_to_orig or sent_via_webhook

            # Create translated commit
            translated_commit = CommitNotification(
                repo=commit.repo,
                sha=commit.sha,
                message=translated_msg,
                author=commit.author,
                url=commit.url,
                files=commit.files,
                stats=commit.stats,
                commit_type=commit.commit_type,
                timestamp=commit.timestamp,
                author_login=commit.author_login,
            )

            embed_en = self.create_commit_embed(translated_commit, is_translated=True, original_lang=detected_lang)
            sent_to_en = await self.send_to_channel_with_retry(
                en_channel, embed_en, "#en-dev", max_retries=2
            )
            if sent_to_en:
                _log_print(f"[DISCORD] Sent translated commit to #en-dev: {commit.repo} @ {commit.sha[:7]} (from {detected_lang})")
        elif en_channel and needs_translation and not TRANSLATION_ENABLED:
            _log_print(f"[DISCORD] Skipped #en-dev for {commit.repo}: translation needed but disabled")

        # Delivery to the original feed (bot channel or webhook fallback) determines
        # whether the commit is recorded as sent; the translated copy is best-effort.
        return sent_to_orig or sent_via_webhook

    async def send_pr_notification(self, pr: PRNotification) -> bool:
        """Send PR notification to the original feed and translated channel.

        Priority: Bot channels first, webhook as fallback only if bot fails.
        """
        route_channel_id, route_webhook_url, route_label, route_webhook_label = self.get_pr_delivery_route(pr.pr_status)

        # Get channels
        orig_channel = await self.get_channel_safe(route_channel_id)
        en_channel = await self.get_channel_safe(CHANNEL_EN_PR)

        if not orig_channel and not route_webhook_url:
            _log_print(f"[ERROR] No valid Discord route configured for {route_label} PR notification")
            return False

        # Combine title and body for language detection
        text_to_check = f"{pr.title} {pr.body or ''}"
        detected_lang = await self.translation.detect_language(text_to_check)
        needs_translation = detected_lang != "en"

        # Send to original feed - BOT FIRST, webhook only as fallback
        embed_orig = self.create_pr_embed(pr, is_translated=False)
        sent_to_orig = False
        sent_via_webhook = False

        if orig_channel:
            sent_to_orig = await self.send_to_channel_with_retry(
                orig_channel, embed_orig, route_label, max_retries=2
            )
            if sent_to_orig:
                _log_print(
                    f"[DISCORD] Sent PR to {route_label} via channel {orig_channel.id}: "
                    f"{pr.repo} PR#{pr.number} ({pr.pr_status})"
                )

        # Fallback to webhook only if bot channel failed or not configured
        if not sent_to_orig and route_webhook_url:
            sent_via_webhook = await self.send_embed_to_webhook(
                route_webhook_url,
                embed_orig,
                route_webhook_label,
            )
            if sent_via_webhook:
                _log_print(
                    f"[DISCORD] Sent PR to {route_label} via webhook {format_webhook_log(route_webhook_url)} "
                    f"(fallback): {pr.repo} PR#{pr.number} ({pr.pr_status})"
                )

        delivery_ok = sent_to_orig or sent_via_webhook
        if not delivery_ok:
            _log_print(
                f"[DISCORD] Failed PR delivery to {route_label}"
                f"{' or ' + route_webhook_label if route_webhook_url else ''}: "
                f"{pr.repo} PR#{pr.number} ({pr.pr_status})"
            )
            return False

        await self.maybe_send_added_user_notification(
            username=pr.author,
            source_type=f"pr_{pr.pr_status}",
            source_repo=pr.repo,
            source_ref=f"PR #{pr.number}",
            source_url=pr.url,
            reason="New GitHub user detected from monitored PR activity.",
        )

        # Send to English channel ONLY if translation is needed - BOT ONLY (no webhook for translations)
        if en_channel and needs_translation and TRANSLATION_ENABLED:
            # Translate title and body
            translated_title, _ = await self.translation.translate(
                pr.title, target_lang="en", source_lang=detected_lang
            )
            if translated_title is None:
                return True  # The original PR was already delivered successfully.
            translated_body = ""
            if pr.body:
                translated_body, _ = await self.translation.translate(
                    pr.body, target_lang="en", source_lang=detected_lang
                )
                if translated_body is None:
                    return True  # Skip the whole English copy instead of posting a partial translation.

            # Create translated PR
            translated_pr = PRNotification(
                repo=pr.repo,
                number=pr.number,
                title=translated_title,
                author=pr.author,
                state=pr.state,
                merged=pr.merged,
                url=pr.url,
                body=translated_body,
                comments_count=pr.comments_count,
                pr_status=pr.pr_status,
                timestamp=pr.timestamp
            )

            embed_en = self.create_pr_embed(translated_pr, is_translated=True, original_lang=detected_lang)
            sent_to_en = await self.send_to_channel_with_retry(
                en_channel, embed_en, "#en-pr", max_retries=2
            )
            if sent_to_en:
                _log_print(f"[DISCORD] Sent translated PR to #en-pr: {pr.repo} PR#{pr.number} (from {detected_lang})")
        elif en_channel and needs_translation and not TRANSLATION_ENABLED:
            _log_print(f"[DISCORD] Skipped #en-pr for {pr.repo} PR#{pr.number}: translation needed but disabled")

        return True

    async def send_pr_route_test(self, pr_status: str, requested_by_id: int) -> tuple[bool, str]:
        """Send a fake PR notification through the real PR route resolver."""
        status_aliases = {
            "new": "new",
            "open": "open",
            "opened": "new",
            "updated": "updated",
            "update": "updated",
            "merged": "merged",
            "merge": "merged",
            "rejected": "rejected",
            "closed": "rejected",
            "deleted": "deleted",
            "delete": "deleted",
        }
        status = status_aliases.get(str(pr_status or "").strip().lower())
        if not status:
            return False, "Unknown PR status. Use `new`, `updated`, `open`, `merged`, `rejected`, or `deleted`."

        route_channel_id, route_webhook_url, route_label, route_webhook_label = self.get_pr_delivery_route(status)
        channel = await self.get_channel_safe(route_channel_id)
        if not channel and not route_webhook_url:
            return False, f"No active destination is configured for `{status}` PR route `{route_label}`."

        now = datetime.now(timezone.utc).isoformat()
        state = "open" if status in ("new", "updated", "open") else "closed"
        if status == "deleted":
            state = "deleted"
        notification = PRNotification(
            repo="example-owner/route-test",
            number=0,
            title=f"Route test for {status} PR delivery",
            author="example-owner",
            state=state,
            merged=status == "merged",
            url="https://example.invalid/route-test",
            body=f"Route test requested by Discord user {requested_by_id}. This is not GitHub activity.",
            comments_count=0,
            pr_status=status,
            timestamp=now,
        )
        embed = self.create_pr_embed(notification, is_translated=False)
        embed.title = f"[ROUTE TEST] {embed.title}"
        embed.add_field(
            name="Route Test",
            value=f"Requested by `{requested_by_id}`; status `{status}` resolved to `{route_label}`.",
            inline=False,
        )

        if channel:
            sent_to_channel = await self.send_to_channel_with_retry(channel, embed, route_label, max_retries=2)
            if sent_to_channel:
                _log_print(
                    f"[DISCORD] Sent PR route test to {route_label} via channel {channel.id}: "
                    f"status={status}"
                )
                return True, f"Route test for `{status}` delivered to {route_label} via channel {format_channel_mention(channel.id)}."

        if route_webhook_url:
            sent_via_webhook = await self.send_embed_to_webhook(route_webhook_url, embed, route_webhook_label)
            if sent_via_webhook:
                _log_print(
                    f"[DISCORD] Sent PR route test to {route_label} via webhook "
                    f"{format_webhook_log(route_webhook_url)}: status={status}"
                )
                return True, (
                    f"Route test for `{status}` delivered to {route_label} via webhook "
                    f"{format_webhook_route_text(route_webhook_url)}."
                )

        return False, f"Route test for `{status}` failed for route `{route_label}`."


# Create bot instance
bot = RepoMonitorBot()


def is_authorized(user_id: int) -> bool:
    """Check if user is authorized to use bot commands.

    Fails CLOSED when no users are configured, unless ALLOW_UNCONFIGURED_AUTH is set.
    """
    if not AUTHORIZED_USERS:
        return ALLOW_UNCONFIGURED_AUTH
    return user_id in AUTHORIZED_USERS


async def fetch_top_developers(session: aiohttp.ClientSession) -> list[dict]:
    """Fetch top 20 most active developers from GitHub."""
    repos = bot.monitor.load_repos() if bot.monitor else []

    # Calculate developer stats
    developer_stats = {}
    thirty_days_ago = (datetime.now(timezone.utc) - __import__('datetime').timedelta(days=30)).isoformat()
    
    for repo in repos[:50]:  # Limit to avoid rate limits
        try:
            # Get commits from last 30 days
            url = f"https://api.github.com/repos/{repo}/commits"
            params = {"since": thirty_days_ago, "per_page": 100}
            
            async with session.get(url, params=params, timeout=30) as resp:
                if resp.status == 200:
                    commits = await resp.json()
                    for commit in commits:
                        author = commit.get("author", {})
                        if author:
                            username = author.get("login", "Unknown")
                            if username not in developer_stats:
                                developer_stats[username] = {
                                    "username": username,
                                    "avatar_url": author.get("avatar_url", ""),
                                    "commits": 0,
                                    "repos": set(),
                                    "profile_url": f"https://github.com/{username}",
                                }
                            developer_stats[username]["commits"] += 1
                            developer_stats[username]["repos"].add(repo)
        except Exception as e:
            _log_print(f"[TOP DEVS] Error fetching {repo}: {e}")
            continue
    
    # Sort by commit count
    sorted_devs = sorted(developer_stats.values(), key=lambda x: x["commits"], reverse=True)
    
    # Convert sets to lists for JSON serialization
    for dev in sorted_devs:
        dev["repos"] = list(dev["repos"])
    
    return sorted_devs[:20]


async def create_top_developers_embed(developers: list[dict], page: int = 0) -> discord.Embed:
    """Create embed for top developers page."""
    items_per_page = 5
    start = page * items_per_page
    end = start + items_per_page
    page_devs = developers[start:end]
    total_pages = (len(developers) - 1) // items_per_page + 1
    
    embed = discord.Embed(
        title="🏆 Top Active Developers (30 Days)",
        description=f"Most active contributors to {SCANNER_NAME}",
        color=0xFFD700,  # Gold
    )
    
    for i, dev in enumerate(page_devs, start=start + 1):
        repo_count = len(dev["repos"])
        repo_links = "\n".join([
            f"• [{r.split('/')[1]}](https://github.com/{r}/archive/refs/heads/main.zip)"
            for r in dev["repos"][:5]  # Show up to 5 repos
        ])
        if len(dev["repos"]) > 5:
            repo_links += f"\n... and {len(dev['repos']) - 5} more"
        
        value = (
            f"**Commits:** {dev['commits']}\n"
            f"**Plugins:** {repo_count}\n"
            f"**Repos with download links:**\n{repo_links}"
        )
        
        embed.add_field(
            name=f"#{i} [{dev['username']}]({dev['profile_url']})",
            value=value,
            inline=False
        )
    
    embed.set_footer(text=f"Page {page + 1}/{total_pages} • Use ⬅️ ➡️ to navigate")
    return embed


@bot.command(name="top")
async def top_command(ctx):
    """Show top 20 most active developers with pagination. Authorized users only."""
    # Check authorization
    if not is_authorized(ctx.author.id):
        return  # Silently ignore unauthorized users
    
    async with ctx.typing():
        session = await bot.translation._get_session()
        
        try:
            # Fetch developer data
            developers = await fetch_top_developers(session)
            
            if not developers:
                await ctx.send("❌ No developer data available.")
                return
            
            # Delete user command message
            try:
                await ctx.message.delete()
            except discord.errors.NotFound:
                pass
            
            # Create and send embed
            embed = await create_top_developers_embed(developers, page=0)
            bot_message = await ctx.send(embed=embed)
            
            # Add pagination reactions if more than one page
            total_pages = (len(developers) - 1) // 5 + 1
            if total_pages > 1:
                await bot_message.add_reaction("⬅️")
                await bot_message.add_reaction("➡️")
                
                # Store page data
                top_developers_pages[bot_message.id] = (0, developers)
                
                # Auto-remove reactions after 5 minutes
                await asyncio.sleep(300)
                try:
                    await bot_message.clear_reactions()
                except discord.errors.NotFound:
                    pass
                finally:
                    # Drop the page state so the dict doesn't grow without bound (review #13)
                    top_developers_pages.pop(bot_message.id, None)
                    
        except Exception as e:
            _log_print(f"[TOP COMMAND ERROR] {e}")
            await ctx.send(f"❌ Error fetching developer data: {e}")


@bot.command(name="lbstats")
async def lbstats_command(ctx):
    """Show bot statistics. Authorized users only."""
    # Check authorization
    if not is_authorized(ctx.author.id):
        return  # Silently ignore unauthorized users
    
    # Delete user command message
    try:
        await ctx.message.delete()
    except discord.errors.NotFound:
        pass
    
    uptime = datetime.now(timezone.utc) - bot.start_time
    embed = discord.Embed(
        title="📊 Bot Statistics",
        color=0x00BFFF
    )
    embed.add_field(name="Uptime", value=str(uptime).split('.')[0], inline=True)
    embed.add_field(name="Translation Provider", value=TRANSLATION_PROVIDER, inline=True)
    embed.add_field(name="Translation Enabled", value="✅" if TRANSLATION_ENABLED else "❌", inline=True)
    embed.add_field(name="Authorized Users", value=str(len(AUTHORIZED_USERS)), inline=True)
    embed.add_field(name="Route Health", value=await bot.build_route_health_summary(), inline=False)
    await ctx.send(embed=embed)


@bot.command(name="lb")
async def lb_command(ctx, category: str = "devs", days: int = 30):
    """Show leaderboards. Usage: !lb [devs|repos|lines|commits|prs] [days]
    
    Categories:
    - devs: Top developers by commit count
    - repos: Most active repositories
    - lines: Top contributors by lines changed
    - commits: Biggest individual commits
    - prs: PR statistics (requesters/mergers)
    """
    if not is_authorized(ctx.author.id):
        return
    
    if not bot.monitor:
        await ctx.send("❌ Monitor not initialized. Check GITHUB_TOKEN.")
        return
    
    async with ctx.typing():
        try:
            embed = discord.Embed(color=0x00BFFF)
            
            if category == "devs":
                devs = bot.monitor.get_top_developers(days=days, limit=10)
                embed.title = f"🏆 Top Developers (Last {days} Days)"
                embed.description = "By commit count"
                for i, dev in enumerate(devs, 1):
                    value = f"**{dev['commits']}** commits | **{dev['additions']}+{dev['deletions']}-** lines | **{dev['repos']}** repos"
                    embed.add_field(name=f"#{i} {dev['author']}", value=value, inline=False)
            
            elif category == "repos":
                repos = bot.monitor.get_most_active_repos(days=days, limit=10)
                embed.title = f"📁 Most Active Repos (Last {days} Days)"
                embed.description = "By commit activity"
                for i, repo in enumerate(repos, 1):
                    repo_name = repo['repo_full_name'].split('/')[-1]
                    value = f"**{repo['commits']}** commits | **{repo['contributors']}** contributors"
                    embed.add_field(name=f"#{i} {repo_name}", value=value, inline=False)
            
            elif category == "lines":
                devs = bot.monitor.get_top_contributors_by_lines(days=days, limit=10)
                embed.title = f"✏️ Top Contributors by Lines (Last {days} Days)"
                embed.description = "Additions + Deletions"
                for i, dev in enumerate(devs, 1):
                    value = f"**{dev['total_lines']:,}** total lines | **{dev['additions']:,}+** / **{dev['deletions']:,}-** | **{dev['commits']}** commits"
                    embed.add_field(name=f"#{i} {dev['author']}", value=value, inline=False)
            
            elif category == "commits":
                commits = bot.monitor.get_biggest_commits(days=days, limit=10)
                embed.title = f"💪 Biggest Commits (Last {days} Days)"
                embed.description = "By total changes (additions + deletions)"
                for i, commit in enumerate(commits, 1):
                    repo_name = commit['repo_full_name'].split('/')[-1]
                    value = f"**{commit['total_changes']:,}** changes | **{commit['files_changed']}** files | [{commit['commit_sha'][:7]}](https://github.com/{commit['repo_full_name']}/commit/{commit['commit_sha']})"
                    embed.add_field(name=f"#{i} {commit['author']} ({repo_name})", value=value, inline=False)
            
            elif category == "prs":
                pr_stats = bot.monitor.get_pr_stats(days=days)
                embed.title = f"🔀 PR Statistics (Last {days} Days)"
                
                # PR state counts
                state_text = " | ".join([f"{state}: {count}" for state, count in pr_stats['state_counts'].items()])
                if state_text:
                    embed.add_field(name="📊 PR States", value=state_text, inline=False)
                
                # Top requesters
                if pr_stats['top_requesters']:
                    req_text = "\n".join([f"{author}: {count}" for author, count in pr_stats['top_requesters'][:5]])
                    embed.add_field(name="📝 Top PR Requesters", value=req_text, inline=True)
                
                # Top mergers
                if pr_stats['top_mergers']:
                    merge_text = "\n".join([f"{merger}: {count}" for merger, count in pr_stats['top_mergers'][:5]])
                    embed.add_field(name="✅ Top PR Mergers", value=merge_text, inline=True)
            
            else:
                await ctx.send("❌ Unknown category. Use: devs, repos, lines, commits, prs")
                return
            
            # Delete user command and send embed
            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(embed=embed)
            
        except Exception as e:
            _log_print(f"[LB COMMAND ERROR] {e}")
            await ctx.send(f"❌ Error fetching leaderboard: {e}")


@bot.command(name="lblast10")
async def lblast10_command(ctx):
    """Show the last 10 commits caught by the monitor."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("❌ Monitor not initialized. Check GITHUB_TOKEN.")
        return

    async with ctx.typing():
        try:
            commits = bot.monitor.get_last_commits(limit=10)

            if not commits:
                await ctx.send("❌ No commit history found.")
                return

            embed = discord.Embed(
                title="📝 Last 10 Commits",
                description="Most recent commits caught by the monitor",
                color=0x00BFFF
            )

            for i, commit in enumerate(commits, 1):
                repo_name = commit['repo_full_name'].split('/')[-1] if '/' in commit['repo_full_name'] else commit['repo_full_name']
                sha_short = commit['commit_sha'][:7] if commit['commit_sha'] else '???????'
                author = commit.get('author') or 'Unknown'
                stats_text = ""
                if commit.get('additions') is not None:
                    stats_text = f" | **{commit['additions']}+**/**{commit['deletions']}-** lines"
                value = f"**{author}** in **{repo_name}**{stats_text}\n[`{sha_short}`](https://github.com/{commit['repo_full_name']}/commit/{commit['commit_sha']})"
                embed.add_field(name=f"#{i}", value=value, inline=False)

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(embed=embed)

        except Exception as e:
            _log_print(f"[LBLast10 COMMAND ERROR] {e}")
            await ctx.send(f"❌ Error fetching recent commits: {e}")


@bot.command(name="lbpr")
async def lbpr_command(ctx, page: int = 1):
    """Show PR history. Page 1 = recent, Page 2 = merged, Page 3 = rejected.

    Usage: !lbpr [page]
    - Page 1: Last 10 PRs (default)
    - Page 2: Last 10 merged PRs
    - Page 3: Last 10 rejected/closed PRs
    """
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("❌ Monitor not initialized. Check GITHUB_TOKEN.")
        return

    if page < 1 or page > 3:
        await ctx.send("❌ Invalid page. Use 1 (recent), 2 (merged), or 3 (rejected).")
        return

    async with ctx.typing():
        try:
            # Map page to filter
            state_filter = {1: None, 2: "merged", 3: "rejected"}.get(page)
            prs = bot.monitor.get_recent_prs(state_filter=state_filter, limit=10)

            if not prs:
                page_names = {1: "recent", 2: "merged", 3: "rejected"}
                await ctx.send(f"❌ No {page_names.get(page, 'PR')} history found.")
                return

            titles = {
                1: "🔀 Last 10 PRs",
                2: "✅ Last 10 Merged PRs",
                3: "❌ Last 10 Rejected/Closed PRs"
            }

            embed = discord.Embed(
                title=titles.get(page, "PR History"),
                description=f"Page {page}/3 • Use `!lbpr 2` or `!lbpr 3` for other pages",
                color=0x9B59B6 if page == 1 else (0x00FF00 if page == 2 else 0xFF0000)
            )

            for i, pr in enumerate(prs, 1):
                repo_name = pr['repo_full_name'].split('/')[-1] if '/' in pr['repo_full_name'] else pr['repo_full_name']
                status_emoji = "🔀"
                if pr.get('pr_merged'):
                    status_emoji = "✅"
                elif pr.get('pr_state') == 'closed':
                    status_emoji = "❌"
                elif pr.get('pr_state') == 'open':
                    status_emoji = "🆕"

                title = pr.get('pr_title', 'No Title')[:50]
                author = pr.get('pr_author', 'Unknown')
                pr_num = pr.get('pr_number', '?')

                value = f"{status_emoji} **#{pr_num}** {title} by **{author}** in **{repo_name}**"
                embed.add_field(name=f"#{i}", value=value, inline=False)

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(embed=embed)

        except Exception as e:
            _log_print(f"[LBPR COMMAND ERROR] {e}")
            await ctx.send(f"❌ Error fetching PR history: {e}")


@bot.command(name="lbrepo")
async def lbrepo_command(ctx, page: int = 1):
    """Show recently added repos. Page 1 = last 10, Page 2+ = older repos.

    Usage: !lbrepo [page]
    Each page shows 10 repos ordered by when they were first discovered.
    """
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("❌ Monitor not initialized. Check GITHUB_TOKEN.")
        return

    if page < 1:
        await ctx.send("❌ Page must be 1 or higher.")
        return

    async with ctx.typing():
        try:
            offset = (page - 1) * 10
            repos = bot.monitor.get_recent_repos(limit=10, offset=offset)

            if not repos:
                await ctx.send(f"❌ No repos found on page {page}.")
                return

            embed = discord.Embed(
                title=f"📁 Recently Discovered Repos (Page {page})",
                description=f"Repos ordered by discovery time • Use `!lbrepo {page + 1}` for next page",
                color=0x00FF00
            )

            for i, repo in enumerate(repos, 1 + offset):
                repo_full = repo['repo_full_name']
                repo_name = repo_full.split('/')[-1] if '/' in repo_full else repo_full
                owner = repo_full.split('/')[0] if '/' in repo_full else 'Unknown'

                first_seen = repo.get('first_seen_at', 'Unknown')
                if first_seen and first_seen != 'Unknown':
                    try:
                        dt = datetime.fromisoformat(first_seen.replace('Z', '+00:00'))
                        first_seen = dt.strftime("%Y-%m-%d")
                    except Exception:
                        pass

                last_commit = repo.get('last_commit_author') or 'Unknown'

                value = f"**{repo_name}** by **{owner}**\n🆕 Discovered: {first_seen} | 👤 Last commit: {last_commit}"
                embed.add_field(name=f"#{i}", value=value, inline=False)

            # Count total repos for footer info
            try:
                conn = bot.monitor._get_db()
                cursor = conn.execute("SELECT COUNT(*) FROM repo_state")
                total = cursor.fetchone()[0]
                embed.set_footer(text=f"Total tracked repos: {total}")
            except Exception:
                pass

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(embed=embed)

        except Exception as e:
            _log_print(f"[LBREPO COMMAND ERROR] {e}")
            await ctx.send(f"❌ Error fetching repo history: {e}")


@bot.command(name="lbbackfill")
async def lbbackfill_command(ctx, *args: str):
    """Repull GitHub metadata for stored rows so older exports gain rich fields.

    Usage:
    - !lbbackfill [1-7|YYYY-MM-DD] [all|repo|pr] [limit] [force]
    - !lbbackfill 7 all
    - !lbbackfill 2026-04-28 pr 50 force
    """
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("Ã¢ÂÅ’ Monitor not initialized. Check GITHUB_TOKEN.")
        return

    parsed = parse_lbbackfill_args(args)
    if parsed.get("help"):
        await ctx.send(
            "Usage: `!lbbackfill [1-7|YYYY-MM-DD] [all|repo|pr] [limit] [force]`\n"
            "Examples: `!lbbackfill 7 all`, `!lbbackfill 2026-04-28 pr 50`, "
            "`!lbbackfill 3 repo force`"
        )
        return
    if parsed.get("error"):
        await ctx.send(f"Ã¢ÂÅ’ {parsed['error']}")
        return

    backfill_type = parsed["backfill_type"]
    since = parsed["since"]
    window_label = parsed["window_label"]
    limit = parsed["limit"]
    force = parsed["force"]
    capped_note = " Window or limit capped by configured maximums." if parsed.get("capped") else ""

    async with ctx.typing():
        try:
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(
                None,
                bot.monitor.backfill_review_export_metadata,
                since,
                backfill_type,
                limit,
                force,
            )

            commits = result.get("commits", {})
            prs = result.get("prs", {})
            pause_notes = []
            if commits.get("pause"):
                pause_notes.append(f"commit backfill paused: {commits['pause']}")
            if prs.get("pause"):
                pause_notes.append(f"PR backfill paused: {prs['pause']}")
            pause_text = f" {'; '.join(pause_notes)}." if pause_notes else ""
            force_text = " Force mode refreshed already-filled rows." if force else ""

            message = (
                f"Backfill complete for `{backfill_type}` over {window_label}. "
                f"Commits: {commits.get('updated', 0)}/{commits.get('attempted', 0)} updated, "
                f"{commits.get('failed', 0)} failed. "
                f"PRs: {prs.get('updated', 0)}/{prs.get('attempted', 0)} updated, "
                f"{prs.get('failed', 0)} failed.{capped_note}{force_text}{pause_text}"
            )
            await ctx.send(message)
        except Exception as e:
            _log_print(f"[LBBACKFILL COMMAND ERROR] {e}")
            await ctx.send(f"Ã¢ÂÅ’ Error running backfill: {e}")


async def send_lbexport_response(
    ctx,
    args: tuple[str, ...],
    force_all: bool = False,
    parsed_override: Optional[dict[str, Any]] = None,
):
    """Build and send a bounded lbexport attachment."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("âŒ Monitor not initialized. Check GITHUB_TOKEN.")
        return

    parsed = parsed_override or parse_lbexport_args(tuple(arg for arg in args if arg))
    if parsed.get("help"):
        await ctx.send(
            "Usage: `!lbexport [1-7|YYYY-MM-DD] [all|pr|repo|merges|deleted]`\n"
            "Examples: `!lbexport all`, `!lbexport 1 deleted`, `!lbexport 7 merges`, "
            "`!lbexport 2026-04-28 pr`, `!lbexportall 7`"
        )
        return
    if parsed.get("error"):
        await ctx.send(f"âŒ {parsed['error']}")
        return

    if force_all:
        parsed["export_type"] = "all"

    export_type = parsed["export_type"]
    since = parsed["since"]
    window_label = parsed["window_label"]
    export_label = LBEXPORT_LABELS.get(export_type, export_type)
    export_run_at = datetime.now(timezone.utc).replace(microsecond=0)
    export_run_unix = int(export_run_at.timestamp())
    next_since_command = f"!lbexportsince {export_run_unix} {export_type}"

    async with ctx.typing():
        sent_row_count = 0
        try:
            if export_type == "all":
                rows_by_type = {
                    category: bot.monitor.get_review_export_rows(category, since, export_run_at)
                    for category in LBEXPORT_ALL_TYPES
                }
                total_rows = sum(len(rows) for rows in rows_by_type.values())
                if total_rows == 0:
                    await ctx.send(
                        f"No review source rows found for {window_label}. "
                        f"Next since marker: `{export_run_unix}` (`!lbexportsince {export_run_unix} all`)."
                    )
                    return
                sent_row_count = total_rows

                timestamp = export_run_at.strftime("%Y%m%d_%H%M%S")
                filename_base = f"lbexport_all_{timestamp}"
                export_file = build_lbexport_bundle_file(
                    rows_by_type,
                    filename_base,
                    monitor=bot.monitor,
                    since=since,
                    window_label=window_label,
                    export_run_at=export_run_at,
                    export_type="all",
                )
                counts_text = ", ".join(
                    f"{category}: {len(rows_by_type.get(category, []))}"
                    for category in LBEXPORT_ALL_TYPES
                )
                capped_note = f" Window capped to {LBEXPORT_MAX_DAYS} days." if parsed.get("capped") else ""
                message = (
                    f"Exported {total_rows} review source rows across all categories for {window_label}. "
                    f"{counts_text}.{capped_note} Next since marker: `{export_run_unix}` "
                    f"(`!lbexportsince {export_run_unix} all`)."
                )

                try:
                    await ctx.message.delete()
                except Exception:
                    pass
                await ctx.send(content=message, file=export_file)
                return

            rows = bot.monitor.get_review_export_rows(export_type, since, export_run_at)
            if not rows:
                await ctx.send(
                    f"No {export_label} found for {window_label}. "
                    f"Next since marker: `{export_run_unix}` (`{next_since_command}`)."
                )
                return
            sent_row_count = len(rows)

            csv_text = build_lbexport_csv(rows, export_type=export_type)
            timestamp = export_run_at.strftime("%Y%m%d_%H%M%S")
            filename_base = f"lbexport_{export_type}_{timestamp}"
            export_file, zipped = build_lbexport_file(csv_text, filename_base)

            capped_note = f" Window capped to {LBEXPORT_MAX_DAYS} days." if parsed.get("capped") else ""
            zip_note = " Attached as ZIP because the CSV was large." if zipped else ""
            message = (
                f"Exported {len(rows)} {export_label} for {window_label}."
                f"{capped_note}{zip_note} Next since marker: `{export_run_unix}` (`{next_since_command}`)."
            )

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(content=message, file=export_file)

        except discord.HTTPException as e:
            _log_print(f"[LBEXPORT DISCORD ERROR] {e}")
            await ctx.send(
                f"âŒ Export built {sent_row_count} {export_label} rows, but Discord rejected the attachment. "
                "Try a smaller window."
            )
        except Exception as e:
            _log_print(f"[LBEXPORT COMMAND ERROR] {e}")
            await ctx.send(f"âŒ Error building export: {e}")


@bot.command(name="lbexport")
async def lbexport_command(ctx, first: str = "", second: str = ""):
    """Export review source links as a CSV attachment.

    Usage:
    - !lbexport [1-7|YYYY-MM-DD] [all|pr|repo|merges|deleted]
    - !lbexport 1 deleted
    - !lbexport all
    """
    await send_lbexport_response(ctx, (first, second))


@bot.command(name="lbexportall")
async def lbexportall_command(ctx, first: str = "", second: str = ""):
    """Export all review source categories as one ZIP attachment."""
    await send_lbexport_response(ctx, (first, second), force_all=True)


@bot.command(name="lbexportsince")
async def lbexportsince_command(ctx, unix_timestamp: str = "", export_type: str = ""):
    """Export review rows observed since a previous export's Unix high-water marker.

    Usage:
    - !lbexportsince <unix> [all|pr|repo|merges|deleted]
    - !lbexportsince 1714320000 all
    """
    if not is_authorized(ctx.author.id):
        return

    parsed = parse_lbexportsince_args((unix_timestamp, export_type))
    if parsed.get("help"):
        await ctx.send(
            "Usage: `!lbexportsince <unix> [all|pr|repo|merges|deleted]`\n"
            "Use the `generated_at_unix` value from `summary.csv` or `export_context.csv`."
        )
        return
    await send_lbexport_response(ctx, (), parsed_override=parsed)


@bot.command(name="lbsigs")
async def lbsigs_command(ctx, page: str = "1"):
    """List collected Sig/Sigs values, with AKA labels and source summaries."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("Monitor not initialized. Check GITHUB_TOKEN.")
        return

    requested = str(page or "1").strip().lower()
    export_requested = requested in {"all", "csv", "export"}
    if export_requested:
        page_num = 1
    else:
        try:
            page_num = max(1, int(requested))
        except ValueError:
            await ctx.send("Usage: `!lbsigs [page|csv]`")
            return

    async with ctx.typing():
        try:
            total = bot.monitor.get_signature_total_count()
            if total <= 0:
                if bot.signature_refresh_task and not bot.signature_refresh_task.done():
                    await ctx.send(
                        "No signatures are stored in this bot's SQLite yet. A signature refresh is already queued or running "
                        f"({bot.describe_github_cycle()})."
                    )
                else:
                    await ctx.send(
                        "No signatures are stored in this bot's SQLite yet. Run `!lbrefreshsigs` to queue the first refresh, "
                        "or `!lbrefreshsigs all` for a full first pass."
                    )
                return

            offset = (page_num - 1) * LBSIGS_PAGE_SIZE
            rows = bot.monitor.get_signature_rows(limit=LBSIGS_PAGE_SIZE, offset=offset)
            if not rows and page_num > 1:
                await ctx.send(f"No signatures found on page {page_num}.")
                return

            total_pages = max(1, (total + LBSIGS_PAGE_SIZE - 1) // LBSIGS_PAGE_SIZE)
            embed = discord.Embed(
                title="Collected Game Signatures",
                description=(
                    f"{total} unique signature values in SQLite. "
                    f"Page {page_num}/{total_pages}."
                ),
                color=0x00BFFF,
            )

            for index, row in enumerate(rows, start=offset + 1):
                aliases = row.get("aliases") or "Unlabeled"
                repos = row.get("repos") or "Unknown source"
                users = row.get("users") or "Unknown"
                refs = row.get("reference_count", row.get("mention_count", 0))
                sig_value = trim_embed_value(row.get("signature_text", ""), 280).replace("`", "'")
                first_alias = str(aliases).split(",", 1)[0].strip() or row.get("sig_key", "")[:8]
                field_value = (
                    f"`{sig_value}`\n"
                    f"AKA: {trim_embed_value(aliases, 220)}\n"
                    f"Repos: {trim_embed_value(repos, 220)}\n"
                    f"Users: {trim_embed_value(users, 120)} | Refs: {refs}"
                )
                embed.add_field(
                    name=trim_embed_value(f"#{index} {first_alias}", 250),
                    value=trim_embed_value(field_value, 1000),
                    inline=False,
                )

            embed.set_footer(text="Use !lbsigs csv for the full CSV export. Use !lbrefreshsigs to refresh from GitHub.")

            files: list[discord.File] = []
            content = ""
            if export_requested or page_num == 1:
                all_rows = bot.monitor.get_signature_rows()
                files.append(build_lbsigs_csv_file(all_rows))
                content = "Full collected signature CSV attached."

            try:
                await ctx.message.delete()
            except Exception:
                pass

            if files:
                await ctx.send(content=content, embed=embed, file=files[0])
            else:
                await ctx.send(embed=embed)
        except Exception as e:
            _log_print(f"[LBSIGS COMMAND ERROR] {e}")
            await ctx.send(f"Error fetching collected signatures: {e}")


@bot.command(name="lbcheckpoint", aliases=["lbdbcheckpoint"])
async def lbcheckpoint_command(ctx):
    """Force a global SQLite checkpoint across all configured monitor databases."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("Monitor not initialized. Check GITHUB_TOKEN.")
        return

    await ctx.send(
        "Starting global SQLite checkpoint. "
        "New GitHub scan requests will pause until the checkpoint finishes."
    )
    async with ctx.typing():
        try:
            result = await bot.run_sqlite_checkpoint("manual")
            if not result:
                await ctx.send("SQLite checkpoint did not run because the monitor is unavailable.")
                return

            message = f"SQLite checkpoint complete: {bot.format_sqlite_checkpoint_result(result)}."
            busy_or_errors = [
                item
                for item in result.get("targets", [])
                if item.get("status") in {"busy", "error"} or int(item.get("wal_bytes_after") or 0) > 0
            ]
            if busy_or_errors:
                details = []
                for item in busy_or_errors[:8]:
                    details.append(
                        f"{item.get('label')}: {item.get('status')} "
                        f"wal_after={item.get('wal_bytes_after', 0)}"
                    )
                message += " Remaining WAL details: " + "; ".join(details) + "."

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(message)
        except Exception as e:
            _log_print(f"[LBCHECKPOINT COMMAND ERROR] {e}")
            await ctx.send(f"Error running SQLite checkpoint: {e}")


@bot.command(name="lbrefreshsigs")
async def lbrefreshsigs_command(ctx, mode: str = ""):
    """Refresh Sig/Sigs values from monitored GitHub code and persist them in SQLite."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("Monitor not initialized. Check GITHUB_TOKEN.")
        return

    mode_token = str(mode or "").strip().lower()
    full_refresh = mode_token in {"all", "full", "everything"}
    if mode_token and not full_refresh:
        await ctx.send("Usage: `!lbrefreshsigs [all]`")
        return

    existing_refresh = bot.signature_refresh_task
    if existing_refresh and not existing_refresh.done():
        await ctx.send(
            "A signature refresh is already queued or running. "
            f"Current GitHub status: {bot.describe_github_cycle()}."
        )
        return

    current_task = asyncio.current_task()
    bot.signature_refresh_task = current_task
    scope_label = "uncapped cutoff-aware" if full_refresh else "capped rotating"
    if GITHUB_SERIALIZE_MONITOR_CYCLES and bot.github_cycle_lock.locked():
        await ctx.send(
            f"Queued a {scope_label} signature refresh behind {bot.describe_github_cycle()}. "
            "I will post the results here when it finishes."
        )
    else:
        start_note = ""
        if full_refresh:
            start_note = (
                f" This pass still honors IGNORE_BEFORE_DATE, ignores the website quiet-window blocker, and uses "
                f"{SIG_SCAN_ALL_DELAY_SECONDS:.2f}s between signature-scan requests."
            )
        await ctx.send(f"Starting a {scope_label} signature refresh.{start_note}")

    async with ctx.typing():
        try:
            started = time.monotonic()
            loop = asyncio.get_event_loop()
            refresh_kwargs = {
                "max_repos": 0 if full_refresh else None,
                "max_file_fetches_per_repo": 0 if full_refresh else None,
                "max_file_fetches_per_refresh": 0 if full_refresh else None,
                "full_repo_list": full_refresh,
                "wait_for_scan_blocker": not full_refresh,
                "request_delay_seconds": SIG_SCAN_ALL_DELAY_SECONDS if full_refresh else None,
                "max_cooldown_waits": SIG_SCAN_ALL_MAX_COOLDOWN_WAITS if full_refresh else None,
                "max_cooldown_wait_seconds": SIG_SCAN_ALL_MAX_COOLDOWN_WAIT_SECONDS if full_refresh else None,
            }
            refresh_label = "SIGNATURE REFRESH ALL" if full_refresh else "SIGNATURE REFRESH"
            if GITHUB_SERIALIZE_MONITOR_CYCLES:
                async with bot.github_cycle_lock:
                    bot.github_cycle_label = refresh_label
                    bot.github_cycle_started_at = datetime.now(timezone.utc)
                    try:
                        result = await loop.run_in_executor(
                            None,
                            lambda: bot.monitor.refresh_game_signatures(**refresh_kwargs),
                        )
                    finally:
                        bot.github_cycle_label = ""
                        bot.github_cycle_started_at = None
            else:
                result = await loop.run_in_executor(
                    None,
                    lambda: bot.monitor.refresh_game_signatures(**refresh_kwargs),
                )

            elapsed = time.monotonic() - started
            message = (
                f"Refreshed collected signatures from GitHub code search ({scope_label} pass): "
                f"{result.get('repos_checked', 0)}/{result.get('repos_targeted', 0)} repos checked "
                f"({result.get('repos_available', result.get('repos_targeted', 0))} {result.get('selection_mode', 'eligible')}), "
                f"{result.get('files_found', 0)} candidate files, "
                f"{result.get('fragment_files_scanned', 0)} fragment hits, "
                f"{result.get('file_fetches', 0)} file fetches, "
                f"{result.get('files_scanned', 0)} full files parsed, "
                f"{result.get('matches_found', 0)} Sig/Sigs values matched, "
                f"{result.get('new_signatures', 0)} new unique signatures, "
                f"{result.get('signature_alerts_queued', 0)} signature alerts queued, "
                f"{result.get('signature_alerts_suppressed', 0)} first-scan alerts suppressed, "
                f"{result.get('source_cutoff_skipped', 0)} old/unknown source files skipped, "
                f"{result.get('references_added', 0)} new refs, "
                f"{result.get('references_updated', 0)} refreshed refs. "
                f"Cutoff: `{result.get('cutoff', bot.monitor.format_ignore_cutoff())}`. "
                f"Elapsed: {format_duration_compact(elapsed)}."
            )
            if result.get("quiet_window_ignored"):
                message += f" Website quiet-window blocker ignored for this run. Delay: {result.get('request_delay_seconds', 0):.2f}s."
            if result.get("search_errors") or result.get("file_errors"):
                message += (
                    f" Search errors: {result.get('search_errors', 0)}; "
                    f"file errors: {result.get('file_errors', 0)}."
                )
            if result.get("file_fetches_skipped"):
                message += f" File fetches skipped by configured caps: {result.get('file_fetches_skipped', 0)}."
            if result.get("cooldown_waits"):
                message += f" Waited through GitHub cooldowns: {result.get('cooldown_waits', 0)}."
            if result.get("signature_db_journal_mode"):
                message += f" Signature DB journal: {str(result['signature_db_journal_mode']).upper()}."
            if result.get("signature_wal_checkpoint"):
                message += f" Signature DB checkpoint: {result['signature_wal_checkpoint']}."
            if result.get("pause"):
                message += f" Stopped early due to GitHub cooldown: {result['pause']}."
            checked_names = result.get("repos_checked_names") or []
            if checked_names:
                message += f" Checked repos: {', '.join(str(repo) for repo in checked_names[:5])}."

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(message)
        except Exception as e:
            _log_print(f"[LBREFRESHSIGS COMMAND ERROR] {e}")
            await ctx.send(f"Error refreshing collected signatures: {e}")
        finally:
            if bot.signature_refresh_task is current_task:
                bot.signature_refresh_task = None


@bot.command(name="lbrefreshrepos", aliases=parse_export_list(get_env_text("REFRESH_COMMAND_ALIAS"), []))
async def lbrefreshrepos_command(ctx, mode: str = ""):
    """Sync repo-list owners into discovered_users, then run cutoff-aware monitor checks."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("Monitor not initialized. Check GITHUB_TOKEN.")
        return

    normalized_mode = (mode or "").strip().lower()
    if normalized_mode and normalized_mode not in {"scan", "noscan", "sync", "synconly", "sync-only"}:
        await ctx.send("Usage: `!lbrefreshrepos [scan|noscan]`")
        return

    run_scan = normalized_mode not in {"noscan", "sync", "synconly", "sync-only"}

    async with ctx.typing():
        try:
            loop = asyncio.get_event_loop()
            sync_result = await loop.run_in_executor(None, bot.monitor.sync_discovered_users_from_repo_list)

            commit_scan_ran = False
            pr_scan_ran = False
            if run_scan:
                commit_scan_ran = await bot.run_github_cycle(
                    "LBREFRESH REPOS",
                    bot.monitor.run_monitor_cycle,
                )
                if PR_MONITORING_ENABLED:
                    pr_scan_ran = await bot.run_github_cycle(
                        "LBREFRESH REPOS PR",
                        bot.monitor.run_pr_monitor_cycle,
                    )

            added_users = sync_result.get("added_users", [])
            existing_users = sync_result.get("existing_users", [])
            invalid_owners = sync_result.get("invalid_owners", [])
            scan_text = "scan skipped"
            if run_scan:
                scan_bits = [f"commit scan {'ran' if commit_scan_ran else 'skipped'}"]
                if PR_MONITORING_ENABLED:
                    scan_bits.append(f"PR scan {'ran' if pr_scan_ran else 'skipped'}")
                else:
                    scan_bits.append("PR scan disabled")
                scan_text = ", ".join(scan_bits)

            message = (
                f"Refreshed `{REPO_LIST_FILE}` owners into `discovered_users`: "
                f"{sync_result.get('repo_count', 0)} repos, {sync_result.get('owner_count', 0)} unique owners, "
                f"{len(added_users)} added, {len(existing_users)} already present. "
                f"Cutoff: `{bot.monitor.format_ignore_cutoff()}`; {scan_text}."
            )
            if invalid_owners:
                message += f" Invalid owner entries skipped: {len(invalid_owners)}."
            if added_users:
                sample = ", ".join(added_users[:8])
                if len(added_users) > 8:
                    sample += f", +{len(added_users) - 8} more"
                message += f"\nAdded users: `{sample}`"

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(message)
        except Exception as e:
            _log_print(f"[LBREFRESHREPOS COMMAND ERROR] {e}")
            await ctx.send(f"Error refreshing repository users: {e}")


@bot.command(name="lbaddrepo", aliases=["lbadduser"])
async def lbaddrepo_command(ctx, target: str = ""):
    """Manually add a GitHub account or owner/repo to monitoring and discovered_users."""
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("Monitor not initialized. Check GITHUB_TOKEN.")
        return

    if not target:
        await ctx.send("Usage: `!lbaddrepo <github-user-or-owner/repo>`")
        return

    async with ctx.typing():
        try:
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(None, bot.monitor.add_account_or_repo_to_monitoring, target)
            account = result.get("account") or target
            added_repos = result.get("added_repos", [])
            existing_repos = result.get("existing_repos", [])
            invalid_repos = result.get("invalid_repos", [])
            error = result.get("error", "")

            if error and not result.get("user_added") and not added_repos and not existing_repos:
                await ctx.send(f"Could not add `{target}`: {error}")
                return

            user_state = "added to" if result.get("user_added") else "already present in"
            message = (
                f"`{account}` is {user_state} `discovered_users`. "
                f"Repo list update: {len(added_repos)} appended, {len(existing_repos)} already monitored."
            )
            if error:
                message += f" Repo discovery note: {error}"
            if invalid_repos:
                message += f" Invalid repo entries skipped: {len(invalid_repos)}."
            if added_repos:
                sample = ", ".join(added_repos[:8])
                if len(added_repos) > 8:
                    sample += f", +{len(added_repos) - 8} more"
                message += f"\nAppended: `{sample}`"
                message += "\nRun `!lbrefreshrepos` to sync owners and run the cutoff-aware scans."

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(message)
        except Exception as e:
            _log_print(f"[LBADDREPO COMMAND ERROR] {e}")
            await ctx.send(f"Error adding repo/user: {e}")


@bot.command(name="lbroutecheck")
async def lbroutecheck_command(ctx):
    """Show active Discord delivery routes. Authorized users only."""
    if not is_authorized(ctx.author.id):
        return

    try:
        await ctx.message.delete()
    except discord.errors.NotFound:
        pass

    await ctx.send(build_routecheck_message(bot.get_all_route_warnings()))


@bot.command(name="lbtestprroute")
async def lbtestprroute_command(ctx, status: str = "deleted"):
    """Send a test PR embed through the configured PR route. Authorized users only."""
    if not is_authorized(ctx.author.id):
        return

    try:
        await ctx.message.delete()
    except discord.errors.NotFound:
        pass

    ok, message = await bot.send_pr_route_test(status, ctx.author.id)
    await ctx.send(("✅ " if ok else "❌ ") + message)


@bot.command(name="lbhelp")
async def lbhelp_command(ctx):
    """Show all available leaderboard and bot commands."""
    if not is_authorized(ctx.author.id):
        return

    embed = discord.Embed(
        title="📖 Bot Commands Help",
        description="All available commands for authorized users",
        color=0x7289DA  # Discord blurple
    )

    # Leaderboard commands
    lb_commands = """
`!lbtop [days]` - Top developers by combined commits + PRs
`!lbtopprs [days]` - Top PR submitters (with 🆕/✅/❌/🗑️ breakdown)
`!lbtoprepos [days]` - Most active repos (commits + PRs)
`!lbdevs [days]` - All developers with commits/PRs/repos
`!lblines [days]` - Top contributors by lines changed
`!lb [category] [days]` - Classic leaderboards (devs/repos/lines/commits/prs)
    """
    embed.add_field(name="🏆 Leaderboards", value=lb_commands.strip(), inline=False)

    # History commands
    hist_commands = """
`!lblast10` - Last 10 commits caught by monitor
`!lbpr [page]` - PR history (1=recent, 2=merged, 3=rejected)
`!lbrepo [page]` - Recently discovered repos
`!lbbackfill [1-7|date] [all|pr|repo] [limit] [force]` - Repull rich export metadata
`!lbexport [1-7|date] [all|pr|repo|merges|deleted]` - CSV source-link export
`!lbexportall [1-7|date]` - ZIP export for every source-link category
`!lbexportsince <unix> [all|pr|repo|merges|deleted]` - Export only rows since a previous run marker
`!lbsigs [page|csv]` - List collected Sig/Sigs values and AKA/source refs
`!lbrefreshsigs [all]` - Queue cutoff-aware Sig/Sigs refresh; all removes caps and ignores quiet windows
Automatic signature alerts post newly discovered unique signatures when the background signature scan or manual refresh finds them
`!lbrefreshrepos [scan|noscan]` - Re-sync repo-list owners and run cutoff-aware checks
`!lbaddrepo <user|owner/repo>` - Add a GitHub account/repo to monitoring
`!lbroutecheck` - Show active Discord feed/channel routes
`!lbtestprroute [status]` - Send a test PR embed through a real PR route
    """
    embed.add_field(name="📜 History", value=hist_commands.strip(), inline=False)

    # Other commands
    other_commands = """
`!top` - Top 20 developers (paginated with ⬅️ ➡️)
`!lbstats` - Bot statistics and status
`!lbhelp` - Show this help message
    """
    embed.add_field(name="🔧 Other", value=other_commands.strip(), inline=False)

    # Usage notes
    notes = """
• All commands work in any channel the bot can see
• `[days]` is optional, defaults to 30 days
• `[page]` is optional, defaults to page 1
• Commands are restricted to authorized users only
    """
    embed.add_field(name="📝 Usage Notes", value=notes.strip(), inline=False)

    embed.set_footer(text=f"Bot commands for user {ctx.author.id}")

    try:
        await ctx.message.delete()
    except Exception:
        pass
    await ctx.send(embed=embed)


def _lb_text(value, rows):
    """Resolve a leaderboard title/description that may be static or computed from rows."""
    return value(rows) if callable(value) else value


async def render_leaderboard(ctx, *, fetch, row_formatter, title, description, color,
                             empty_msg, error_tag, error_msg="❌ Error fetching leaderboard: {e}",
                             display_limit=None, inline=False, footer_for=None):
    """Shared scaffold for the duplicated leaderboard display commands (review #8).

    fetch() -> list[dict] rows; row_formatter(index, row) -> (field_name, field_value).
    title/description may be a str or a callable(rows). Owns the auth guard, monitor-ready
    guard, typing, empty-result handling, message delete/swallow, and the error envelope.
    """
    if not is_authorized(ctx.author.id):
        return

    if not bot.monitor:
        await ctx.send("❌ Monitor not initialized. Check GITHUB_TOKEN.")
        return

    async with ctx.typing():
        try:
            rows = fetch()
            if not rows:
                await ctx.send(empty_msg)
                return

            embed = discord.Embed(
                title=_lb_text(title, rows),
                description=_lb_text(description, rows),
                color=color,
            )
            for i, row in enumerate(rows[:display_limit] if display_limit else rows, 1):
                name, value = row_formatter(i, row)
                embed.add_field(name=name, value=value, inline=inline)

            if footer_for:
                footer = footer_for(rows)
                if footer:
                    embed.set_footer(text=footer)

            try:
                await ctx.message.delete()
            except Exception:
                pass
            await ctx.send(embed=embed)

        except Exception as e:
            _log_print(f"[{error_tag} ERROR] {e}")
            await ctx.send(error_msg.format(e=e))


@bot.command(name="lbtop")
async def lbtop_command(ctx, days: int = 30):
    """Show top developers by combined commits and PR activity.

    Usage: !lbtop [days]
    Shows developers ranked by total activity (commits + PRs submitted).
    """
    def fmt(i, dev):
        commits = dev.get('total_commits', 0)
        prs = dev.get('total_prs', 0)
        total = commits + prs
        repos = dev.get('repo_count', 0)
        return (
            f"#{i} {dev['author']}",
            f"**{total}** total activity | **{commits}** commits | **{prs}** PRs | **{repos}** repos",
        )

    await render_leaderboard(
        ctx,
        fetch=lambda: bot.monitor.get_top_developers_combined(days=days, limit=10),
        row_formatter=fmt,
        title=f"🏆 Top Active Developers (Last {days} Days)",
        description="Ranked by combined commits + PRs submitted",
        color=0xFFD700,
        empty_msg=f"❌ No developer activity found in the last {days} days.",
        error_tag="LBTOP COMMAND",
    )


@bot.command(name="lbtopprs")
async def lbtopprs_command(ctx, days: int = 30):
    """Show top PR submitters with detailed status breakdown.

    Usage: !lbtopprs [days]
    Shows developers ranked by PRs submitted with open/merged/rejected/deleted counts.
    """
    def fmt(i, dev):
        total = dev.get('total_prs', 0)
        open_prs = dev.get('open_prs', 0)
        merged = dev.get('merged_prs', 0)
        rejected = dev.get('rejected_prs', 0)
        deleted = dev.get('deleted_prs', 0)
        repos = dev.get('repo_count', 0)
        status_parts = []
        if open_prs:
            status_parts.append(f"🆕 {open_prs}")
        if merged:
            status_parts.append(f"✅ {merged}")
        if rejected:
            status_parts.append(f"❌ {rejected}")
        if deleted:
            status_parts.append(f"🗑️ {deleted}")
        status_text = " | ".join(status_parts) if status_parts else "No activity"
        return (
            f"#{i} {dev['pr_author']}",
            f"**{total}** PRs ({status_text}) | **{repos}** repos",
        )

    await render_leaderboard(
        ctx,
        fetch=lambda: bot.monitor.get_top_pr_submitters(days=days, limit=10),
        row_formatter=fmt,
        title=f"🔀 Top PR Submitters (Last {days} Days)",
        description="Developers ranked by PR submissions",
        color=0x9B59B6,
        empty_msg=f"❌ No PR activity found in the last {days} days.",
        error_tag="LBTOPPRS COMMAND",
    )


@bot.command(name="lbtoprepos")
async def lbtoprepos_command(ctx, days: int = 30):
    """Show most active repos by combined commits and PRs.

    Usage: !lbtoprepos [days]
    Shows repos ranked by total activity (commits + PRs).
    """
    def fmt(i, repo):
        repo_name = repo['repo_full_name'].split('/')[-1]
        owner = repo['repo_full_name'].split('/')[0]
        commits = repo.get('total_commits', 0)
        prs = repo.get('total_prs', 0)
        total = repo.get('total_activity', 0)
        contributors = repo.get('unique_contributors', 0)
        return (
            f"#{i} {repo_name} ({owner})",
            f"**{total}** total activity | **{commits}** commits | **{prs}** PRs | **{contributors}** contributors",
        )

    await render_leaderboard(
        ctx,
        fetch=lambda: bot.monitor.get_top_repos_combined(days=days, limit=10),
        row_formatter=fmt,
        title=f"📁 Most Active Repos (Last {days} Days)",
        description="Ranked by combined commits + PRs",
        color=0x3498DB,
        empty_msg=f"❌ No repo activity found in the last {days} days.",
        error_tag="LBTOPREPOS COMMAND",
    )


@bot.command(name="lbdevs")
async def lbdevs_command(ctx, days: int = 30):
    """Show all developers with repo counts and PR counts.

    Usage: !lbdevs [days]
    Lists all active developers with their commit and PR counts per repo.
    """
    def fmt(i, dev):
        commits = dev.get('commits', 0)
        repos = dev.get('repo_count', 0)
        prs = dev.get('pr_count', 0) or 0
        return (
            f"#{i} {dev['author']}",
            f"**{commits}** commits | **{prs}** PRs | **{repos}** repos",
        )

    await render_leaderboard(
        ctx,
        fetch=lambda: bot.monitor.get_all_developers_summary(days=days, limit=25),
        row_formatter=fmt,
        title=f"👥 All Active Developers (Last {days} Days)",
        description=lambda rows: f"Top {len(rows)} developers by activity",
        color=0x1ABC9C,
        empty_msg=f"❌ No developer activity found in the last {days} days.",
        error_tag="LBDEVS COMMAND",
        error_msg="❌ Error fetching developer list: {e}",
        display_limit=15,
        inline=True,
        footer_for=lambda rows: (f"And {len(rows) - 15} more developers..." if len(rows) > 15 else None),
    )


@bot.command(name="lblines")
async def lblines_command(ctx, days: int = 30):
    """Show top contributors by lines changed.

    Usage: !lblines [days]
    Shows developers ranked by total lines changed (additions + deletions).
    """
    def fmt(i, dev):
        total = dev.get('total_lines', 0)
        additions = dev.get('additions', 0)
        deletions = dev.get('deletions', 0)
        commits = dev.get('commits', 0)
        return (
            f"#{i} {dev['author']}",
            f"**{total:,}** total lines | **{additions:,}+** / **{deletions:,}-** | **{commits}** commits",
        )

    await render_leaderboard(
        ctx,
        fetch=lambda: bot.monitor.get_top_contributors_by_lines(days=days, limit=10),
        row_formatter=fmt,
        title=f"✏️ Top Contributors by Lines (Last {days} Days)",
        description="Ranked by additions + deletions",
        color=0xE74C3C,
        empty_msg=f"❌ No line change data found in the last {days} days.",
        error_tag="LBLINES COMMAND",
        error_msg="❌ Error fetching line stats: {e}",
    )


@bot.event
async def on_reaction_add(reaction, user):
    """Handle pagination reactions for top developers."""
    if user.bot:
        return

    message_id = reaction.message.id
    if message_id not in top_developers_pages:
        return
    
    page, developers = top_developers_pages[message_id]
    total_pages = (len(developers) - 1) // 5 + 1
    
    # Handle navigation
    if reaction.emoji == "⬅️":
        new_page = max(0, page - 1)
    elif reaction.emoji == "➡️":
        new_page = min(total_pages - 1, page + 1)
    else:
        return
    
    if new_page != page:
        # Update embed
        embed = await create_top_developers_embed(developers, new_page)
        await reaction.message.edit(embed=embed)
        top_developers_pages[message_id] = (new_page, developers)
    
    # Remove user's reaction
    try:
        await reaction.message.remove_reaction(reaction.emoji, user)
    except discord.errors.NotFound:
        pass


def trim_discord_message(message: str, limit: int = 1900) -> str:
    """Trim a Discord message to fit within Discord's message length limit."""
    text = str(message or "")
    if len(text) <= limit:
        return text
    return text[: limit - 15].rstrip() + "\n...[truncated]"


async def send_discord_webhook(message: str) -> bool:
    """Send a crash Discord webhook notification. Only sends if enabled and configured."""
    if not ENABLE_DISCORD_WEBHOOK or not ERROR_DISCORD_WEBHOOK:
        return False

    try:
        session = await bot.translation._get_session()
        payload = {"content": trim_discord_message(message)}
        
        async with session.post(
            ERROR_DISCORD_WEBHOOK,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=DISCORD_WEBHOOK_TIMEOUT_SECONDS)
        ) as response:
            if response.status in (200, 204):
                _log_print("[DISCORD] Error notification sent successfully")
                return True
            else:
                _log_print(f"[WARN] Discord webhook returned status {response.status}")
                return False
    except Exception as exc:
        _log_print(f"[WARN] Failed to send Discord webhook notification: {exc}")
        return False


def _scrub_sensitive_paths(text: str) -> str:
    """Redact local filesystem paths (script dir, home dir) before sending off-host (review #19)."""
    if not text:
        return text
    try:
        for p in (str(Path(__file__).resolve().parent), str(Path.home())):
            if p:
                text = text.replace(p, "<redacted>").replace(p.replace("\\", "/"), "<redacted>")
    except Exception:
        pass
    return text


def build_crash_report_message(exception: Exception, traceback_text: str, crash_log_path: Optional[Path] = None) -> str:
    """Build a Discord-friendly crash report message."""
    import socket
    hostname = socket.gethostname()
    script_name = Path(__file__).name
    crash_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    log_path_text = str(crash_log_path) if crash_log_path else "Unavailable"
    # Scrub absolute paths from the traceback before it leaves the host (review #19).
    traceback_excerpt = _scrub_sensitive_paths((traceback_text or "").strip())

    header = (
        f"{DISCORD_CRASH_MENTION_MESSAGE}\n"
        f"**[CRITICAL ERROR] {script_name} crashed**\n"
        f"Host: `{hostname}`\n"
        f"Time: `{crash_time}`\n"
        f"Exception: `{type(exception).__name__}`\n"
        f"Message: `{str(exception)}`\n"
        f"Crash Log: `{log_path_text}`\n"
    )
    if not traceback_excerpt:
        return trim_discord_message(header)

    available = 1900 - len(header) - len("\nTraceback:\n```") - len("```")
    if available < 64:
        return trim_discord_message(header)

    trimmed_traceback = traceback_excerpt[:available].rstrip()
    if len(trimmed_traceback) < len(traceback_excerpt):
        trimmed_traceback += "\n...[truncated]"

    return f"{header}\nTraceback:\n```text\n{trimmed_traceback}\n```"


def validate_notification_credentials():
    """Validate optional Discord webhook settings when notifications are enabled."""
    if ERROR_DISCORD_WEBHOOK_URL_IGNORED and not ERROR_DISCORD_WEBHOOK:
        _log_print("[WARN] ERROR_DISCORD_WEBHOOK_URL is ignored; move this value to ERROR_DISCORD_WEBHOOK.")

    if ENABLE_DISCORD_WEBHOOK and not ERROR_DISCORD_WEBHOOK:
        _log_print("\n" + "=" * 80)
        _log_print("[WARN] Discord webhook is enabled but URL is missing!")
        _log_print("=" * 80)
        _log_print("ENABLE_DISCORD_WEBHOOK = true requires:")
        _log_print("  - ERROR_DISCORD_WEBHOOK: Your Discord crash webhook URL")
        _log_print("\nPlease either:")
        _log_print("  1. Enter your Discord crash webhook URL in the .env file")
        _log_print("  2. Set ENABLE_DISCORD_WEBHOOK = false to disable Discord notifications")
        _log_print("=" * 80)
        _log_print("\nContinuing without Discord crash notifications...\n")


def build_unhandled_exception_text(exception: Exception, traceback_text: str) -> str:
    """Build the console and crash-log text for an unhandled exception."""
    return (
        f"\n{'=' * 80}\n"
        "[CRITICAL ERROR] Discord Bot crashed with unhandled exception:\n"
        f"{'=' * 80}\n"
        f"Exception Type: {type(exception).__name__}\n"
        f"Exception Message: {exception}\n"
        f"\nFull Traceback:\n{traceback_text}"
        f"{'=' * 80}\n"
    )


def build_crash_log_path(timestamp: str) -> Path:
    """Return a crash-log path without overwriting an existing file."""
    script_dir = Path(__file__).parent
    candidate = script_dir / f"crash_log_{timestamp}.log"
    suffix = 1
    while candidate.exists():
        candidate = script_dir / f"crash_log_{timestamp}_{suffix:02d}.log"
        suffix += 1
    return candidate


def write_text_file_atomically(path: Path, content: str, encoding: str = "utf-8") -> None:
    """Write a text file atomically so failed writes do not leave an empty crash log."""
    target_path = Path(path)
    temp_path = target_path.with_name(
        f"{target_path.name}.{os.getpid()}.{int(time.time() * 1_000_000)}.tmp"
    )

    try:
        with open(temp_path, "w", encoding=encoding) as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, target_path)
    finally:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except Exception:
                pass


def send_sync_discord_webhook(message: str) -> bool:
    """Send the crash webhook using synchronous HTTP for shutdown-safe reporting."""
    if not ENABLE_DISCORD_WEBHOOK or not ERROR_DISCORD_WEBHOOK:
        return False

    try:
        response = requests.post(
            ERROR_DISCORD_WEBHOOK,
            json={"content": trim_discord_message(message)},
            timeout=DISCORD_WEBHOOK_TIMEOUT_SECONDS,
        )
        if response.status_code in (200, 204):
            _log_print("[DISCORD] Crash notification sent successfully")
            return True

        _log_print(f"[WARN] Discord webhook returned status {response.status_code}")
        return False
    except Exception as exc:
        _log_print(f"[WARN] Failed to send Discord webhook notification: {exc}")
        return False


def handle_unhandled_exception(exception: Exception) -> None:
    """Log, persist, report, and pause for one unhandled exception."""
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    traceback_text = traceback.format_exc()
    error_text = build_unhandled_exception_text(exception, traceback_text)
    _log_print(error_text, flush=True)

    crash_log_path: Optional[Path] = None
    try:
        crash_log_path = build_crash_log_path(timestamp)
        crash_log_content = f"Crash Log - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n{error_text}"
        write_text_file_atomically(crash_log_path, crash_log_content)
        _log_print(f"[CRASH LOG SAVED] {crash_log_path}")
    except Exception as crash_log_exc:
        _log_print(f"[CRASH LOG] Failed to save crash log to file: {crash_log_exc}")
        crash_log_path = None

    try:
        send_sync_discord_webhook(build_crash_report_message(exception, traceback_text, crash_log_path))
    except Exception as notification_exc:
        _log_print(f"[WARN] Failed while preparing the crash notification: {notification_exc}")

    _log_print("\n[CRASH] Bot has stopped. Window will remain open for debugging.")
    _log_print("Press Enter to close this window...")
    pause_if_interactive(announce_skip=True)


def run_bot():
    """Run the Discord bot with crash reporting."""
    if not DISCORD_BOT_TOKEN:
        raise RuntimeError("[CONFIG] DISCORD_BOT_TOKEN not configured in .env")
    
    # Validate webhook settings
    validate_notification_credentials()
    
    _log_print("[START] Starting Discord Bot...")
    _log_print(f"[CONFIG] Translation Provider: {TRANSLATION_PROVIDER}")
    _log_print(f"[CONFIG] Translation Enabled: {TRANSLATION_ENABLED}")
    _log_print(f"[CONFIG] Commit Webhook: {'Enabled' if DISCORD_WEBHOOK_URL else 'Disabled'}")
    _log_print(f"[CONFIG] PR Webhook: {'Enabled' if PR_DISCORD_WEBHOOK_URL else 'Disabled'}")
    _log_print(f"[CONFIG] PR Merge Webhook: {'Enabled' if PR_MERGES_DISCORD_WEBHOOK_URL else 'Disabled'}")
    _log_print(f"[CONFIG] Deleted PR Webhook: {'Enabled' if DELETED_PRS_DISCORD_WEBHOOK_URL else 'Disabled'}")
    _log_print(f"[CONFIG] Added User Webhook: {'Enabled' if ADDED_USER_DISCORD_WEBHOOK_URL else 'Disabled'}")
    _log_print(f"[CONFIG] Signature Webhook: {'Enabled' if SIG_DISCORD_WEBHOOK_URL else 'Disabled'}")
    _log_print(f"[CONFIG] Crash Webhook: {'Enabled' if ENABLE_DISCORD_WEBHOOK and ERROR_DISCORD_WEBHOOK else 'Disabled'}")
    
    try:
        bot.run(DISCORD_BOT_TOKEN)
    except KeyboardInterrupt:
        _log_print("\n[STOP] Bot stopped by user")
    except Exception as e:
        _log_print(f"[ERROR] Bot crashed: {e}")
        raise


if __name__ == "__main__":
    try:
        run_bot()
    except Exception as e:
        handle_unhandled_exception(e)
