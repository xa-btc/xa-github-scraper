import json
import os
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone, timedelta
from enum import Enum
from pathlib import Path
from threading import local
from typing import Optional

import requests
from scanner_config import load_settings, pr_alert_matches
from github_credentials import load_token_entries

# Thread-local storage for per-thread SQLite connections
_thread_local = local()


settings = load_settings(Path(__file__).resolve().parent)
GITHUB_TOKEN_POOL = [token for _, token in load_token_entries(settings)]
GITHUB_TOKEN = GITHUB_TOKEN_POOL[0] if GITHUB_TOKEN_POOL else ""
SCANNER_NAME = settings.get("SCANNER_NAME", "GitHub Repo Monitor")
PR_FEED_NAME = settings.get("PR_FEED_NAME", SCANNER_NAME)
PR_ALERT_TERMS = [word.strip() for word in settings.get("PR_ALERT_TERMS", "").split(";") if word.strip()]
PROFILE_REPOS = [repo.strip() for repo in settings.get("REPOSITORIES", "").split(";") if repo.strip()]
REPO_LIST_FILE = Path(__file__).resolve().parent / settings.get("REPO_LIST_FILE", "repositories.txt")
DB_FILE = Path(__file__).resolve().parent / settings.get("DB_FILE", "db/repo_monitor.db")
DISCORD_WEBHOOK_URL = settings.get("DISCORD_WEBHOOK_URL", "")
PR_DISCORD_WEBHOOK = settings.get("PR_DISCORD_WEBHOOK", "")
POLL_INTERVAL_SECONDS = int(settings.get("POLL_INTERVAL_SECONDS", 120))
MAX_WORKERS = int(settings.get("MAX_WORKERS", 10))
MAX_REPOS_PER_BATCH = 100
GITHUB_API_BASE = "https://api.github.com"
SEARCH_URL = GITHUB_API_BASE + "/search/code"
DISCOVERY_QUERY = settings.get("DISCOVERY_QUERY", "")
DISCOVERY_ENABLED = settings.get("DISCOVERY_ENABLED", "false").lower() in {"1", "true", "yes", "on"}
DISCOVERY_INTERVAL_HOURS = int(settings.get("DISCOVERY_INTERVAL_HOURS", 1))
PR_MONITORING_ENABLED = settings.get("PR_MONITORING_ENABLED", "true").lower() in {"1", "true", "yes", "on"}


class TokenPool:
    """Manages a pool of GitHub tokens with round-robin rotation and rate limit handling."""
    
    def __init__(self, tokens: list[str]):
        self.tokens = [t for t in tokens if t]  # Filter out empty tokens
        self.current_index = 0
        self.token_status = {t: {"remaining": None, "reset_time": None, "failed": False} for t in self.tokens}
        self._lock = local()
    
    def get_token(self) -> str | None:
        """Get the next available token using round-robin."""
        if not self.tokens:
            return None
        
        # Try to find an available token
        for _ in range(len(self.tokens)):
            token = self.tokens[self.current_index]
            self.current_index = (self.current_index + 1) % len(self.tokens)
            
            status = self.token_status[token]
            
            # Check if token is rate limited
            if status["reset_time"] and datetime.now(timezone.utc).timestamp() < status["reset_time"]:
                continue
            
            # Check if token has failed permanently
            if status["failed"]:
                continue
            
            return token
        
        # All tokens rate limited or failed, return primary anyway
        return self.tokens[0] if self.tokens else None
    
    def update_rate_limit(self, token: str, remaining: int | None, reset_timestamp: int | None):
        """Update rate limit info for a token."""
        if token in self.token_status:
            self.token_status[token]["remaining"] = remaining
            if reset_timestamp:
                self.token_status[token]["reset_time"] = reset_timestamp
    
    def mark_failed(self, token: str):
        """Mark a token as permanently failed (e.g., invalid credentials)."""
        if token in self.token_status:
            self.token_status[token]["failed"] = True
    
    def get_stats(self) -> dict:
        """Get current token pool statistics."""
        return {
            "total": len(self.tokens),
            "available": sum(1 for t in self.tokens if not self.token_status[t]["failed"]),
            "rate_limited": sum(1 for t in self.tokens 
                              if self.token_status[t]["reset_time"] 
                              and datetime.now(timezone.utc).timestamp() < self.token_status[t]["reset_time"]),
        }


# Initialize token pool
token_pool = TokenPool(GITHUB_TOKEN_POOL)

HEADERS = {
    "Authorization": f"Bearer {GITHUB_TOKEN}",
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
    "User-Agent": "github-repo-monitor",
}

DB_SCHEMA = """
CREATE TABLE IF NOT EXISTS repo_state (
    repo_full_name TEXT PRIMARY KEY,
    last_commit_sha TEXT,
    last_commit_msg TEXT,
    last_commit_author TEXT,
    last_commit_date TEXT,
    last_checked_at TEXT NOT NULL,
    first_seen_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sent_notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_full_name TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    sent_at TEXT NOT NULL,
    discord_message_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_notifications_repo_commit 
    ON sent_notifications (repo_full_name, commit_sha);

CREATE TABLE IF NOT EXISTS discovery_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_discovery_at TEXT,
    total_discovered INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS known_repos (
    repo_full_name TEXT PRIMARY KEY,
    discovered_at TEXT NOT NULL,
    is_tracked INTEGER DEFAULT 1
);

CREATE TABLE IF NOT EXISTS pr_state (
    repo_full_name TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    pr_title TEXT,
    pr_author TEXT,
    pr_state TEXT,  -- open, closed
    pr_merged INTEGER DEFAULT 0,
    pr_url TEXT,
    created_at TEXT,
    updated_at TEXT,
    last_checked_at TEXT NOT NULL,
    PRIMARY KEY (repo_full_name, pr_number)
);

CREATE INDEX IF NOT EXISTS idx_pr_state_repo ON pr_state (repo_full_name);

CREATE TABLE IF NOT EXISTS pr_notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_full_name TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    notification_type TEXT NOT NULL,  -- new, merged, rejected, updated
    sent_at TEXT NOT NULL
);
"""


class CommitType(Enum):
    """Commit type for Discord embed color coding."""
    NORMAL = "normal"      # Blue - regular commit
    NEW_REPO = "new_repo"  # Green - newly discovered repo
    DELETE = "delete"      # Red - file deletions
    ROLLBACK = "rollback"  # Orange - rolled back commits
    UPDATE = "update"      # Purple - significant updates


class PRStatus(Enum):
    """PR status for Discord embed color coding."""
    NEW = "new"              # Purple - new PR opened
    MERGED = "merged"        # Silver - PR merged/accepted
    REJECTED = "rejected"    # Black - PR closed without merge
    UPDATED = "updated"      # Blue - PR updated (new commits, comments)


@dataclass
class CommitInfo:
    sha: str
    message: str
    author: str
    date: str
    url: str
    commit_type: CommitType = CommitType.NORMAL
    stats: dict = field(default_factory=dict)  # additions, deletions, changes


@dataclass
class PRInfo:
    number: int
    title: str
    author: str
    state: str  # open, closed
    merged: bool
    url: str
    body: str
    created_at: str
    updated_at: str
    comments_count: int = 0
    pr_status: PRStatus = PRStatus.NEW


def get_thread_db(db_path: Path):
    """Get or create thread-local SQLite connection."""
    if not hasattr(_thread_local, 'conn') or _thread_local.conn is None:
        _thread_local.conn = sqlite3.connect(db_path)
        _thread_local.conn.executescript(DB_SCHEMA)
        _thread_local.conn.commit()
    return _thread_local.conn


def get_thread_session(token: str | None = None):
    """Get or create thread-local requests session with specific token."""
    if not hasattr(_thread_local, 'session') or _thread_local.session is None:
        _thread_local.session = requests.Session()
    
    # Update Authorization header with the provided token
    if token:
        _thread_local.session.headers["Authorization"] = f"Bearer {token}"
    else:
        # Use token from pool if no specific token provided
        pool_token = token_pool.get_token()
        if pool_token:
            _thread_local.session.headers["Authorization"] = f"Bearer {pool_token}"
    
    # Ensure other headers are set
    for key, value in HEADERS.items():
        if key != "Authorization":
            _thread_local.session.headers[key] = value
    
    return _thread_local.session


class RepoMonitor:
    def __init__(self):
        self.db_path = Path(DB_FILE)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # Create initial connection for main thread
        self._init_db()
        # Main thread session (will use token pool)
        self._session = requests.Session()
        self._update_session_token()
    
    def _update_session_token(self):
        """Update session with current token from pool."""
        token = token_pool.get_token()
        if token:
            self._session.headers["Authorization"] = f"Bearer {token}"
        for key, value in HEADERS.items():
            if key != "Authorization":
                self._session.headers[key] = value

    def _init_db(self):
        """Initialize database schema."""
        conn = sqlite3.connect(self.db_path)
        conn.executescript(DB_SCHEMA)
        conn.commit()
        conn.close()

    def _get_db(self):
        """Get database connection for current thread."""
        return get_thread_db(self.db_path)

    def _get_session(self, rotate_token: bool = False):
        """Get requests session for current thread, optionally rotating token."""
        if rotate_token:
            self._update_session_token()
        return self._session
    
    def _update_rate_limit_from_response(self, response: requests.Response):
        """Update token pool with rate limit info from response headers."""
        # Get current token from Authorization header
        auth_header = self._session.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return
        
        token = auth_header[7:]  # Remove "Bearer " prefix
        
        # Parse rate limit headers
        remaining = response.headers.get("X-RateLimit-Remaining")
        reset_time = response.headers.get("X-RateLimit-Reset")
        
        if remaining is not None:
            remaining_int = int(remaining)
            reset_timestamp = int(reset_time) if reset_time else None
            
            token_pool.update_rate_limit(token, remaining_int, reset_timestamp)
            
            # If we're running low on requests, rotate to next token
            if remaining_int < 10:
                print(f"[TOKEN] Token nearing rate limit ({remaining_int} remaining), rotating...")
                self._update_session_token()
    
    def _make_api_request(self, url: str, params: dict | None = None, timeout: int = 30, max_retries: int = 3) -> requests.Response | None:
        """Make API request with automatic token rotation on rate limit."""
        for attempt in range(max_retries):
            try:
                session = self._get_session()
                resp = session.get(url, params=params, timeout=timeout)
                
                # Update rate limit tracking
                self._update_rate_limit_from_response(resp)
                
                # Handle rate limiting (403 or 429)
                if resp.status_code in (403, 429):
                    retry_after = resp.headers.get("Retry-After")
                    if retry_after:
                        wait_time = int(retry_after)
                        print(f"[RATE LIMIT] Hit rate limit, waiting {wait_time}s...")
                        time.sleep(wait_time)
                    else:
                        # Rotate token and retry immediately
                        print(f"[RATE LIMIT] Rotating token and retrying...")
                        self._update_session_token()
                    continue
                
                return resp
                
            except requests.exceptions.RequestException as e:
                print(f"[API ERROR] Request failed (attempt {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)  # Exponential backoff
                else:
                    return None
        
        return None

    def load_repos(self) -> list[str]:
        """Load repo list from file."""
        repo_file = Path(REPO_LIST_FILE)
        lines = repo_file.read_text(encoding="utf-8-sig").splitlines() if repo_file.exists() else []
        repos = list(dict.fromkeys(repo.strip() for repo in [*PROFILE_REPOS, *lines] if repo.strip() and not repo.lstrip().startswith("#")))
        print(f"[INFO] Loaded {len(repos)} repos from {repo_file}")
        return repos

    def get_latest_commit(self, repo: str) -> Optional[CommitInfo]:
        """Get the latest commit for a repo."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/commits"
        
        resp = self._make_api_request(url, params={"per_page": 1}, timeout=30)
        if resp is None:
            return None
        
        if resp.status_code == 404:
            print(f"[WARN] Repo not found (might be private/deleted): {repo}")
            return None
        if resp.status_code != 200:
            print(f"[WARN] Failed to fetch commits for {repo}: {resp.status_code}")
            return None
        
        try:
            commits = resp.json()
            if not commits:
                return None
            
            commit = commits[0]
            return CommitInfo(
                sha=commit["sha"][:12],
                message=commit["commit"]["message"].split("\n")[0][:100],
                author=commit["commit"]["author"]["name"][:50],
                date=commit["commit"]["author"]["date"],
                url=commit["html_url"]
            )
        except Exception as e:
            print(f"[ERROR] Exception parsing commit for {repo}: {e}")
            return None

    def get_repo_state(self, repo: str) -> Optional[dict]:
        """Get stored state for a repo."""
        conn = self._get_db()
        cursor = conn.execute(
            "SELECT * FROM repo_state WHERE repo_full_name = ?",
            (repo,)
        )
        row = cursor.fetchone()
        if row:
            cols = [desc[0] for desc in cursor.description]
            return dict(zip(cols, row))
        return None

    def update_repo_state(self, repo: str, commit: CommitInfo):
        """Update stored state for a repo."""
        now = datetime.now(timezone.utc).isoformat()
        conn = self._get_db()
        conn.execute(
            """INSERT INTO repo_state 
               (repo_full_name, last_commit_sha, last_commit_msg, last_commit_author, last_commit_date, last_checked_at, first_seen_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(repo_full_name) DO UPDATE SET
               last_commit_sha=excluded.last_commit_sha,
               last_commit_msg=excluded.last_commit_msg,
               last_commit_author=excluded.last_commit_author,
               last_commit_date=excluded.last_commit_date,
               last_checked_at=excluded.last_checked_at""",
            (repo, commit.sha, commit.message, commit.author, commit.date, now, now)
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

    def record_notification(self, repo: str, sha: str, message_id: Optional[str] = None):
        """Record that we sent a notification."""
        now = datetime.now(timezone.utc).isoformat()
        conn = self._get_db()
        conn.execute(
            "INSERT INTO sent_notifications (repo_full_name, commit_sha, sent_at, discord_message_id) VALUES (?, ?, ?, ?)",
            (repo, sha, now, message_id)
        )
        conn.commit()

    def get_commit_details(self, repo: str, sha: str) -> tuple[list[str], dict, CommitType]:
        """Get files, stats, and commit type from a commit."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/commits/{sha}"
        
        resp = self._make_api_request(url, timeout=30)
        if resp is None or resp.status_code != 200:
            return [], {}, CommitType.NORMAL
        
        try:
            data = resp.json()
            files = data.get("files", [])
            filenames = [f.get("filename", "") for f in files if f.get("filename")]
            
            # Calculate stats
            stats = {
                "additions": sum(f.get("additions", 0) for f in files),
                "deletions": sum(f.get("deletions", 0) for f in files),
                "changes": sum(f.get("changes", 0) for f in files),
                "total_files": len(files)
            }
            
            # Detect commit type based on message and stats
            commit_type = self._detect_commit_type(data.get("commit", {}).get("message", ""), stats)
            
            return filenames, stats, commit_type
        except Exception:
            return [], {}, CommitType.NORMAL

    def _detect_commit_type(self, message: str, stats: dict) -> CommitType:
        """Detect commit type based on message content and file stats."""
        msg_lower = message.lower()
        
        # Check for rollback/revert keywords
        if any(kw in msg_lower for kw in ["revert", "rollback", "undo", "reset", "restore"]):
            return CommitType.ROLLBACK
        
        # Check for delete keywords
        if any(kw in msg_lower for kw in ["delete", "remove", "drop", "clean", "prune", "purge"]):
            return CommitType.DELETE
        
        # Check for significant deletions vs additions
        if stats.get("deletions", 0) > stats.get("additions", 0) * 2 and stats.get("deletions", 0) > 50:
            return CommitType.DELETE
        
        # Check for large updates
        if stats.get("changes", 0) > 100 or stats.get("total_files", 0) > 10:
            return CommitType.UPDATE
        
        return CommitType.NORMAL

    def _get_color_for_commit_type(self, commit_type: CommitType) -> int:
        """Get Discord embed color for commit type."""
        colors = {
            CommitType.NORMAL: 0x00BFFF,    # Deep sky blue
            CommitType.NEW_REPO: 0x00FF00,  # Green
            CommitType.DELETE: 0xFF0000,    # Red
            CommitType.ROLLBACK: 0xFFA500,  # Orange
            CommitType.UPDATE: 0x9B59B6,    # Purple
        }
        return colors.get(commit_type, 0x00BFFF)

    def _get_emoji_for_commit_type(self, commit_type: CommitType) -> str:
        """Get emoji for commit type."""
        emojis = {
            CommitType.NORMAL: "📝",
            CommitType.NEW_REPO: "🆕",
            CommitType.DELETE: "🗑️",
            CommitType.ROLLBACK: "↩️",
            CommitType.UPDATE: "🔄",
        }
        return emojis.get(commit_type, "📝")

    def send_discord_notification(self, repo: str, commit: CommitInfo, is_new_repo: bool = False) -> bool:
        """Send Discord webhook notification for a new commit."""
        if not DISCORD_WEBHOOK_URL:
            print(f"[SKIP] No Discord webhook configured, would notify: {repo} @ {commit.sha}")
            return False

        # Get commit details including files, stats, and type
        files, stats, detected_type = self.get_commit_details(repo, commit.sha)
        
        # Override type if this is a new repo
        if is_new_repo:
            commit.commit_type = CommitType.NEW_REPO
        else:
            commit.commit_type = detected_type
        
        files_text = ""
        if files:
            # Show first 5 files, indicate if more
            shown = files[:5]
            files_text = "\n".join([f"`{f}`" for f in shown])
            if len(files) > 5:
                files_text += f"\n... and {len(files) - 5} more files"
        else:
            files_text = "*No file information available*"

        # Parse repo name for cleaner display
        repo_parts = repo.split("/")
        username = repo_parts[0] if len(repo_parts) > 0 else "Unknown"
        project = repo_parts[1] if len(repo_parts) > 1 else repo

        # Get color and emoji based on commit type
        color = self._get_color_for_commit_type(commit.commit_type)
        emoji = self._get_emoji_for_commit_type(commit.commit_type)
        
        # Build type-specific description
        type_descriptions = {
            CommitType.NORMAL: f"New commit by **{commit.author}**",
            CommitType.NEW_REPO: f"🆕 **New Repository Discovered!**\nFirst commit by **{commit.author}**",
            CommitType.DELETE: f"🗑️ **Deletions detected** by **{commit.author}**",
            CommitType.ROLLBACK: f"↩️ **Rollback/Revert** by **{commit.author}**",
            CommitType.UPDATE: f"🔄 **Major Update** by **{commit.author}**",
        }
        description = type_descriptions.get(commit.commit_type, type_descriptions[CommitType.NORMAL])

        # Add stats field if available
        fields = [
            {
                "name": "👤 User",
                "value": f"[{username}](https://github.com/{username})",
                "inline": True
            },
            {
                "name": "📁 Project",
                "value": f"[{project}](https://github.com/{repo})",
                "inline": True
            },
            {
                "name": "🔖 Commit",
                "value": f"[`{commit.sha}`]({commit.url})",
                "inline": True
            },
            {
                "name": "💬 Message",
                "value": f"> {commit.message or 'No message'}"[:500],
                "inline": False
            },
            {
                "name": f"📂 Files Changed ({len(files)})",
                "value": files_text[:1000],
                "inline": False
            }
        ]
        
        # Add stats if available
        if stats.get("total_files"):
            stats_text = f"+{stats.get('additions', 0)} / -{stats.get('deletions', 0)} / ~{stats.get('changes', 0)}"
            fields.append({
                "name": "📊 Stats (+/-/~)",
                "value": f"`{stats_text}`",
                "inline": True
            })

        # Generate zip download link
        zip_url = f"https://github.com/{repo}/archive/{commit.sha}.zip"
        
        # Add download field
        fields.append({
            "name": "📦 Download",
            "value": f"[Click here to download ZIP]({zip_url})",
            "inline": False
        })

        embed = {
            "title": f"{emoji} {project}",
            "description": description,
            "url": commit.url,
            "color": color,
            "fields": fields,
            "timestamp": commit.date,
            "footer": {
                "text": f"{SCANNER_NAME} • {repo}"
            }
        }

        payload = {
            "username": f"🔔 {SCANNER_NAME}",
            "avatar_url": "https://github.githubassets.com/images/modules/logos_page/GitHub-Mark.png",
            "embeds": [embed]
        }

        try:
            resp = requests.post(DISCORD_WEBHOOK_URL, json=payload, timeout=30)
            if resp.status_code in (200, 204):
                self.record_notification(repo, commit.sha, str(resp.status_code))
                print(f"[DISCORD] Sent notification for {repo} @ {commit.sha}")
                return True
            else:
                print(f"[DISCORD] Failed to send: {resp.status_code} {resp.text[:200]}")
                return False
        except Exception as e:
            print(f"[DISCORD] Exception sending notification: {e}")
            return False

    # ========== PR MONITORING METHODS ==========

    def get_repo_prs(self, repo: str, state: str = "all") -> list[PRInfo]:
        """Get all PRs for a repository."""
        url = f"{GITHUB_API_BASE}/repos/{repo}/pulls"
        prs = []
        page = 1
        per_page = 100
        
        while page <= 5:  # Limit to 5 pages (500 PRs max)
            resp = self._make_api_request(
                url, 
                params={"state": state, "per_page": per_page, "page": page},
                timeout=30
            )
            
            if resp is None:
                return []
            
            if resp.status_code == 404:
                return []
            if resp.status_code != 200:
                print(f"[PR] Failed to fetch PRs for {repo}: {resp.status_code}")
                return []
            
            try:
                data = resp.json()
                if not data:
                    break
                
                for pr in data:
                    prs.append(PRInfo(
                        number=pr["number"],
                        title=pr["title"],
                        author=pr["user"]["login"],
                        state=pr["state"],
                        merged=pr.get("merged", False),
                        url=pr["html_url"],
                        body=pr.get("body", "")[:500],
                        created_at=pr["created_at"],
                        updated_at=pr["updated_at"],
                        comments_count=pr.get("comments", 0)
                    ))
                
                if len(data) < per_page:
                    break
                page += 1
            except Exception as e:
                print(f"[PR] Exception parsing PRs for {repo}: {e}")
                break
        
        return prs

    def get_pr_state(self, repo: str, pr_number: int) -> Optional[dict]:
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

    def update_pr_state(self, repo: str, pr: PRInfo):
        """Update stored PR state in database."""
        now = datetime.now(timezone.utc).isoformat()
        conn = self._get_db()
        conn.execute(
            """INSERT INTO pr_state 
               (repo_full_name, pr_number, pr_title, pr_author, pr_state, pr_merged, 
                pr_url, created_at, updated_at, last_checked_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(repo_full_name, pr_number) DO UPDATE SET
               pr_title=excluded.pr_title,
               pr_state=excluded.pr_state,
               pr_merged=excluded.pr_merged,
               updated_at=excluded.updated_at,
               last_checked_at=excluded.last_checked_at""",
            (repo, pr.number, pr.title, pr.author, pr.state, int(pr.merged), 
             pr.url, pr.created_at, pr.updated_at, now)
        )
        conn.commit()

    def was_pr_notification_sent(self, repo: str, pr_number: int, notification_type: str) -> bool:
        """Check if a PR notification was already sent."""
        conn = self._get_db()
        cursor = conn.execute(
            "SELECT 1 FROM pr_notifications WHERE repo_full_name = ? AND pr_number = ? AND notification_type = ?",
            (repo, pr_number, notification_type)
        )
        return cursor.fetchone() is not None

    def record_pr_notification(self, repo: str, pr_number: int, notification_type: str):
        """Record that a PR notification was sent."""
        now = datetime.now(timezone.utc).isoformat()
        conn = self._get_db()
        conn.execute(
            "INSERT INTO pr_notifications (repo_full_name, pr_number, notification_type, sent_at) VALUES (?, ?, ?, ?)",
            (repo, pr_number, notification_type, now)
        )
        conn.commit()

    def _get_pr_color(self, status: PRStatus) -> int:
        """Get Discord embed color for PR status."""
        colors = {
            PRStatus.NEW: 0x9B59B6,      # Purple
            PRStatus.MERGED: 0xC0C0C0,   # Silver
            PRStatus.REJECTED: 0x000000, # Black
            PRStatus.UPDATED: 0x3498DB,  # Blue
        }
        return colors.get(status, 0x9B59B6)

    def _get_pr_emoji(self, status: PRStatus) -> str:
        """Get emoji for PR status."""
        emojis = {
            PRStatus.NEW: "🆕",
            PRStatus.MERGED: "✅",
            PRStatus.REJECTED: "❌",
            PRStatus.UPDATED: "📝",
        }
        return emojis.get(status, "🆕")

    def send_pr_discord_notification(self, repo: str, pr: PRInfo, status: PRStatus) -> bool:
        """Send Discord webhook notification for PR updates."""
        if not pr_alert_matches(PR_ALERT_TERMS, pr.title, pr.body):
            return False
        if not PR_DISCORD_WEBHOOK:
            print(f"[PR SKIP] No PR Discord webhook configured")
            return False

        # Parse repo name
        repo_parts = repo.split("/")
        username = repo_parts[0] if len(repo_parts) > 0 else "Unknown"
        project = repo_parts[1] if len(repo_parts) > 1 else repo

        color = self._get_pr_color(status)
        emoji = self._get_pr_emoji(status)

        # Status-specific descriptions
        descriptions = {
            PRStatus.NEW: f"New pull request opened by **{pr.author}**",
            PRStatus.MERGED: f"✅ **Pull request merged!** by **{pr.author}**",
            PRStatus.REJECTED: f"❌ **Pull request closed** by **{pr.author}**",
            PRStatus.UPDATED: f"📝 **Pull request updated** by **{pr.author}**",
        }
        description = descriptions.get(status, descriptions[PRStatus.NEW])

        fields = [
            {
                "name": "📁 Repository",
                "value": f"[{project}](https://github.com/{repo})",
                "inline": True
            },
            {
                "name": "👤 Author",
                "value": f"[{pr.author}](https://github.com/{pr.author})",
                "inline": True
            },
            {
                "name": "🔢 PR Number",
                "value": f"#{pr.number}",
                "inline": True
            },
            {
                "name": "📝 Title",
                "value": pr.title[:100] if pr.title else "No title",
                "inline": False
            },
            {
                "name": "💬 Description",
                "value": (pr.body[:300] + "...") if pr.body and len(pr.body) > 300 else (pr.body or "No description"),
                "inline": False
            },
            {
                "name": "💭 Comments",
                "value": str(pr.comments_count),
                "inline": True
            },
            {
                "name": "📊 Status",
                "value": f"{'Merged' if pr.merged else pr.state.capitalize()}",
                "inline": True
            }
        ]

        embed = {
            "title": f"{emoji} Pull Request #{pr.number}",
            "description": description,
            "url": pr.url,
            "color": color,
            "fields": fields,
            "timestamp": pr.updated_at,
            "footer": {
                "text": f"{PR_FEED_NAME} • {repo}"
            }
        }

        payload = {
            "username": f"🔔 {PR_FEED_NAME}",
            "avatar_url": "https://github.githubassets.com/images/modules/logos_page/GitHub-Mark.png",
            "embeds": [embed]
        }

        try:
            resp = requests.post(PR_DISCORD_WEBHOOK, json=payload, timeout=30)
            if resp.status_code in (200, 204):
                self.record_pr_notification(repo, pr.number, status.value)
                print(f"[PR DISCORD] Sent {status.value} notification for {repo} PR#{pr.number}")
                return True
            else:
                print(f"[PR DISCORD] Failed to send: {resp.status_code} {resp.text[:200]}")
                return False
        except Exception as e:
            print(f"[PR DISCORD] Exception sending notification: {e}")
            return False

    def check_prs_for_repo(self, repo: str) -> list[tuple[PRInfo, PRStatus]]:
        """Check PRs for a single repo. Returns list of (PRInfo, status) tuples."""
        if not PR_MONITORING_ENABLED:
            return []
        
        prs = self.get_repo_prs(repo)
        updates = []
        
        for pr in prs:
            stored = self.get_pr_state(repo, pr.number)
            
            if not stored:
                # New PR
                pr.pr_status = PRStatus.NEW
                self.update_pr_state(repo, pr)
                if not self.was_pr_notification_sent(repo, pr.number, "new"):
                    self.send_pr_discord_notification(repo, pr, PRStatus.NEW)
                updates.append((pr, PRStatus.NEW))
            else:
                # Check for status changes
                was_merged = bool(stored["pr_merged"])
                was_closed = stored["pr_state"] == "closed"
                
                if pr.merged and not was_merged:
                    # PR was merged
                    pr.pr_status = PRStatus.MERGED
                    self.update_pr_state(repo, pr)
                    if not self.was_pr_notification_sent(repo, pr.number, "merged"):
                        self.send_pr_discord_notification(repo, pr, PRStatus.MERGED)
                    updates.append((pr, PRStatus.MERGED))
                elif pr.state == "closed" and not was_closed and not pr.merged:
                    # PR was rejected/closed without merge
                    pr.pr_status = PRStatus.REJECTED
                    self.update_pr_state(repo, pr)
                    if not self.was_pr_notification_sent(repo, pr.number, "rejected"):
                        self.send_pr_discord_notification(repo, pr, PRStatus.REJECTED)
                    updates.append((pr, PRStatus.REJECTED))
                elif pr.updated_at != stored.get("updated_at"):
                    # PR was updated (new comments, commits, etc)
                    pr.pr_status = PRStatus.UPDATED
                    self.update_pr_state(repo, pr)
                    # Only notify on significant updates, not every comment
                    # You can adjust this logic based on your needs
                    updates.append((pr, PRStatus.UPDATED))
                else:
                    # No change, just update check time
                    self.update_pr_state(repo, pr)
        
        return updates

    def check_all_prs(self):
        """Check PRs for all repos in the list."""
        if not PR_MONITORING_ENABLED or not PR_DISCORD_WEBHOOK:
            return
        
        repos = self.load_repos()
        if not repos:
            return
        
        print(f"[PR] Checking PRs for {len(repos)} repos...")
        total_updates = 0
        
        for repo in repos:
            try:
                updates = self.check_prs_for_repo(repo)
                if updates:
                    total_updates += len(updates)
                    for pr, status in updates:
                        print(f"[PR {status.value.upper()}] {repo} PR#{pr.number}: {pr.title[:50]}")
            except Exception as e:
                print(f"[PR ERROR] {repo}: {e}")
        
        print(f"[PR DONE] Found {total_updates} PR updates")

    def check_repo(self, repo: str) -> bool:
        """Check a single repo for new commits. Returns True if new commit found."""
        current = self.get_latest_commit(repo)
        if not current:
            return False
        
        state = self.get_repo_state(repo)
        
        if not state:
            # First time seeing this repo
            self.update_repo_state(repo, current)
            print(f"[NEW REPO] {repo} @ {current.sha} by {current.author}: {current.message}")
            return False  # Don't notify on first discovery
        
        if state["last_commit_sha"] != current.sha:
            # New commit detected
            if not self.was_notification_sent(repo, current.sha):
                self.send_discord_notification(repo, current)
            self.update_repo_state(repo, current)
            print(f"[NEW COMMIT] {repo} @ {current.sha} by {current.author}: {current.message}")
            return True
        
        # No change, just update check time
        self.update_repo_state(repo, current)
        return False

    def _check_repo_wrapper(self, repo: str) -> tuple[str, bool, Optional[str]]:
        """Wrapper for thread pool execution. Returns (repo, is_new_commit, error)."""
        try:
            is_new = self.check_repo(repo)
            return (repo, is_new, None)
        except Exception as e:
            return (repo, False, str(e))

    def run_once(self):
        """Run a single monitoring pass using parallel workers."""
        repos = self.load_repos()
        if not repos:
            return
        
        new_commits = 0
        errors = 0
        total = len(repos)
        completed = 0
        
        print(f"[INFO] Checking {total} repos with {MAX_WORKERS} workers...")
        
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(self._check_repo_wrapper, repo): repo for repo in repos}
            
            for future in as_completed(futures):
                repo, is_new, error = future.result()
                completed += 1
                
                if error:
                    print(f"[{completed}/{total}] [ERROR] {repo}: {error}")
                    errors += 1
                elif is_new:
                    print(f"[{completed}/{total}] [NEW] {repo}")
                    new_commits += 1
        
        print(f"[DONE] Checked {total} repos, {new_commits} new commits, {errors} errors")

    def get_last_discovery_time(self) -> Optional[datetime]:
        """Get last discovery run time from database."""
        conn = self._get_db()
        cursor = conn.execute("SELECT last_discovery_at FROM discovery_state WHERE id = 1")
        row = cursor.fetchone()
        if row and row[0]:
            return datetime.fromisoformat(row[0])
        return None

    def update_discovery_time(self, new_repos: int = 0):
        """Update last discovery time and total discovered count."""
        now = datetime.now(timezone.utc).isoformat()
        conn = self._get_db()
        conn.execute(
            """INSERT INTO discovery_state (id, last_discovery_at, total_discovered)
               VALUES (1, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
               last_discovery_at = excluded.last_discovery_at,
               total_discovered = total_discovered + ?""",
            (now, new_repos, new_repos)
        )
        conn.commit()

    def load_known_repos(self) -> set[str]:
        """Load all known repos from database and file."""
        known = set(PROFILE_REPOS)
        
        # Load from database
        conn = self._get_db()
        cursor = conn.execute("SELECT repo_full_name FROM known_repos")
        for row in cursor.fetchall():
            known.add(row[0])
        
        # Load from file
        repo_file = Path(REPO_LIST_FILE)
        if repo_file.exists():
            for line in repo_file.read_text().splitlines():
                if line.strip():
                    known.add(line.strip())
        
        return known

    def add_known_repo(self, repo: str):
        """Add a repo to known repos database."""
        now = datetime.now(timezone.utc).isoformat()
        conn = self._get_db()
        conn.execute(
            """INSERT OR IGNORE INTO known_repos (repo_full_name, discovered_at, is_tracked)
               VALUES (?, ?, 1)""",
            (repo, now)
        )
        conn.commit()

    def save_repo_to_file(self, repo: str):
        """Append a new repo to the repo list file."""
        repo_file = Path(REPO_LIST_FILE)
        repo_file.parent.mkdir(parents=True, exist_ok=True)
        with open(repo_file, "a", encoding="utf-8") as f:
            f.write(f"{repo}\n")

    def discover_repos(self) -> list[str]:
        """Search GitHub for new repos matching the discovery query."""
        if not DISCOVERY_ENABLED or not DISCOVERY_QUERY.strip():
            return []
        
        print(f"[DISCOVERY] Searching for new repos with query: {DISCOVERY_QUERY}")
        known_repos = self.load_known_repos()
        new_repos = []
        
        page = 1
        per_page = 100
        max_pages = 10
        
        while page <= max_pages:
            params = {
                "q": DISCOVERY_QUERY,
                "per_page": per_page,
                "page": page
            }
            
            resp = self._make_api_request(SEARCH_URL, params=params, timeout=60)
            
            if resp is None:
                break
            
            if resp.status_code != 200:
                print(f"[DISCOVERY] Error: {resp.status_code} {resp.text[:200]}")
                break
            
            try:
                data = resp.json()
                items = data.get("items", [])
                
                if not items:
                    break
                
                for item in items:
                    repo = item.get("repository", {}).get("full_name")
                    if repo and repo not in known_repos:
                        new_repos.append(repo)
                        known_repos.add(repo)
                
                print(f"[DISCOVERY] Page {page}: found {len(items)} items, {len(new_repos)} new so far")
                
                if len(items) < per_page:
                    break
                
                page += 1
                time.sleep(2)  # Rate limiting
            except Exception as e:
                print(f"[DISCOVERY] Error parsing results: {e}")
                break
        
        # Save new repos
        if new_repos:
            for repo in new_repos:
                self.add_known_repo(repo)
                self.save_repo_to_file(repo)
            
            self.update_discovery_time(len(new_repos))
            print(f"[DISCOVERY] Found {len(new_repos)} new repos, added to tracking list")
            
            # Send notification for each new repo
            for repo in new_repos:
                self.notify_new_repo(repo)
        else:
            self.update_discovery_time(0)
            print("[DISCOVERY] No new repos found")
        
        # Print token pool stats
        stats = token_pool.get_stats()
        print(f"[TOKENS] Pool: {stats['available']}/{stats['total']} available, {stats['rate_limited']} rate-limited")
        
        return new_repos

    def notify_new_repo(self, repo: str):
        """Send a notification for a newly discovered repo."""
        # Get the latest commit for this repo
        commit = self.get_latest_commit(repo)
        if not commit:
            return
        
        # Mark as new repo type
        commit.commit_type = CommitType.NEW_REPO
        
        # Send notification
        self.send_discord_notification(repo, commit, is_new_repo=True)
        self.record_notification(repo, commit.sha, "new_repo")
        
        # Initialize repo state
        self.update_repo_state(repo, commit)
        print(f"[NEW REPO NOTIFIED] {repo}")

    def should_run_discovery(self) -> bool:
        """Check if discovery should run based on interval."""
        if not DISCOVERY_ENABLED or not DISCOVERY_QUERY.strip():
            return False
        
        last_run = self.get_last_discovery_time()
        if not last_run:
            return True
        
        interval = timedelta(hours=DISCOVERY_INTERVAL_HOURS)
        return datetime.now(timezone.utc) - last_run >= interval

    def run_continuous(self):
        """Run monitoring loop continuously with periodic discovery and PR monitoring."""
        print(f"[START] Starting continuous monitoring (interval: {POLL_INTERVAL_SECONDS}s)")
        print(f"[START] Discovery enabled: {DISCOVERY_ENABLED}, interval: {DISCOVERY_INTERVAL_HOURS}h")
        print(f"[START] PR monitoring enabled: {PR_MONITORING_ENABLED}, webhook: {'yes' if PR_DISCORD_WEBHOOK else 'no'}")
        
        # Run initial discovery
        if self.should_run_discovery():
            self.discover_repos()
        
        # Run initial PR check
        if PR_MONITORING_ENABLED:
            self.check_all_prs()
        
        last_discovery_check = time.time()
        last_pr_check = time.time()
        
        while True:
            # Run commit monitoring
            self.run_once()
            
            # Check if it's time for discovery
            if DISCOVERY_ENABLED and time.time() - last_discovery_check >= 60:
                if self.should_run_discovery():
                    self.discover_repos()
                last_discovery_check = time.time()
            
            # Check if it's time for PR monitoring (every 5 minutes)
            if PR_MONITORING_ENABLED and time.time() - last_pr_check >= 300:
                self.check_all_prs()
                last_pr_check = time.time()
            
            print(f"[SLEEP] Sleeping for {POLL_INTERVAL_SECONDS} seconds...")
            time.sleep(POLL_INTERVAL_SECONDS)


def main():
    if not GITHUB_TOKEN:
        print("[ERROR] GITHUB_TOKEN not configured")
        sys.exit(1)
    
    monitor = RepoMonitor()
    
    # Check for discovery-only mode
    if "--discover" in sys.argv or "-d" in sys.argv:
        monitor.discover_repos()
        return
    
    # Check for PR-only mode
    if "--prs" in sys.argv or "-p" in sys.argv:
        monitor.check_all_prs()
        return
    
    # Check if running in one-shot or continuous mode
    if "--once" in sys.argv or "-o" in sys.argv:
        monitor.run_once()
        # Also check PRs in one-shot mode if enabled
        if PR_MONITORING_ENABLED:
            monitor.check_all_prs()
    else:
        try:
            monitor.run_continuous()
        except KeyboardInterrupt:
            print("\n[STOP] Monitoring stopped by user")


if __name__ == "__main__":
    main()
