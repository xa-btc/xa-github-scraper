"""Side-effect-free GitHub credential loading and in-memory token selection."""

import math
import time
from threading import Lock


def load_token_entries(values: dict[str, str]) -> list[tuple[str, str]]:
    """Return unique (slot name, secret) pairs without reading files or logging secrets.

    GITHUB_TOKEN_1 selects the ten-slot format, even when blank. Older .env
    files without it retain GITHUB_TOKEN plus GITHUB_TOKEN_2 through _19.
    """
    names = ([f"GITHUB_TOKEN_{i}" for i in range(1, 11)] if "GITHUB_TOKEN_1" in values
             else ["GITHUB_TOKEN", *[f"GITHUB_TOKEN_{i}" for i in range(2, 20)]])
    entries = []
    seen = set()
    for name in names:
        token = str(values.get(name) or "").strip()
        if token and token not in seen:
            entries.append((name, token))
            seen.add(token)
    return entries


class TokenPool:
    """Thread-safe selection; rejected credentials stay disabled until restart."""

    def __init__(self, tokens: list[str], rotation_enabled: bool = False,
                 slot_names: dict[str, str] | None = None):
        self.tokens = list(dict.fromkeys(t.strip() for t in tokens if t and t.strip()))
        self.rotation_enabled = rotation_enabled
        self.current_index = 0
        self.token_status = {t: {"remaining": None, "reset_time": None, "failed": False}
                             for t in self.tokens}
        self.slot_names = {token: (slot_names or {}).get(token, f"token slot {i}")
                           for i, token in enumerate(self.tokens, 1)}
        self.lock = Lock()

    def slot_name(self, token: str) -> str:
        return self.slot_names.get(token, "unknown token slot")

    def has_usable_credentials(self) -> bool:
        """A cooling-down credential remains usable; an HTTP401-rejected one does not."""
        with self.lock:
            return any(not status["failed"] for status in self.token_status.values())

    def get_token(self) -> tuple[str | None, int]:
        with self.lock:
            now = time.time()
            soonest_wait = None
            start = self.current_index if self.rotation_enabled else 0
            for offset in range(len(self.tokens)):
                index = (start + offset) % len(self.tokens)
                token = self.tokens[index]
                status = self.token_status[token]
                if status["failed"]:
                    continue
                reset = status["reset_time"]
                if reset and now < reset:
                    wait = max(1, math.ceil(reset - now))
                    soonest_wait = wait if soonest_wait is None else min(soonest_wait, wait)
                    continue
                status["reset_time"] = None
                if self.rotation_enabled:
                    self.current_index = (index + 1) % len(self.tokens)
                return token, 0
            return None, soonest_wait or 0

    def update_rate_limit(self, token: str, remaining: int | None, reset_timestamp: int | None):
        with self.lock:
            if token not in self.token_status:
                return
            status = self.token_status[token]
            status["remaining"] = remaining
            if remaining == 0 and reset_timestamp:
                status["reset_time"] = reset_timestamp
            elif remaining is not None and remaining > 0:
                if not status["reset_time"] or status["reset_time"] <= time.time():
                    status["reset_time"] = None
            elif reset_timestamp:
                status["reset_time"] = reset_timestamp

    def defer_token(self, token: str, wait_seconds: int):
        with self.lock:
            if token in self.token_status:
                status = self.token_status[token]
                status["reset_time"] = max(status["reset_time"] or 0,
                                           time.time() + max(1, int(wait_seconds)))

    def mark_failed(self, token: str) -> bool:
        """Return true once per rejected credential, including concurrent requests."""
        with self.lock:
            if token not in self.token_status or self.token_status[token]["failed"]:
                return False
            self.token_status[token]["failed"] = True
            return True
