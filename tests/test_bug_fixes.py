"""Regression tests for the code-review fixes applied to discord_bot.py.

Covers the pure/importable logic of the security & correctness fixes so they
don't silently regress. Mirrors the import approach in test_discord_routes.py.
"""
import asyncio
import importlib.util
import inspect
import logging
import unittest
from pathlib import Path


MODULE_PATH = Path(__file__).resolve().parents[1] / "discord_bot.py"


def load_discord_bot_module():
    spec = importlib.util.spec_from_file_location("discord_bot_under_test_fixes", MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class RepoNameValidationTests(unittest.TestCase):
    """review #9 — normalize_repo_name rejects injection / path traversal."""

    @classmethod
    def setUpClass(cls):
        cls.mod = load_discord_bot_module()

    def norm(self, repo):
        # Call through the class so the @staticmethod isn't re-bound with `self`.
        return self.mod.GitHubMonitor.normalize_repo_name(repo)

    def test_valid_repos_pass(self):
        self.assertEqual(self.norm("django/django"), "django/django")
        self.assertEqual(self.norm("https://github.com/django/django.git"), "django/django")
        self.assertEqual(self.norm("owner/repo.name-1_2"), "owner/repo.name-1_2")

    def test_extra_path_segments_dropped(self):
        self.assertEqual(self.norm("owner/repo/pull/1"), "owner/repo")
        self.assertEqual(self.norm("https://github.com/owner/repo/tree/main"), "owner/repo")

    def test_injection_and_traversal_rejected(self):
        self.assertEqual(self.norm("owner/x?per_page=100&foo="), "")
        self.assertEqual(self.norm("owner/.."), "")
        self.assertEqual(self.norm("owner/../bar"), "")
        self.assertEqual(self.norm("owner/a b"), "")  # space


class AuthFailClosedTests(unittest.TestCase):
    """review #4 — is_authorized fails closed when AUTHORIZED_USERS is empty."""

    @classmethod
    def setUpClass(cls):
        cls.mod = load_discord_bot_module()

    def setUp(self):
        self._saved = (self.mod.AUTHORIZED_USERS, self.mod.ALLOW_UNCONFIGURED_AUTH)

    def tearDown(self):
        self.mod.AUTHORIZED_USERS, self.mod.ALLOW_UNCONFIGURED_AUTH = self._saved

    def test_empty_users_denies_by_default(self):
        self.mod.AUTHORIZED_USERS = set()
        self.mod.ALLOW_UNCONFIGURED_AUTH = False
        self.assertFalse(self.mod.is_authorized(123))

    def test_empty_users_opt_in_allows(self):
        self.mod.AUTHORIZED_USERS = set()
        self.mod.ALLOW_UNCONFIGURED_AUTH = True
        self.assertTrue(self.mod.is_authorized(123))

    def test_configured_users_enforced(self):
        self.mod.AUTHORIZED_USERS = {5}
        self.mod.ALLOW_UNCONFIGURED_AUTH = False
        self.assertTrue(self.mod.is_authorized(5))
        self.assertFalse(self.mod.is_authorized(6))


class LoggingShimTests(unittest.TestCase):
    """review #6 — _log_print maps bracket tags to logging levels."""

    @classmethod
    def setUpClass(cls):
        cls.mod = load_discord_bot_module()

    def _capture(self, message):
        records = []

        class _Cap(logging.Handler):
            def emit(self, record):
                records.append(record)

        handler = _Cap()
        self.mod.logger.addHandler(handler)
        try:
            self.mod._log_print(message)
        finally:
            self.mod.logger.removeHandler(handler)
        return records[-1].levelno

    def test_tag_to_level_mapping(self):
        self.assertEqual(self._capture("[API ERROR] boom"), logging.ERROR)
        self.assertEqual(self._capture("[DB WARN] slow"), logging.WARNING)
        self.assertEqual(self._capture("[CRITICAL ERROR] dead"), logging.CRITICAL)
        self.assertEqual(self._capture("[MONITOR] Done"), logging.INFO)
        self.assertEqual(self._capture("plain text"), logging.INFO)


class PathScrubTests(unittest.TestCase):
    """review #19 — crash tracebacks redact local paths before leaving the host."""

    @classmethod
    def setUpClass(cls):
        cls.mod = load_discord_bot_module()

    def test_home_and_script_dir_redacted(self):
        home = str(Path.home())
        text = f"Traceback: {home}/secret/path/file.py line 5"
        scrubbed = self.mod._scrub_sensitive_paths(text)
        self.assertNotIn(home, scrubbed)
        self.assertIn("<redacted>", scrubbed)

    def test_empty_safe(self):
        self.assertEqual(self.mod._scrub_sensitive_paths(""), "")


class LanguageDetectionTests(unittest.TestCase):
    """review #17 — Chinese is no longer misdetected as Japanese."""

    @classmethod
    def setUpClass(cls):
        cls.mod = load_discord_bot_module()
        cls.svc = cls.mod.TranslationService()

    def _detect(self, text):
        fn = self.svc.detect_language
        if inspect.iscoroutinefunction(fn):
            return asyncio.run(fn(text))
        return fn(text)

    def test_cjk_detection(self):
        self.assertEqual(self._detect("修复了一个错误"), "zh")   # Han-only -> Chinese
        self.assertEqual(self._detect("ありがとうございます"), "ja")  # kana -> Japanese
        self.assertEqual(self._detect("안녕하세요"), "ko")
        self.assertEqual(self._detect("fix a bug"), "en")


if __name__ == "__main__":
    unittest.main()
