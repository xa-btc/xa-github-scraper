import importlib.util
from pathlib import Path
import unittest


MODULE_PATH = Path(__file__).resolve().parents[1] / "discord_bot.py"


def load_discord_bot_module():
    spec = importlib.util.spec_from_file_location("discord_bot_under_test", MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class DiscordRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mod = load_discord_bot_module()

    def test_normal_pr_statuses_use_pr_feed(self):
        for status in ("new", "updated", "open", "rejected"):
            with self.subTest(status=status):
                channel_id, webhook_url, route_label, _ = self.mod.bot.get_pr_delivery_route(status)
                self.assertEqual(route_label, "#pr-feed")
                self.assertEqual(channel_id, self.mod.CHANNEL_PR_FEED)
                self.assertEqual(webhook_url, self.mod.PR_DISCORD_WEBHOOK_URL)

    def test_deleted_pr_route_never_resolves_to_pr_feed(self):
        channel_id, webhook_url, route_label, _ = self.mod.bot.get_pr_delivery_route("deleted")
        self.assertEqual(route_label, "#deleted-prs")
        self.assertNotEqual(channel_id, self.mod.CHANNEL_PR_FEED)
        self.assertNotEqual(webhook_url, self.mod.PR_DISCORD_WEBHOOK_URL)

    def test_conflicting_deleted_pr_route_is_disabled(self):
        original_values = {
            name: getattr(self.mod, name)
            for name in (
                "CHANNEL_PR_FEED",
                "CHANNEL_DELETED_PRS",
                "PR_DISCORD_WEBHOOK_URL",
                "DELETED_PRS_DISCORD_WEBHOOK_URL",
                "DELETED_PRS_CHANNEL_CONFLICTS_PR_FEED",
                "DELETED_PRS_WEBHOOK_CONFLICTS_PR_FEED",
            )
        }
        try:
            self.mod.CHANNEL_PR_FEED = 123
            self.mod.CHANNEL_DELETED_PRS = 123
            self.mod.PR_DISCORD_WEBHOOK_URL = "https://discord.com/api/webhooks/111/token"
            self.mod.DELETED_PRS_DISCORD_WEBHOOK_URL = self.mod.PR_DISCORD_WEBHOOK_URL
            self.mod.DELETED_PRS_CHANNEL_CONFLICTS_PR_FEED = True
            self.mod.DELETED_PRS_WEBHOOK_CONFLICTS_PR_FEED = True

            channel_id, webhook_url, route_label, _ = self.mod.bot.get_pr_delivery_route("deleted")
            self.assertEqual(route_label, "#deleted-prs")
            self.assertIsNone(channel_id)
            self.assertEqual(webhook_url, "")
        finally:
            for name, value in original_values.items():
                setattr(self.mod, name, value)

    def test_merged_pr_uses_merge_route_when_configured(self):
        channel_id, webhook_url, route_label, _ = self.mod.bot.get_pr_delivery_route("merged")
        if self.mod.CHANNEL_PR_MERGES or self.mod.PR_MERGES_DISCORD_WEBHOOK_URL:
            self.assertEqual(route_label, "#pr-merges")
            self.assertEqual(channel_id, self.mod.CHANNEL_PR_MERGES)
            self.assertEqual(webhook_url, self.mod.PR_MERGES_DISCORD_WEBHOOK_URL)
        else:
            self.assertEqual(route_label, "#pr-feed")


if __name__ == "__main__":
    unittest.main()
