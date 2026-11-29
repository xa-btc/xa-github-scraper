"""
Bridge between repo_monitor.py and discord_bot.py
Allows repo_monitor to send notifications through the Discord bot with translation.
"""

import asyncio
import json
import sys
from pathlib import Path
from typing import Optional

# Import from discord_bot
from discord_bot import (
    RepoMonitorBot, 
    CommitNotification, 
    PRNotification,
    load_env_file,
    DISCORD_BOT_TOKEN,
    TRANSLATION_ENABLED,
    TRANSLATION_PROVIDER
)


class DiscordBridge:
    """
    Bridge class that allows repo_monitor to send notifications 
    to Discord bot with translation support.
    """
    
    _instance: Optional['DiscordBridge'] = None
    _bot: Optional[RepoMonitorBot] = None
    _loop: Optional[asyncio.AbstractEventLoop] = None
    _initialized = False
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    async def _init_bot(self):
        """Initialize the Discord bot."""
        if self._bot is None:
            self._bot = RepoMonitorBot()
            
            # Start the bot in the background
            if DISCORD_BOT_TOKEN:
                print(f"[BRIDGE] Initializing Discord bot with {TRANSLATION_PROVIDER} translation...")
                try:
                    # Log in but don't block
                    await self._bot.login(DISCORD_BOT_TOKEN)
                    # Connect to gateway
                    asyncio.create_task(self._bot.connect())
                    print("[BRIDGE] Discord bot connected!")
                except Exception as e:
                    print(f"[BRIDGE ERROR] Failed to start bot: {e}")
                    self._bot = None
    
    def initialize(self):
        """Initialize the bridge (call this once at startup)."""
        if self._initialized:
            return
        
        if not DISCORD_BOT_TOKEN:
            print("[BRIDGE WARNING] DISCORD_BOT_TOKEN not set, bridge disabled")
            return
        
        try:
            self._loop = asyncio.get_event_loop()
        except RuntimeError:
            self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._loop)
        
        # Initialize bot in background
        if self._loop.is_running():
            asyncio.create_task(self._init_bot())
        else:
            self._loop.run_until_complete(self._init_bot())
        
        self._initialized = True
        print(f"[BRIDGE] Initialized (translation: {TRANSLATION_ENABLED})")
    
    def send_commit(self, repo: str, sha: str, message: str, author: str, 
                    url: str, files: list, stats: dict, commit_type: str, 
                    timestamp: str):
        """
        Send a commit notification through the Discord bot.
        
        This is the bridge method that repo_monitor calls to send
        notifications to Discord with translation.
        """
        if not self._initialized or not self._bot:
            print("[BRIDGE] Not initialized, skipping Discord notification")
            return
        
        commit = CommitNotification(
            repo=repo,
            sha=sha,
            message=message,
            author=author,
            url=url,
            files=files,
            stats=stats,
            commit_type=commit_type,
            timestamp=timestamp
        )
        
        # Send via bot (async)
        if self._loop and self._loop.is_running():
            asyncio.create_task(self._bot.send_commit_notification(commit))
        else:
            try:
                asyncio.run(self._bot.send_commit_notification(commit))
            except RuntimeError:
                # Loop already running in different thread
                pass
    
    def send_pr(self, repo: str, number: int, title: str, author: str,
                state: str, merged: bool, url: str, body: str,
                comments_count: int, pr_status: str, timestamp: str):
        """
        Send a PR notification through the Discord bot.
        
        This is the bridge method that repo_monitor calls to send
        PR notifications to Discord with translation.
        """
        if not self._initialized or not self._bot:
            print("[BRIDGE] Not initialized, skipping Discord notification")
            return
        
        pr = PRNotification(
            repo=repo,
            number=number,
            title=title,
            author=author,
            state=state,
            merged=merged,
            url=url,
            body=body,
            comments_count=comments_count,
            pr_status=pr_status,
            timestamp=timestamp
        )
        
        # Send via bot (async)
        if self._loop and self._loop.is_running():
            asyncio.create_task(self._bot.send_pr_notification(pr))
        else:
            try:
                asyncio.run(self._bot.send_pr_notification(pr))
            except RuntimeError:
                # Loop already running in different thread
                pass
    
    def shutdown(self):
        """Shutdown the bridge and close the bot."""
        if self._bot:
            try:
                if self._loop and self._loop.is_running():
                    asyncio.create_task(self._bot.close())
                else:
                    asyncio.run(self._bot.close())
            except Exception as e:
                print(f"[BRIDGE] Error during shutdown: {e}")
        
        self._initialized = False
        print("[BRIDGE] Shutdown complete")


# Global bridge instance
discord_bridge = DiscordBridge()


def send_commit_notification(repo: str, sha: str, message: str, author: str,
                             url: str, files: list = None, stats: dict = None,
                             commit_type: str = "normal", timestamp: str = None):
    """
    Convenience function to send a commit notification.
    Called by repo_monitor.py
    """
    if not DISCORD_BOT_TOKEN:
        return
    
    # Initialize on first use
    if not discord_bridge._initialized:
        discord_bridge.initialize()
    
    discord_bridge.send_commit(
        repo=repo,
        sha=sha,
        message=message,
        author=author,
        url=url,
        files=files or [],
        stats=stats or {},
        commit_type=commit_type,
        timestamp=timestamp or ""
    )


def send_pr_notification(repo: str, number: int, title: str, author: str,
                         state: str, merged: bool, url: str, body: str = "",
                         comments_count: int = 0, pr_status: str = "new",
                         timestamp: str = ""):
    """
    Convenience function to send a PR notification.
    Called by repo_monitor.py
    """
    if not DISCORD_BOT_TOKEN:
        return
    
    # Initialize on first use
    if not discord_bridge._initialized:
        discord_bridge.initialize()
    
    discord_bridge.send_pr(
        repo=repo,
        number=number,
        title=title,
        author=author,
        state=state,
        merged=merged,
        url=url,
        body=body,
        comments_count=comments_count,
        pr_status=pr_status,
        timestamp=timestamp
    )


def initialize_bridge():
    """Initialize the Discord bridge (call at startup)."""
    if DISCORD_BOT_TOKEN:
        discord_bridge.initialize()
    else:
        print("[BRIDGE] Skipping initialization - no DISCORD_BOT_TOKEN")


def shutdown_bridge():
    """Shutdown the Discord bridge (call at exit)."""
    discord_bridge.shutdown()


if __name__ == "__main__":
    # Test the bridge
    print("Testing Discord Bridge...")
    
    if not DISCORD_BOT_TOKEN:
        print("ERROR: DISCORD_BOT_TOKEN not set in .env")
        sys.exit(1)
    
    initialize_bridge()
    
    # Test commit notification
    send_commit_notification(
        repo="test/user-repo",
        sha="abc1234",
        message="テストコミット - これは日本語です",
        author="TestUser",
        url="https://github.com/test/user-repo/commit/abc1234",
        files=["test.cs", "README.md"],
        stats={"additions": 10, "deletions": 5, "changes": 15},
        commit_type="normal",
        timestamp="2026-04-12T10:00:00Z"
    )
    
    # Test PR notification
    send_pr_notification(
        repo="test/user-repo",
        number=42,
        title="機能追加 - 新しい機能",
        author="TestUser",
        state="open",
        merged=False,
        url="https://github.com/test/user-repo/pull/42",
        body="このPRは新しい機能を追加します。",
        comments_count=3,
        pr_status="new",
        timestamp="2026-04-12T10:00:00Z"
    )
    
    # Keep running briefly to allow async sends
    print("Waiting for notifications to send...")
    import time
    time.sleep(5)
    
    shutdown_bridge()
    print("Test complete!")
