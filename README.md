# GitHub Repo Monitor

A Python bot that follows commits and pull requests, posts updates to Discord, and keeps activity history in SQLite. Select a JSON profile to change repositories, discovery searches, PR alerts, and export priorities.

## Run the scanner

1. Install Python 3.10 or newer. Create a Discord bot with **Message Content Intent**, then invite it with **View Channel**, **Send Messages**, **Embed Links**, and **Read Message History**.
2. From the project directory, install dependencies and create the two local files.

   ```powershell
   python -m pip install -r requirements.txt
   Copy-Item .env.example .env
   Copy-Item config.json.example config.json
   ```

3. Set `GITHUB_TOKEN_1` and `DISCORD_BOT_TOKEN` in `.env`. In `config.json`, enter Discord channel IDs for `CHANNEL_DEV_FEED` and `CHANNEL_PR_FEED`, and your Discord user ID for `AUTHORIZED_USER_1`. Quote IDs as strings.
4. Start `python discord_bot.py`. Use `!lbhelp` in Discord to browse the activity and export commands.

## Choose what to scan

The example follows `django/django` and `pallets/flask`. It sends PR alerts when the title or body contains **middleware**, **ASGI**, or **Blueprint**, ignoring case. Set `PR_ALERT_TERMS` to `[]` to receive all eligible PR updates. Commits and stored PR history are independent of this alert filter.

| Profile setting | What it controls |
| --- | --- |
| `REPOSITORIES`, `REPO_LIST_FILE` | Repositories to follow directly and the text file used for additional or discovered repositories. |
| `DISCOVERY_ENABLED`, `DISCOVERY_QUERY` | Optional discovery through a GitHub code-search query. |
| `DISCOVERY_KEYWORDS`, `DISCOVERY_CONTEXT_TERMS` | Additional discovery by keyword, with a matching project term in repository metadata or the README. |
| `LBEXPORT_API_KEYWORDS`, `LBEXPORT_PUBLIC_API_PATH_HINTS` | Words and paths that flag changes for review in exports. |
| `LBEXPORT_HIGH_PRIORITY_REPOS`, `PR_PRIORITY_REPOS`, `PR_PRIORITY_STATES` | Repositories and PR states that raise export priority. |

For example, to follow Python packaging, use `pypa/pip` and `pypa/setuptools` with PR terms such as `resolver`, `wheel`, and `build backend`. Save the profile as `packaging.json`, set `SCANNER_CONFIG=packaging.json` in `.env`, and restart the script. Give independent profiles their own `DB_FILE` and `REPO_LIST_FILE` so their history and discovered repositories stay separate.

## Example terminal output

Illustrative output for two matching pull requests. The PR numbers are examples.

```text
[PR MONITOR] Checking PRs for 2 repos (0 unchanged by owner metadata, 0 fallback, 0 unavailable cooldown)
[PR MONITOR] Found 2 new PRs to notify. Posting sequentially...
[NEW PR NEW] django/django PR#101 (1/2)
[NEW PR MERGED] pallets/flask PR#202 (2/2)
```

## License

This project is licensed under the GNU Affero General Public License, version 3 or later (`AGPL-3.0-or-later`). [Full license](LICENSE)
