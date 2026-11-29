"""Read the selected scanner profile and private credentials beside the entry point."""
import json
import re
from pathlib import Path


def is_credential(key: str) -> bool:
    return key != "ENABLE_DISCORD_WEBHOOK" and bool(re.fullmatch(r"GITHUB_TOKEN(?:_\d+)?|DISCORD_BOT_TOKEN|(?:[A-Z_]+_)?DISCORD_WEBHOOK(?:_URL)?", key))


def load_settings(directory: Path) -> dict[str, str]:
    credentials = {}
    selector = "config.json"
    env_path = directory / ".env"
    if env_path.is_file():
        for raw in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = (part.strip() for part in line.split("=", 1))
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                value = value[1:-1]
            else:
                value = value.split(" #", 1)[0].strip()
            if key == "SCANNER_CONFIG":
                selector = value
            elif is_credential(key):
                credentials[key] = value

    path = directory / selector
    try:
        profile = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Cannot read scanner profile {path}. Check SCANNER_CONFIG in .env.") from exc
    if not isinstance(profile, dict):
        raise ValueError(f"Expected a JSON object in {path}")
    settings = {}
    for key, value in profile.items():
        if is_credential(key):
            raise ValueError(f"Put {key} in .env instead of the scanner profile")
        if isinstance(value, list) and all(isinstance(item, str) for item in value):
            value = ";".join(value)
        elif not isinstance(value, (str, bool, int, float)):
            raise ValueError(f"Invalid setting {key} in {path}")
        settings[key] = str(value)
    return {**settings, **credentials}


def pr_alert_matches(terms: list[str], title: str, body: str) -> bool:
    """Match any configured substring in the PR title or body, ignoring case."""
    text = f"{title or ''}\n{body or ''}".casefold()
    return not terms or any(term.casefold() in text for term in terms)
