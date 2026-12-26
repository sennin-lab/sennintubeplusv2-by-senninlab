"""Central settings. Every upstream URL can be overridden by environment variables."""

from __future__ import annotations

import os


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default).rstrip("/")


APP_NAME = "choco-server"
APP_VERSION = "0.1.0"

# Public list of Invidious instances (JSON array of base URLs).
INVIDIOUS_LIST_URL = _env(
    "INVIDIOUS_LIST_URL",
    "https://raw.githubusercontent.com/ikirikittsuhao-ctrl/Invidious-check/refs/heads/main/lists/video.json",
)
# sennin: search uses its own list (choco itself only has one list)
INVIDIOUS_SEARCH_LIST_URL = _env(
    "INVIDIOUS_SEARCH_LIST_URL",
    "https://raw.githubusercontent.com/ikirikittsuhao-ctrl/Invidious-check/refs/heads/main/lists/search.json",
)

# Piped API instances used as a second source for video info and search.
PIPED_INSTANCES = (
    "https://pipedapi.wireway.ch",
    "https://api.piped.private.coffee",
    "https://pipedapi.winscloud.net",
)
PIPED_INSTANCE_URLS = {
    "search": "https://raw.githubusercontent.com/kuru-bana/yt-data/main/piped/search.json",
    "suggestions": "https://raw.githubusercontent.com/kuru-bana/yt-data/main/piped/suggestions.json",
}

# Optional InnerTube-proxy service (a self-hosted youtubei.js wrapper).
# Empty means disabled: channel tabs then come from Invidious alone.
INNERTUBE_BASE = _env("INNERTUBE_BASE", "")
