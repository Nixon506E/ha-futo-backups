"""Constants for FUTO Backups"""

from __future__ import annotations

from datetime import timedelta

DOMAIN = "futo_backups"
DEFAULT_PROXY_URL = "http://127.0.0.1:22677"
SCAN_INTERVAL = timedelta(minutes=30)

CACHE_DIR_NAME = "futo_backups_cache"
PROBE_CACHE_SUBDIR = "probe"

CONF_PROXY_URL = "proxy_url"
CONF_REPOSITORY_ID = "repository_id"
CONF_SESSION_TOKEN = "session_token"
CONF_RESTIC_PASSWORD = "restic_password"

META_PREFIX = "ha-meta:"
ID_PREFIX = "ha-id:"
MODE_UNPACKED = "ha-mode:unpacked"
MODE_RAW = "ha-mode:raw"
MANIFEST_FILE = ".ha_unpack_manifest.json"
CHUNK_SIZE = 256 * 1024
