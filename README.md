# FUTO Backups for Home Assistant

Custom Home Assistant `BackupAgent` and sensor integration targeting a running `ghcr.io/futo-org/backups/restic-proxy:v1` endpoint.

## Requirements
- A reachable `restic-proxy` instance (default `http://127.0.0.1:1434`).
- The `restic` CLI available on `PATH` inside the Home Assistant container.

## Setup
1. Copy `custom_components/futo_backups` into `/config/custom_components/futo_backups` (or add this repository in HACS as a custom **Integration** repository) and restart Home Assistant.
2. Add **FUTO Backups** under **Settings → Devices & services → Add integration**.
3. In **Settings → System → Backups**, enable the location and toggle **Encryption** off for that location so Restic handles deduplication and encryption directly.


## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
