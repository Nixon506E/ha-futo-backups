"""The FUTO Backups integration"""
from __future__ import annotations

from dataclasses import dataclass
import logging
from typing import Any

from homeassistant.components.backup import BackupAgentError
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .client import ResticClient
from .const import DOMAIN, SCAN_INTERVAL

_LOGGER = logging.getLogger(__name__)

PLATFORMS: list[Platform] = [Platform.BACKUP, Platform.SENSOR]


@dataclass
class FutoBackupsData:
    """Runtime objects shared between backup and sensor platforms."""

    client: ResticClient
    coordinator: DataUpdateCoordinator[dict[str, Any]]


type FutoBackupsConfigEntry = ConfigEntry[FutoBackupsData]


async def async_setup_entry(
    hass: HomeAssistant, entry: FutoBackupsConfigEntry
) -> bool:
    """Set up FUTO Backups from a config entry."""
    from .backup import async_notify_backup_agents_listeners

    merged = {**entry.data, **entry.options}
    client = await ResticClient.async_from_mapping(hass, merged, entry.entry_id)

    async def _async_update_stats() -> dict[str, Any]:
        try:
            return await client.async_get_repo_stats()
        except BackupAgentError as err:
            raise UpdateFailed(f"Failed to query restic-proxy: {err}") from err

    coordinator: DataUpdateCoordinator[dict[str, Any]] = DataUpdateCoordinator(
        hass,
        _LOGGER,
        name=f"{DOMAIN}_{entry.entry_id}",
        update_method=_async_update_stats,
        update_interval=SCAN_INTERVAL,
    )
    await coordinator.async_config_entry_first_refresh()

    entry.runtime_data = FutoBackupsData(client=client, coordinator=coordinator)
    entry.async_on_unload(entry.add_update_listener(_async_reload_entry))
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    async_notify_backup_agents_listeners(hass)
    return True


async def _async_reload_entry(
    hass: HomeAssistant, entry: FutoBackupsConfigEntry
) -> None:
    """Reload when options (such as a rotated session token) change."""
    await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(
    hass: HomeAssistant, entry: FutoBackupsConfigEntry
) -> bool:
    """Unload a config entry."""
    from .backup import async_notify_backup_agents_listeners

    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        async_notify_backup_agents_listeners(hass)
    return unload_ok
