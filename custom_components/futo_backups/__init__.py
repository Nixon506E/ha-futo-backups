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

PLATFORMS: list[Platform] = [Platform.SENSOR]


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
            raise UpdateFailed(f"Failed to query restic endpoint: {err}") from err

    coordinator: DataUpdateCoordinator[dict[str, Any]] = DataUpdateCoordinator(
        hass,
        _LOGGER,
        name=f"{DOMAIN}_{entry.entry_id}",
        update_method=_async_update_stats,
        update_interval=SCAN_INTERVAL,
    )

    entry.runtime_data = FutoBackupsData(client=client, coordinator=coordinator)

    last_options = dict(entry.options)

    async def _async_handle_update(
        hass: HomeAssistant, updated_entry: FutoBackupsConfigEntry
    ) -> None:
        """Reload only when options change; refresh agent name on title rename."""
        nonlocal last_options
        if dict(updated_entry.options) != last_options:
            last_options = dict(updated_entry.options)
            await hass.config_entries.async_reload(updated_entry.entry_id)
            return
        async_notify_backup_agents_listeners(hass)

    entry.async_on_unload(entry.add_update_listener(_async_handle_update))
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    def _notify_listeners() -> None:
        async_notify_backup_agents_listeners(hass)

    entry.async_on_unload(_notify_listeners)
    _notify_listeners()

    entry.async_create_background_task(
        hass,
        coordinator.async_refresh(),
        name=f"{DOMAIN}_{entry.entry_id}_initial_refresh",
    )
    return True


async def async_unload_entry(
    hass: HomeAssistant, entry: FutoBackupsConfigEntry
) -> bool:
    """Unload a config entry."""
    return await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
