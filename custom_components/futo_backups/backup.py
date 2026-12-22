"""Backup platform for FUTO Backups"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import suppress
from typing import Any

from homeassistant.components.backup import (
    AgentBackup,
    BackupAgent,
    BackupNotFound,
    OnProgressCallback,
)
from homeassistant.core import HomeAssistant, callback

from . import FutoBackupsConfigEntry
from .const import DOMAIN

DATA_BACKUP_AGENT_LISTENERS = f"{DOMAIN}_backup_agent_listeners"


async def async_get_backup_agents(hass: HomeAssistant) -> list[BackupAgent]:
    """Return configured FUTO Backups agents."""
    entries: list[FutoBackupsConfigEntry] = hass.config_entries.async_loaded_entries(
        DOMAIN
    )
    return [FutoBackupAgent(entry) for entry in entries]


@callback
def async_register_backup_agents_listener(
    hass: HomeAssistant,
    *,
    listener: Callable[[], None],
    **kwargs: Any,
) -> Callable[[], None]:
    """Register a listener called when agents are added or removed."""
    listeners: list[Callable[[], None]] = hass.data.setdefault(
        DATA_BACKUP_AGENT_LISTENERS, []
    )
    listeners.append(listener)

    @callback
    def remove_listener() -> None:
        with suppress(ValueError):
            listeners.remove(listener)

    return remove_listener


@callback
def async_notify_backup_agents_listeners(hass: HomeAssistant) -> None:
    """Notify Home Assistant that available backup agents changed."""
    for listener in list(hass.data.get(DATA_BACKUP_AGENT_LISTENERS, ())):
        listener()


class FutoBackupAgent(BackupAgent):
    """Backup agent backed by a FUTO Backups restic-proxy endpoint."""

    domain = DOMAIN

    def __init__(self, entry: FutoBackupsConfigEntry) -> None:
        super().__init__()
        self._client = entry.runtime_data.client
        self._coordinator = entry.runtime_data.coordinator
        self.name = entry.title
        self.unique_id = entry.entry_id

    async def async_upload_backup(
        self,
        *,
        open_stream: Callable[[], Coroutine[Any, Any, AsyncIterator[bytes]]],
        backup: AgentBackup,
        on_progress: OnProgressCallback,
        **kwargs: Any,
    ) -> None:
        await self._client.async_upload(backup, await open_stream(), on_progress)
        await self._coordinator.async_request_refresh()

    async def async_list_backups(self, **kwargs: Any) -> list[AgentBackup]:
        return await self._client.async_list()

    async def async_get_backup(self, backup_id: str, **kwargs: Any) -> AgentBackup:
        try:
            _, backup, _ = await self._client.async_get(backup_id)
        except (KeyError, ValueError) as err:
            raise BackupNotFound(f"Backup {backup_id} not found") from err
        return backup

    async def async_download_backup(
        self, backup_id: str, **kwargs: Any
    ) -> AsyncIterator[bytes]:
        try:
            await self._client.async_get(backup_id)
        except (KeyError, ValueError) as err:
            raise BackupNotFound(f"Backup {backup_id} not found") from err
    
        async def _stream() -> AsyncIterator[bytes]:
            try:
                async for chunk in self._client.async_download(backup_id):
                    yield chunk
            except (KeyError, ValueError) as err:
                raise BackupNotFound(f"Backup {backup_id} not found") from err
    
        return _stream()

    async def async_delete_backup(self, backup_id: str, **kwargs: Any) -> None:
        try:
            await self._client.async_delete(backup_id)
        except (KeyError, ValueError) as err:
            raise BackupNotFound(f"Backup {backup_id} not found") from err
        await self._coordinator.async_request_refresh()
