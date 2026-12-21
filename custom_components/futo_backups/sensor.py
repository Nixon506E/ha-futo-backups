"""Sensor platform for FUTO Backups"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.const import UnitOfInformation
from homeassistant.core import HomeAssistant
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import (
    CoordinatorEntity,
    DataUpdateCoordinator,
)
from homeassistant.util import dt as dt_util

from . import FutoBackupsConfigEntry
from .const import DOMAIN


@dataclass(frozen=True, kw_only=True)
class FutoSensorDescription(SensorEntityDescription):
    value_fn: Callable[[dict[str, Any]], Any]


SENSORS: tuple[FutoSensorDescription, ...] = (
    FutoSensorDescription(
        key="snapshot_count",
        name="Snapshots",
        icon="mdi:backup-restore",
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda d: d["snapshot_count"],
    ),
    FutoSensorDescription(
        key="stored_size",
        name="Deduplicated size",
        device_class=SensorDeviceClass.DATA_SIZE,
        native_unit_of_measurement=UnitOfInformation.BYTES,
        suggested_unit_of_measurement=UnitOfInformation.GIBIBYTES,
        suggested_display_precision=2,
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda d: d["stored_bytes"],
    ),
    FutoSensorDescription(
        key="logical_size",
        name="Logical backup size",
        device_class=SensorDeviceClass.DATA_SIZE,
        native_unit_of_measurement=UnitOfInformation.BYTES,
        suggested_unit_of_measurement=UnitOfInformation.GIBIBYTES,
        suggested_display_precision=2,
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda d: d["logical_bytes"],
    ),
    FutoSensorDescription(
        key="blob_count",
        name="Repository blobs",
        icon="mdi:database",
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda d: d["blob_count"],
    ),
    FutoSensorDescription(
        key="last_backup",
        name="Last backup",
        device_class=SensorDeviceClass.TIMESTAMP,
        value_fn=lambda d: (
            dt_util.parse_datetime(d["last_backup"]) if d["last_backup"] else None
        ),
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: FutoBackupsConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up FUTO Backups sensors from a config entry."""
    coordinator = entry.runtime_data.coordinator
    async_add_entities(
        FutoBackupsSensor(coordinator, entry, desc) for desc in SENSORS
    )


class FutoBackupsSensor(
    CoordinatorEntity[DataUpdateCoordinator[dict[str, Any]]], SensorEntity
):
    """Sensor exposing Restic repository stats for a FUTO Backups location."""

    entity_description: FutoSensorDescription
    _attr_has_entity_name = True

    def __init__(
        self,
        coordinator: DataUpdateCoordinator[dict[str, Any]],
        entry: FutoBackupsConfigEntry,
        description: FutoSensorDescription,
    ) -> None:
        super().__init__(coordinator)
        self.entity_description = description
        self._attr_unique_id = f"{entry.entry_id}_{description.key}"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, entry.entry_id)},
            name=entry.title,
            manufacturer="FUTO",
            model="restic-proxy",
        )

    @property
    def native_value(self) -> Any:
        return self.entity_description.value_fn(self.coordinator.data)
