"""Config flow for FUTO Backups"""
from __future__ import annotations

from typing import Any

import voluptuous as vol

from homeassistant.components.backup import BackupAgentError
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlow,
)
from homeassistant.core import callback

from .client import ResticClient
from .const import (
    CONF_PROXY_URL,
    CONF_REPOSITORY_ID,
    CONF_RESTIC_PASSWORD,
    CONF_SESSION_TOKEN,
    DEFAULT_PROXY_URL,
    DOMAIN,
    PROBE_CACHE_SUBDIR,
)

STEP_USER_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_PROXY_URL, default=DEFAULT_PROXY_URL): str,
        vol.Required(CONF_REPOSITORY_ID): str,
        vol.Required(CONF_SESSION_TOKEN): str,
        vol.Required(CONF_RESTIC_PASSWORD): str,
    }
)


class FutoBackupsConfigFlow(ConfigFlow, domain=DOMAIN):
    """Handle initial setup for FUTO Backups via restic-proxy."""

    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        if user_input is not None:
            cleaned = {
                **user_input,
                CONF_PROXY_URL: user_input[CONF_PROXY_URL].strip(),
                CONF_REPOSITORY_ID: user_input[CONF_REPOSITORY_ID].strip(),
                CONF_SESSION_TOKEN: user_input[CONF_SESSION_TOKEN].strip(),
            }
            await self.async_set_unique_id(cleaned[CONF_REPOSITORY_ID])
            self._abort_if_unique_id_configured()

            client = await ResticClient.async_from_mapping(
                self.hass, cleaned, PROBE_CACHE_SUBDIR
            )
            try:
                await client.async_verify_or_init()
            except BackupAgentError:
                errors["base"] = "cannot_connect"
            else:
                return self.async_create_entry(
                    title=f"FUTO Backups ({cleaned[CONF_REPOSITORY_ID]})",
                    data=cleaned,
                )

        return self.async_show_form(
            step_id="user",
            data_schema=STEP_USER_SCHEMA,
            errors=errors,
        )

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlow:
        return FutoBackupsOptionsFlow()


class FutoBackupsOptionsFlow(OptionsFlow):
    """Allow rotating the restic-proxy session token from the UI."""

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        current = {**self.config_entry.data, **self.config_entry.options}

        if user_input is not None:
            cleaned = {
                CONF_SESSION_TOKEN: user_input[CONF_SESSION_TOKEN].strip(),
            }
            candidate = {**current, **cleaned}
            client = await ResticClient.async_from_mapping(
                self.hass, candidate, PROBE_CACHE_SUBDIR
            )
            try:
                await client.async_list()
            except BackupAgentError:
                errors["base"] = "cannot_connect"
            else:
                return self.async_create_entry(title="", data=cleaned)

        return self.async_show_form(
            step_id="init",
            data_schema=vol.Schema(
                {
                    vol.Required(
                        CONF_SESSION_TOKEN, default=current[CONF_SESSION_TOKEN]
                    ): str,
                }
            ),
            errors=errors,
        )
