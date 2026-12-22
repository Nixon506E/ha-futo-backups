"""Client platform for FUTO Backups"""
from __future__ import annotations

import asyncio
import base64
import bz2
from collections.abc import AsyncIterator, Mapping
from contextlib import suppress
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import tarfile
import tempfile
from typing import Any

from homeassistant.components.backup import (
    AgentBackup,
    BackupAgentError,
    BackupNotFound,
    OnProgressCallback,
)
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import (
    CACHE_DIR_NAME,
    CHUNK_SIZE,
    CONF_PROXY_URL,
    CONF_REPOSITORY_ID,
    CONF_RESTIC_PASSWORD,
    CONF_SESSION_TOKEN,
    ID_PREFIX,
    MANIFEST_FILE,
    META_PREFIX,
    MODE_RAW,
    MODE_UNPACKED,
)

RESTIC_VERSION = "0.20.0"
_ARCH_MAP = {
    "x86_64": "amd64",
    "amd64": "amd64",
    "aarch64": "arm64",
    "arm64": "arm64",
    "armv7l": "arm",
    "armv6l": "arm",
    "i386": "386",
    "i686": "386",
}
_INSTALL_LOCK = asyncio.Lock()


def _install_restic_bytes(dest: Path, archive_bytes: bytes, expected_sha256: str) -> str:
    """Verify SHA-256, decompress bz2 archive, and atomically install binary."""
    actual = hashlib.sha256(archive_bytes).hexdigest()
    if actual.lower() != expected_sha256.lower():
        raise BackupAgentError(
            f"restic checksum mismatch: expected {expected_sha256}, got {actual}"
        )

    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_suffix(".tmp")
    tmp_path.write_bytes(bz2.decompress(archive_bytes))
    os.chmod(tmp_path, 0o755)
    tmp_path.replace(dest)
    return str(dest)


async def async_ensure_restic_binary(hass: HomeAssistant) -> str:
    """Return path to restic, downloading the pinned release if missing."""
    if found := shutil.which("restic"):
        return found

    dest = Path(hass.config.path(".storage", CACHE_DIR_NAME, "bin", "restic"))
    if dest.is_file() and os.access(dest, os.X_OK):
        return str(dest)

    async with _INSTALL_LOCK:
        if dest.is_file() and os.access(dest, os.X_OK):
            return str(dest)

        arch = _ARCH_MAP.get(platform.machine().lower())
        if not arch:
            raise BackupAgentError(f"Unsupported CPU architecture: {platform.machine()}")

        asset = f"restic_{RESTIC_VERSION}_linux_{arch}.bz2"
        base_url = (
            f"https://github.com/restic/restic/releases/download/v{RESTIC_VERSION}"
        )
        session = async_get_clientsession(hass)

        try:
            async with session.get(f"{base_url}/SHA256SUMS") as resp:
                resp.raise_for_status()
                sums_text = await resp.text()
            expected = next(
                (
                    line.split()[0]
                    for line in sums_text.splitlines()
                    if len(line.split()) >= 2 and line.split()[1].lstrip("*") == asset
                ),
                None,
            )
            if not expected:
                raise BackupAgentError(f"No SHA256 entry found for {asset}")

            async with session.get(f"{base_url}/{asset}") as resp:
                resp.raise_for_status()
                archive_bytes = await resp.read()
        except Exception as err:
            raise BackupAgentError(
                f"Failed to download restic {RESTIC_VERSION}: {err}"
            ) from err

        return await hass.async_add_executor_job(
            _install_restic_bytes, dest, archive_bytes, expected
        )


def _unpack_outer_tar(outer_tar: Path, stage_dir: Path) -> None:
    """Extract outer .tar and gunzip inner *.tar.gz files for deduplication."""
    gzipped_members: list[str] = []
    with tarfile.open(outer_tar, "r:") as outer:
        outer.extractall(stage_dir, filter="data")

    for gz_path in sorted(stage_dir.glob("*.tar.gz")):
        plain_path = gz_path.with_suffix("")
        with gzip.open(gz_path, "rb") as src, plain_path.open("wb") as dst:
            shutil.copyfileobj(src, dst, length=CHUNK_SIZE)
        gz_path.unlink()
        gzipped_members.append(plain_path.name)

    (stage_dir / MANIFEST_FILE).write_text(
        json.dumps({"gzipped_tar_members": gzipped_members}),
        encoding="utf-8",
    )


def _repack_outer_tar(restored_dir: Path, out_tar: Path) -> None:
    """Re-gzip previously decompressed inner tars and rebuild the outer .tar."""
    manifest_path = restored_dir / MANIFEST_FILE
    gzipped_names: set[str] = set()
    if manifest_path.exists():
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
        gzipped_names = set(data.get("gzipped_tar_members", []))
        manifest_path.unlink()

    for plain_name in sorted(gzipped_names):
        plain_path = restored_dir / plain_name
        if plain_path.exists():
            gz_path = restored_dir / f"{plain_name}.gz"
            with plain_path.open("rb") as src, gzip.open(gz_path, "wb") as dst:
                shutil.copyfileobj(src, dst, length=CHUNK_SIZE)
            plain_path.unlink()

    with tarfile.open(out_tar, "w:") as outer:
        for item in sorted(restored_dir.iterdir()):
            outer.add(item, arcname=item.name)


def _ensure_dir(path: Path) -> str:
    """Create directory if missing and return its string path."""
    path.mkdir(parents=True, exist_ok=True)
    return str(path)


class ResticClient:
    """Async wrapper around the restic CLI for FUTO Backups restic-proxy."""

    def __init__(self, config: dict[str, Any], cache_dir: str, binary: str) -> None:
        self._config = config
        self._cache_dir = cache_dir
        self._binary = binary
        self._lock = asyncio.Lock()

    @classmethod
    async def async_from_mapping(
        cls,
        hass: HomeAssistant,
        data: Mapping[str, Any],
        cache_subdir: str,
    ) -> ResticClient:
        """Build a ResticClient from config entry or flow data."""
        binary = await async_ensure_restic_binary(hass)
        proxy_url = data[CONF_PROXY_URL].rstrip("/")
        repo_url = proxy_url if proxy_url.startswith("rest:") else f"rest:{proxy_url}"
        cache_path = Path(hass.config.path(".storage", CACHE_DIR_NAME, cache_subdir))
        cache_dir = await hass.async_add_executor_job(_ensure_dir, cache_path)
        return cls(
            config={
                "backend": "rest",
                "repository": repo_url,
                "username": data[CONF_REPOSITORY_ID],
                "rest_password": data[CONF_SESSION_TOKEN],
                "password": data[CONF_RESTIC_PASSWORD],
            },
            cache_dir=cache_dir,
            binary=binary,
        )

    def _build_env_and_args(self) -> tuple[dict[str, str], list[str]]:
        env = {
            **os.environ,
            "RESTIC_REPOSITORY": self._config["repository"],
            "RESTIC_PASSWORD": self._config["password"],
            "RESTIC_CACHE_DIR": self._cache_dir,
        }
        extra_args: list[str] = ["--retry-lock", "2m"]
        if self._config.get("username"):
            env["RESTIC_REST_USERNAME"] = self._config["username"]
        if self._config.get("rest_password"):
            env["RESTIC_REST_PASSWORD"] = self._config["rest_password"]
        return env, extra_args

    async def _run(self, *args: str, cwd: Path | None = None) -> bytes:
        env, base_args = self._build_env_and_args()
        try:
            proc = await asyncio.create_subprocess_exec(
                self._binary,
                *base_args,
                *args,
                cwd=str(cwd) if cwd is not None else None,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except OSError as err:
            raise BackupAgentError(f"Failed to execute restic: {err}") from err

        stdout, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise BackupAgentError(
                f"restic {args[0]} failed: {stderr.decode(errors='replace').strip()}"
            )
        return stdout

    async def async_verify_or_init(self) -> None:
        """Verify repository access, initializing only when no repo exists yet."""
        async with self._lock:
            try:
                await self._run("snapshots", "--json")
            except BackupAgentError as err:
                msg = str(err).lower()
                if (
                    "is there a repository at the following location" in msg
                    or "unable to open config file" in msg
                    or "no such file or directory" in msg
                ):
                    await self._run("init")
                    return
                raise

    async def _async_upload_raw(
        self,
        backup: AgentBackup,
        encoded_meta: str,
        stream: AsyncIterator[bytes],
        on_progress: OnProgressCallback,
    ) -> None:
        env, base_args = self._build_env_and_args()
        async with self._lock:
            try:
                proc = await asyncio.create_subprocess_exec(
                    self._binary,
                    *base_args,
                    "backup",
                    "--stdin",
                    "--stdin-filename",
                    f"{backup.backup_id}.tar",
                    "--tag",
                    f"{ID_PREFIX}{backup.backup_id}",
                    "--tag",
                    f"{META_PREFIX}{encoded_meta}",
                    "--tag",
                    MODE_RAW,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=env,
                )
            except OSError as err:
                raise BackupAgentError(f"Failed to execute restic: {err}") from err
    
            assert proc.stdin is not None
            bytes_sent = 0
            stream_failed = False
            try:
                async for chunk in stream:
                    proc.stdin.write(chunk)
                    await proc.stdin.drain()
                    bytes_sent += len(chunk)
                    on_progress(bytes_uploaded=bytes_sent)
            except BaseException:
                stream_failed = True
                if proc.returncode is None:
                    proc.terminate()
                raise
            finally:
                with suppress(OSError):
                    proc.stdin.close()
                    await proc.stdin.wait_closed()
                if stream_failed:
                    await proc.communicate()
    
            _, stderr = await proc.communicate()
            if proc.returncode != 0:
                raise BackupAgentError(
                    f"restic upload failed: {stderr.decode(errors='replace').strip()}"
                )
    
    async def _find_snapshots(self) -> list[tuple[str, AgentBackup, list[str]]]:
        raw = await self._run("snapshots", "--json")
        results: list[tuple[str, AgentBackup, list[str]]] = []
        for snap in json.loads(raw or b"[]"):
            tags: list[str] = snap.get("tags") or []
            for tag in tags:
                if tag.startswith(META_PREFIX):
                    try:
                        payload = base64.urlsafe_b64decode(tag[len(META_PREFIX) :])
                        backup = AgentBackup.from_dict(json.loads(payload))
                        snap_id = snap["id"]
                    except (ValueError, TypeError, KeyError):
                        break
                    results.append((snap_id, backup, tags))
                    break
        return results
    
    async def async_list(self) -> list[AgentBackup]:
        async with self._lock:
            return [backup for _, backup, _ in await self._find_snapshots()]
    
    async def async_get(self, backup_id: str) -> tuple[str, AgentBackup, list[str]]:
        async with self._lock:
            for snap_id, backup, tags in await self._find_snapshots():
                if backup.backup_id == backup_id:
                    return snap_id, backup, tags
        raise BackupNotFound(f"Backup {backup_id} not found")
    
    async def async_download(self, backup_id: str) -> AsyncIterator[bytes]:
        snap_id, _, tags = await self.async_get(backup_id)
        if MODE_UNPACKED in tags:
            work_dir = Path(
                await asyncio.to_thread(tempfile.mkdtemp, prefix="futo_ha_dl_")
            )
            try:
                restored_dir = work_dir / "restored"
                await asyncio.to_thread(restored_dir.mkdir)
                out_tar = work_dir / f"{backup_id}.tar"
                async with self._lock:
                    await self._run("restore", snap_id, "--target", str(restored_dir))
                await asyncio.to_thread(_repack_outer_tar, restored_dir, out_tar)
                handle = await asyncio.to_thread(out_tar.open, "rb")
                try:
                    while chunk := await asyncio.to_thread(handle.read, CHUNK_SIZE):
                        yield chunk
                finally:
                    await asyncio.to_thread(handle.close)
            finally:
                await asyncio.to_thread(shutil.rmtree, work_dir, True)
            return
    
        env, base_args = self._build_env_and_args()
        try:
            proc = await asyncio.create_subprocess_exec(
                self._binary,
                *base_args,
                "dump",
                snap_id,
                f"/{backup_id}.tar",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except OSError as err:
            raise BackupAgentError(f"Failed to execute restic: {err}") from err
    
        assert proc.stdout is not None
        assert proc.stderr is not None
        completed = False
        try:
            while chunk := await proc.stdout.read(CHUNK_SIZE):
                yield chunk
            stderr = await proc.stderr.read()
            await proc.wait()
            completed = True
        finally:
            if not completed and proc.returncode is None:
                proc.terminate()
                await proc.wait()
    
        if proc.returncode != 0:
            raise BackupAgentError(
                f"restic dump failed: {stderr.decode(errors='replace').strip()}"
            )
    
    async def async_delete(self, backup_id: str) -> None:
        snap_id, _, _ = await self.async_get(backup_id)
        async with self._lock:
            await self._run("forget", snap_id, "--prune")
    
    async def async_get_repo_stats(self) -> dict[str, Any]:
        """Collect snapshot count, logical size, and deduplicated repo size."""
        async with self._lock:
            snaps = await self._find_snapshots()
            raw_stats = await self._run("stats", "--mode", "raw-data", "--json")
            stats = json.loads(raw_stats or b"{}")
            dates = [b.date for _, b, _ in snaps if b.date]
            return {
                "snapshot_count": len(snaps),
                "logical_bytes": sum(b.size for _, b, _ in snaps),
                "stored_bytes": stats.get("total_size", 0),
                "blob_count": stats.get("total_blob_count", 0),
                "compression_ratio": stats.get("compression_ratio"),
                "last_backup": max(dates) if dates else None,
            }
