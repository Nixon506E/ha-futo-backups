"""Client platform for FUTO Backups"""
from __future__ import annotations

import asyncio
import base64
import bz2
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import suppress
import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tarfile
import tempfile
import time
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

_LOGGER = logging.getLogger(__name__)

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


def _decompress_member_fast(
    gz_path: Path,
    plain_path: Path,
    on_input_bytes: Callable[[int], None] | None = None,
) -> None:
    """Decompress one .tar.gz using native pigz/gzip with live input byte progress."""
    decompressor = shutil.which("pigz") or shutil.which("gzip")
    if decompressor:
        cmd = (
            [decompressor, "-p", "2", "-d", "-c"]
            if Path(decompressor).name == "pigz"
            else [decompressor, "-d", "-c"]
        )
        with gz_path.open("rb") as src, plain_path.open("wb") as dst:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=dst,
                stderr=subprocess.PIPE,
            )
            assert proc.stdin is not None
            assert proc.stderr is not None
            sent = 0
            try:
                while chunk := src.read(CHUNK_SIZE):
                    proc.stdin.write(chunk)
                    sent += len(chunk)
                    if on_input_bytes is not None:
                        on_input_bytes(sent)
            except BrokenPipeError:
                pass
            finally:
                with suppress(OSError):
                    proc.stdin.close()
                stderr = proc.stderr.read()
                proc.stderr.close()
                rc = proc.wait()
            if rc != 0:
                raise BackupAgentError(
                    f"{Path(decompressor).name} failed: "
                    f"{stderr.decode(errors='replace').strip()}"
                )
        return

    with gzip.open(gz_path, "rb") as src, plain_path.open("wb") as dst:
        while chunk := src.read(CHUNK_SIZE):
            dst.write(chunk)
            if on_input_bytes is not None and src.myfileobj is not None:
                on_input_bytes(src.myfileobj.tell())


def _is_gzip_file(path: Path) -> bool:
    """Return True only when path begins with the 2-byte gzip magic header."""
    with path.open("rb") as src:
        return src.read(2) == b"\x1f\x8b"


def _unpack_outer_tar(
    outer_tar: Path,
    stage_dir: Path,
    on_fraction: Callable[[float], None] | None = None,
) -> None:
    """Extract outer .tar and unpack component archives with byte-based progress."""
    unpacked_members: list[dict[str, Any]] = []
    with tarfile.open(outer_tar, "r:", bufsize=CHUNK_SIZE) as outer:
        outer.extractall(stage_dir, filter="data")

    outer_tar.unlink(missing_ok=True)

    archives: list[tuple[Path, str, bool]] = []
    for path in sorted(stage_dir.iterdir()):
        if not path.is_file():
            continue
        if path.name.endswith(".tar.gz") and _is_gzip_file(path):
            archives.append((path, path.name.removesuffix(".tar.gz"), True))
        elif path.name.endswith(".tar"):
            archives.append((path, path.name.removesuffix(".tar"), False))

    total_archive_bytes = sum(path.stat().st_size for path, _, _ in archives)
    done_archive_bytes = 0
    last_emit = 0.0

    def _emit(current_bytes: float, force: bool = False) -> None:
        nonlocal last_emit
        if on_fraction is None or total_archive_bytes <= 0:
            return
        now = time.monotonic()
        if not force and now - last_emit < 0.25:
            return
        last_emit = now
        on_fraction(min(1.0, current_bytes / total_archive_bytes))

    for archive_path, stem, gzipped in archives:
        weight = archive_path.stat().st_size
        if gzipped:
            plain_tar = stage_dir / f"{stem}.tar"
            _decompress_member_fast(
                archive_path,
                plain_tar,
                lambda pos, base=done_archive_bytes, w=weight: _emit(
                    base + (w * 0.35) * min(1.0, pos / max(w, 1))
                ),
            )
            archive_path.unlink()
            extract_base = done_archive_bytes + weight * 0.35
            extract_span = weight * 0.65
            _emit(extract_base, force=True)
        else:
            plain_tar = archive_path
            extract_base = float(done_archive_bytes)
            extract_span = float(weight)

        plain_size = max(plain_tar.stat().st_size, 1)
        member_dir = stage_dir / stem
        member_dir.mkdir(exist_ok=True)
        with tarfile.open(plain_tar, "r:", bufsize=CHUNK_SIZE) as inner:
            for member in inner:
                inner.extract(member, path=member_dir, filter="tar")
                tar_pos = min(1.0, (member.offset + max(member.size, 0)) / plain_size)
                _emit(extract_base + extract_span * tar_pos)

        plain_tar.unlink()
        done_archive_bytes += weight
        _emit(float(done_archive_bytes), force=True)
        unpacked_members.append({"name": stem, "gzipped": gzipped})

    (stage_dir / MANIFEST_FILE).write_text(
        json.dumps({"unpacked_tar_members": unpacked_members}),
        encoding="utf-8",
    )


def _tar_bytes_header(arcname: str, size: int, mtime: int = 0) -> bytes:
    """Build a POSIX tar header for a regular member with a known byte size."""
    info = tarfile.TarInfo(name=arcname)
    info.size = size
    info.mtime = mtime
    info.mode = 0o644
    info.type = tarfile.REGTYPE
    return info.tobuf(tarfile.PAX_FORMAT)


def _build_tar_entry_header(src_dir: Path, child: Path) -> tuple[bytes, int]:
    """Return `(header_bytes, payload_size)` for one entry inside `src_dir`."""
    rel_name = child.relative_to(src_dir).as_posix()
    lstat = child.lstat()
    info = tarfile.TarInfo(name=rel_name)
    info.mtime = int(lstat.st_mtime)
    info.mode = lstat.st_mode & 0o7777
    if child.is_symlink():
        info.type = tarfile.SYMTYPE
        info.linkname = os.readlink(child)
        return info.tobuf(tarfile.PAX_FORMAT), 0
    if child.is_dir():
        info.type = tarfile.DIRTYPE
        return info.tobuf(tarfile.PAX_FORMAT), 0
    if child.is_file():
        info.type = tarfile.REGTYPE
        info.size = lstat.st_size
        return info.tobuf(tarfile.PAX_FORMAT), lstat.st_size
    return b"", 0


def _measure_dir_tar(src_dir: Path) -> int:
    """Compute the exact byte length of `_iter_dir_as_tar(src_dir)` via lstat."""
    total = 1024
    for child in sorted(src_dir.rglob("*")):
        header, payload = _build_tar_entry_header(src_dir, child)
        if not header:
            continue
        rem = payload % 512
        pad = (512 - rem) if rem else 0
        total += len(header) + payload + pad
    return total


def _iter_dir_as_tar(src_dir: Path) -> Iterator[bytes]:
    """Yield a valid uncompressed POSIX tar stream for `src_dir` file by file."""
    for child in sorted(src_dir.rglob("*")):
        header, payload = _build_tar_entry_header(src_dir, child)
        if not header:
            continue
        yield header
        if payload > 0:
            written = 0
            with child.open("rb") as src:
                while buf := src.read(CHUNK_SIZE):
                    written += len(buf)
                    yield buf
            rem = written % 512
            if rem:
                yield b"\x00" * (512 - rem)
    yield b"\x00" * 1024


def _tar_member_header(path: Path, arcname: str) -> bytes:
    """Build a POSIX tar header for a single regular file."""
    stat_res = path.stat()
    info = tarfile.TarInfo(name=arcname)
    info.size = stat_res.st_size
    info.mtime = int(stat_res.st_mtime)
    info.mode = 0o644
    info.type = tarfile.REGTYPE
    return info.tobuf(tarfile.PAX_FORMAT)


def _ensure_dir(path: Path) -> str:
    """Create directory if missing and return its string path."""
    path.mkdir(parents=True, exist_ok=True)
    return str(path)


class ResticClient:
    """Async wrapper around the restic CLI for FUTO Backups restic endpoints."""
    
    def __init__(
        self,
        config: dict[str, Any],
        cache_dir: str,
        staging_dir: str,
        binary: str,
    ) -> None:
        self._config = config
        self._cache_dir = cache_dir
        self._staging_dir = staging_dir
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
        staging_path = Path(hass.config.path(".storage", CACHE_DIR_NAME, "staging"))
        cache_dir = await hass.async_add_executor_job(_ensure_dir, cache_path)
        staging_dir = await hass.async_add_executor_job(_ensure_dir, staging_path)
        return cls(
            config={
                "backend": "rest",
                "repository": repo_url,
                "username": data[CONF_REPOSITORY_ID],
                "rest_password": data[CONF_SESSION_TOKEN],
                "password": data[CONF_RESTIC_PASSWORD],
            },
            cache_dir=cache_dir,
            staging_dir=staging_dir,
            binary=binary,
        )
    
    def _build_env_and_args(self) -> tuple[dict[str, str], list[str]]:
        tmp_dir = Path(self._staging_dir) / "tmp"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        env = {
            **os.environ,
            "RESTIC_REPOSITORY": self._config["repository"],
            "RESTIC_PASSWORD": self._config["password"],
            "RESTIC_CACHE_DIR": self._cache_dir,
            "TMPDIR": str(tmp_dir),
        }
        env.setdefault("GOGC", "20")
        env.setdefault("GOMEMLIMIT", "4GiB")
        extra_args: list[str] = [
            "--retry-lock",
            "2m",
        ]
        if self._config.get("username"):
            env["RESTIC_REST_USERNAME"] = self._config["username"]
        if self._config.get("rest_password"):
            env["RESTIC_REST_PASSWORD"] = self._config["rest_password"]
        return env, extra_args
    
        async def _run(
        self, *args: str, cwd: Path | None = None, timeout: float = 180.0
    ) -> bytes:
        env, base_args = self._build_env_and_args()
        cmd_args = list(args)
        if (
            cmd_args
            and cmd_args[0] in ("snapshots", "stats")
            and "--no-lock" not in cmd_args
        ):
            cmd_args.insert(1, "--no-lock")

        started = time.monotonic()
        _LOGGER.debug(
            "Running restic command: %s %s (repo=%s)",
            " ".join(base_args),
            " ".join(cmd_args),
            self._config.get("repository"),
        )

        try:
            proc = await asyncio.create_subprocess_exec(
                self._binary,
                *base_args,
                *cmd_args,
                cwd=str(cwd) if cwd is not None else None,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except OSError as err:
            _LOGGER.error("Failed to execute restic (%s): %s", " ".join(cmd_args), err)
            raise BackupAgentError(f"Failed to execute restic: {err}") from err

        assert proc.stdout is not None
        assert proc.stderr is not None
        stdout_chunks: list[bytes] = []
        stderr_chunks: list[bytes] = []

        async def _drain(stream: asyncio.StreamReader, sink: list[bytes]) -> None:
            while chunk := await stream.read(4096):
                sink.append(chunk)

        out_task = asyncio.create_task(_drain(proc.stdout, stdout_chunks))
        err_task = asyncio.create_task(_drain(proc.stderr, stderr_chunks))

        try:
            async with asyncio.timeout(timeout):
                await asyncio.gather(out_task, err_task)
                await proc.wait()
        except TimeoutError as err:
            elapsed = time.monotonic() - started
            if proc.returncode is None:
                proc.terminate()
                with suppress(TimeoutError):
                    async with asyncio.timeout(5.0):
                        await proc.wait()
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
            out_task.cancel()
            err_task.cancel()
            await asyncio.gather(out_task, err_task, return_exceptions=True)
            partial_err = b"".join(stderr_chunks).decode(errors="replace").strip()
            _LOGGER.warning(
                "restic %s timed out after %.1fs (partial stderr=%r)",
                args[0],
                elapsed,
                partial_err,
            )
            raise BackupAgentError(
                f"restic {args[0]} timed out after {timeout:.0f}s"
                + (f": {partial_err}" if partial_err else "")
            ) from err

        elapsed = time.monotonic() - started
        stdout = b"".join(stdout_chunks)
        stderr = b"".join(stderr_chunks)
        err_text = stderr.decode(errors="replace").strip()

        if proc.returncode != 0:
            _LOGGER.warning(
                "restic %s exited with code %s in %.2fs (cache=%s): %s",
                args[0],
                proc.returncode,
                elapsed,
                self._cache_dir,
                err_text or "<empty stderr>",
            )
            raise BackupAgentError(f"restic {args[0]} failed: {err_text}")

        _LOGGER.debug(
            "restic %s succeeded in %.2fs (%d stdout bytes%s)",
            args[0],
            elapsed,
            len(stdout),
            f", stderr={err_text!r}" if err_text else "",
        )
        return stdout
    
    async def _run_backup_with_logs(
        self,
        *backup_args: str,
        backup_id: str,
        expected_bytes: int = 0,
        cwd: Path | None = None,
        on_progress: OnProgressCallback | None = None,
        stdin_stream: AsyncIterator[bytes] | None = None,
    ) -> None:
        """Run `restic backup --json` and emit throttled progress logs."""
        env, base_args = self._build_env_and_args()
        cmd = [
            self._binary,
            *base_args,
            "backup",
            "--read-concurrency",
            "2",
            "--json",
            "--no-scan",
            *backup_args
        ]
        _LOGGER.info("Starting restic backup for %s", backup_id)
    
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(cwd) if cwd is not None else None,
                stdin=asyncio.subprocess.PIPE if stdin_stream is not None else None,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except OSError as err:
            raise BackupAgentError(f"Failed to execute restic: {err}") from err
    
        assert proc.stdout is not None
        assert proc.stderr is not None
    
        stderr_chunks: list[bytes] = []
        bytes_sent = 0
    
        async def _drain_stderr() -> None:
            while chunk := await proc.stderr.read(4096):
                stderr_chunks.append(chunk)
    
        async def _read_json_events() -> None:
            last_log = 0.0
            while raw_line := await proc.stdout.readline():
                line = raw_line.decode(errors="replace").strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except ValueError:
                    _LOGGER.debug("restic [%s]: %s", backup_id, line)
                    continue
    
                msg_type = event.get("message_type")
                if msg_type == "status":
                    reported_done = int(event.get("bytes_done", 0))
                    bytes_done = (
                        bytes_sent
                        if stdin_stream is not None and not reported_done
                        else reported_done
                    )
                    total_bytes = int(event.get("total_bytes", 0)) or expected_bytes
                    if (
                        on_progress is not None
                        and stdin_stream is None
                        and total_bytes > 0
                    ):
                        fraction = min(1.0, bytes_done / total_bytes)
                        on_progress(bytes_uploaded=int(expected_bytes * fraction))
    
                    now = time.monotonic()
                    if now - last_log >= 10.0:
                        last_log = now
                        if total_bytes > 0:
                            pct = min(100.0, (bytes_done / total_bytes) * 100.0)
                        else:
                            pct = float(event.get("percent_done", 0.0)) * 100.0
                        _LOGGER.info(
                            "restic backup %s: %.1f%% (%d / %d bytes, %d files)",
                            backup_id,
                            pct,
                            bytes_done,
                            total_bytes,
                            event.get("files_done", 0),
                        )
                elif msg_type == "summary":
                    _LOGGER.info(
                        "restic backup %s finished: snapshot=%s added=%d bytes processed=%d bytes in %.1fs",
                        backup_id,
                        event.get("snapshot_id", "")[:8],
                        event.get("data_added", 0),
                        event.get("total_bytes_processed", 0),
                        event.get("total_duration", 0.0),
                    )
                elif msg_type == "error":
                    _LOGGER.warning(
                        "restic backup %s warning on %s: %s",
                        backup_id,
                        event.get("item", ""),
                        event.get("error", {}).get("message", line),
                    )
    
        stderr_task = asyncio.create_task(_drain_stderr())
        stdout_task = asyncio.create_task(_read_json_events())
    
        try:
            if stdin_stream is not None:
                assert proc.stdin is not None
                try:
                    async for chunk in stdin_stream:
                        proc.stdin.write(chunk)
                        await proc.stdin.drain()
                        bytes_sent += len(chunk)
                        if on_progress is not None:
                            on_progress(bytes_uploaded=bytes_sent)
                finally:
                    with suppress(OSError):
                        proc.stdin.close()
                        await proc.stdin.wait_closed()
    
            await asyncio.gather(stdout_task, stderr_task)
            await proc.wait()
        except BaseException:
            if proc.returncode is None:
                proc.terminate()
            stdout_task.cancel()
            stderr_task.cancel()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            await proc.wait()
            raise
    
        if proc.returncode != 0:
            err_text = b"".join(stderr_chunks).decode(errors="replace").strip()
            raise BackupAgentError(f"restic backup failed: {err_text}")
    
    async def _run_restore_with_logs(
        self,
        snap_id: str,
        target_dir: Path,
        backup_id: str,
        expected_bytes: int = 0,
    ) -> None:
        """Run `restic restore --json` and emit throttled progress logs."""
        env, base_args = self._build_env_and_args()
        cmd = [
            self._binary,
            *base_args,
            "restore",
            "--json",
            snap_id,
            "--target",
            str(target_dir),
        ]
        _LOGGER.info("Starting restic restore for %s", backup_id)
    
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except OSError as err:
            raise BackupAgentError(f"Failed to execute restic: {err}") from err
    
        assert proc.stdout is not None
        assert proc.stderr is not None
    
        stderr_chunks: list[bytes] = []
    
        async def _drain_stderr() -> None:
            while chunk := await proc.stderr.read(4096):
                stderr_chunks.append(chunk)
    
        async def _read_json_events() -> None:
            last_log = 0.0
            while raw_line := await proc.stdout.readline():
                line = raw_line.decode(errors="replace").strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except ValueError:
                    _LOGGER.debug("restic restore [%s]: %s", backup_id, line)
                    continue
    
                msg_type = event.get("message_type")
                if msg_type == "status":
                    now = time.monotonic()
                    if now - last_log >= 10.0:
                        last_log = now
                        bytes_done = int(event.get("bytes_restored", 0))
                        total_bytes = int(event.get("total_bytes", 0)) or expected_bytes
                        if total_bytes > 0:
                            pct = min(100.0, (bytes_done / total_bytes) * 100.0)
                        else:
                            pct = float(event.get("percent_done", 0.0)) * 100.0
                        _LOGGER.info(
                            "restic restore %s: %.1f%% (%d / %d bytes, %d files)",
                            backup_id,
                            pct,
                            bytes_done,
                            total_bytes,
                            event.get("files_restored", 0),
                        )
                elif msg_type == "summary":
                    _LOGGER.info(
                        "restic restore %s finished: %d bytes across %d files",
                        backup_id,
                        event.get("bytes_restored", 0),
                        event.get("files_restored", 0),
                    )
                elif msg_type == "error":
                    _LOGGER.warning(
                        "restic restore %s warning on %s: %s",
                        backup_id,
                        event.get("item", ""),
                        event.get("error", {}).get("message", line),
                    )
    
        stderr_task = asyncio.create_task(_drain_stderr())
        stdout_task = asyncio.create_task(_read_json_events())
        try:
            await asyncio.gather(stdout_task, stderr_task)
            await proc.wait()
        except BaseException:
            if proc.returncode is None:
                proc.terminate()
            stdout_task.cancel()
            stderr_task.cancel()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            await proc.wait()
            raise
    
        if proc.returncode != 0:
            err_text = b"".join(stderr_chunks).decode(errors="replace").strip()
            raise BackupAgentError(f"restic restore failed: {err_text}")
    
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
    
    async def async_upload(
        self,
        backup: AgentBackup,
        stream: AsyncIterator[bytes],
        on_progress: OnProgressCallback,
    ) -> None:
        """Upload unpacked component files when unencrypted, or raw stream if encrypted."""
        encoded = base64.urlsafe_b64encode(
            json.dumps(backup.as_dict()).encode("utf-8")
        ).decode("ascii")
    
        free_bytes = (
            await asyncio.to_thread(shutil.disk_usage, self._staging_dir)
        ).free
        if backup.protected or (backup.size and free_bytes < backup.size * 2):
            if not backup.protected:
                _LOGGER.warning(
                    "Insufficient staging space for %s (%d free, %d backup); streaming raw via --stdin",
                    backup.backup_id,
                    free_bytes,
                    backup.size,
                )
            async with self._lock:
                await self._run_backup_with_logs(
                    "--stdin",
                    "--stdin-filename",
                    f"{backup.backup_id}.tar",
                    "--tag",
                    f"{ID_PREFIX}{backup.backup_id}",
                    "--tag",
                    f"{META_PREFIX}{encoded}",
                    "--tag",
                    MODE_RAW,
                    backup_id=backup.backup_id,
                    expected_bytes=backup.size,
                    on_progress=on_progress,
                    stdin_stream=stream,
                )
            return
    
        work_dir = Path(
            await asyncio.to_thread(
                tempfile.mkdtemp, prefix="futo_ha_up_", dir=self._staging_dir
            )
        )
        try:
            outer_tar = work_dir / f"{backup.backup_id}.tar"
            stage_dir = work_dir / "stage"
            await asyncio.to_thread(stage_dir.mkdir)
    
            has_existing = False
            async with self._lock:
                try:
                    has_existing = bool(await self._find_snapshots())
                except BackupAgentError:
                    pass
    
            if has_existing:
                transfer_weight, unpack_weight = 0.60, 0.20
            else:
                transfer_weight, unpack_weight = 0.25, 0.15
    
            total = backup.size or 0
            stage_end = int(total * transfer_weight)
            unpack_span = int(total * unpack_weight)
            upload_start = stage_end + unpack_span
            upload_span = max(total - upload_start, 0)
    
            bytes_sent = 0
            handle = await asyncio.to_thread(outer_tar.open, "wb")
            try:
                async for chunk in stream:
                    await asyncio.to_thread(handle.write, chunk)
                    bytes_sent += len(chunk)
                    if total:
                        frac = min(1.0, bytes_sent / total)
                        on_progress(bytes_uploaded=int(stage_end * frac))
            finally:
                await asyncio.to_thread(handle.close)
    
            loop = asyncio.get_running_loop()
    
            def _report_unpack(frac: float) -> None:
                if total:
                    clamped = min(1.0, frac)
                    loop.call_soon_threadsafe(
                        lambda f=clamped: on_progress(
                            bytes_uploaded=stage_end + int(unpack_span * f)
                        )
                    )
    
            await asyncio.to_thread(
                _unpack_outer_tar, outer_tar, stage_dir, _report_unpack
            )
            await asyncio.to_thread(outer_tar.unlink, True)
    
            def _restic_progress(*, bytes_uploaded: int) -> None:
                if total:
                    frac = min(1.0, bytes_uploaded / total)
                    on_progress(bytes_uploaded=upload_start + int(upload_span * frac))
    
            async with self._lock:
                await self._run_backup_with_logs(
                    ".",
                    "--tag",
                    f"{ID_PREFIX}{backup.backup_id}",
                    "--tag",
                    f"{META_PREFIX}{encoded}",
                    "--tag",
                    MODE_UNPACKED,
                    backup_id=backup.backup_id,
                    expected_bytes=backup.size,
                    cwd=stage_dir,
                    on_progress=_restic_progress,
                )
        finally:
            await asyncio.to_thread(shutil.rmtree, work_dir, True)
    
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
        snap_id, backup, tags = await self.async_get(backup_id)
        total_bytes = backup.size or 0
        bytes_read = 0
        last_log = 0.0
        
        def _log_download_progress(chunk_len: int) -> None:
            nonlocal bytes_read, last_log
            bytes_read += chunk_len
            now = time.monotonic()
            if now - last_log >= 10.0:
                last_log = now
                if total_bytes > 0:
                    pct = min(100.0, (bytes_read / total_bytes) * 100.0)
                    _LOGGER.info(
                        "restic download %s: %.1f%% (%d / %d bytes)",
                        backup_id,
                        pct,
                        bytes_read,
                        total_bytes,
                    )
                else:
                    _LOGGER.info("restic download %s: %d bytes", backup_id, bytes_read)
        
        if MODE_UNPACKED in tags:
            work_dir = Path(
                await asyncio.to_thread(
                    tempfile.mkdtemp, prefix="futo_ha_dl_", dir=self._staging_dir
                )
            )
            try:
                restored_dir = work_dir / "restored"
                await asyncio.to_thread(restored_dir.mkdir)
                async with self._lock:
                    await self._run_restore_with_logs(
                        snap_id,
                        restored_dir,
                        backup_id=backup_id,
                        expected_bytes=total_bytes,
                    )
        
                manifest_path = restored_dir / MANIFEST_FILE
                unpacked_names: set[str] = set()
                legacy_gzipped = False
                if await asyncio.to_thread(manifest_path.exists):
                    manifest_raw = await asyncio.to_thread(
                        manifest_path.read_text, encoding="utf-8"
                    )
                    manifest_data = json.loads(manifest_raw)
                    unpacked_names = {
                        item["name"]
                        for item in manifest_data.get("unpacked_tar_members", [])
                    }
                    legacy_gzipped = bool(manifest_data.get("gzipped_tar_members"))
                    await asyncio.to_thread(manifest_path.unlink, True)
        
                backup_json = restored_dir / "backup.json"
                if (unpacked_names or legacy_gzipped) and await asyncio.to_thread(
                    backup_json.exists
                ):
                    meta = json.loads(
                        await asyncio.to_thread(
                            backup_json.read_text, encoding="utf-8"
                        )
                    )
                    meta["compressed"] = False
                    await asyncio.to_thread(
                        backup_json.write_text,
                        json.dumps(meta),
                        encoding="utf-8",
                    )
        
                entries = await asyncio.to_thread(
                    lambda: sorted(restored_dir.iterdir())
                )
                for entry in entries:
                    if entry.is_dir() and entry.name in unpacked_names:
                        inner_size = await asyncio.to_thread(_measure_dir_tar, entry)
                        dir_mtime = int(
                            (await asyncio.to_thread(entry.stat)).st_mtime
                        )
                        header = _tar_bytes_header(
                            f"{entry.name}.tar", inner_size, mtime=dir_mtime
                        )
                        _log_download_progress(len(header))
                        yield header
        
                        loop = asyncio.get_running_loop()
                        queue: asyncio.Queue[bytes | BaseException | None] = (
                            asyncio.Queue(maxsize=16)
                        )
        
                        def _produce(src_dir: Path = entry) -> None:
                            try:
                                for piece in _iter_dir_as_tar(src_dir):
                                    asyncio.run_coroutine_threadsafe(
                                        queue.put(piece), loop
                                    ).result()
                            except BaseException as err:
                                asyncio.run_coroutine_threadsafe(
                                    queue.put(err), loop
                                ).result()
                            finally:
                                asyncio.run_coroutine_threadsafe(
                                    queue.put(None), loop
                                ).result()
        
                        producer = asyncio.create_task(asyncio.to_thread(_produce))
                        try:
                            while (item := await queue.get()) is not None:
                                if isinstance(item, BaseException):
                                    raise item
                                _log_download_progress(len(item))
                                yield item
                        finally:
                            await producer
                            await asyncio.to_thread(shutil.rmtree, entry, True)
        
                        rem = inner_size % 512
                        if rem:
                            pad = b"\x00" * (512 - rem)
                            _log_download_progress(len(pad))
                            yield pad
                        continue
        
                    if not entry.is_file():
                        continue
        
                    header = await asyncio.to_thread(
                        _tar_member_header, entry, entry.name
                    )
                    _log_download_progress(len(header))
                    yield header
        
                    payload_bytes = 0
                    handle = await asyncio.to_thread(entry.open, "rb")
                    try:
                        while chunk := await asyncio.to_thread(
                            handle.read, CHUNK_SIZE
                        ):
                            payload_bytes += len(chunk)
                            _log_download_progress(len(chunk))
                            yield chunk
                    finally:
                        await asyncio.to_thread(handle.close)
                        await asyncio.to_thread(entry.unlink, True)
        
                    rem = payload_bytes % 512
                    if rem:
                        pad = b"\x00" * (512 - rem)
                        _log_download_progress(len(pad))
                        yield pad
        
                trailer = b"\x00" * 1024
                _log_download_progress(len(trailer))
                yield trailer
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
                _log_download_progress(len(chunk))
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
            stats: dict[str, Any] = {}
            try:
                raw_stats = await self._run("stats", "--mode", "raw-data", "--json")
                stats = json.loads(raw_stats or b"{}")
            except (BackupAgentError, ValueError) as err:
                _LOGGER.warning(
                    "Skipping raw-data stats for %s: %s", self._cache_dir, err
                )
    
            dates = [b.date for _, b, _ in snaps if b.date]
            return {
                "snapshot_count": len(snaps),
                "logical_bytes": sum(b.size for _, b, _ in snaps),
                "stored_bytes": stats.get("total_size"),
                "blob_count": stats.get("total_blob_count"),
                "compression_ratio": stats.get("compression_ratio"),
                "last_backup": max(dates) if dates else None,
            }
