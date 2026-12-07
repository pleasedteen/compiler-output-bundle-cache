"""Small filesystem and parsing helpers used by the artifact cache."""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any, Iterator, Tuple

CHUNK_SIZE = 1024 * 1024

_SIZE_RE = re.compile(
    r"^\s*(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>[KMGTP]?)(?:i?B|B)?\s*$",
    re.IGNORECASE,
)
_SIZE_FACTORS = {
    "": 1,
    "B": 1,
    "K": 1024,
    "KB": 1024,
    "KIB": 1024,
    "M": 1024**2,
    "MB": 1024**2,
    "MIB": 1024**2,
    "G": 1024**3,
    "GB": 1024**3,
    "GIB": 1024**3,
    "T": 1024**4,
    "TB": 1024**4,
    "TIB": 1024**4,
    "P": 1024**5,
    "PB": 1024**5,
    "PIB": 1024**5,
}


def parse_size(text: str | int | None) -> int | None:
    """Parse a byte count such as ``256KiB`` or ``1048576``.

    ``None`` means an unlimited quota.
    """
    if text is None:
        return None
    if isinstance(text, int):
        if text < 0:
            raise ValueError("size must be non-negative")
        return text
    if isinstance(text, float):
        return int(text)
    s = str(text).strip()
    if s.lower() in {"none", "unlimited", "-1"}:
        return None
    m = _SIZE_RE.match(s)
    if not m:
        raise ValueError(f"invalid size: {text!r}")
    value = float(m.group("value"))
    unit = (m.group("unit") or "").upper()
    # The regex consumes an optional B separately; normalise KiB/KB forms.
    raw_unit = m.group("unit") or ""
    suffix = s[m.end("value") :].strip().upper().replace(" ", "")
    if suffix in {"B", "IB"}:
        unit = raw_unit.upper()
    elif suffix:
        unit = suffix
    factor = _SIZE_FACTORS.get(unit)
    if factor is None:
        raise ValueError(f"unknown size unit in: {text!r}")
    return int(value * factor)


def format_bytes(num: int | float | None) -> str:
    if num is None:
        return "unlimited"
    num = float(num)
    if num < 1024:
        return f"{int(num)} B"
    units = ["KiB", "MiB", "GiB", "TiB", "PiB"]
    value = num / 1024.0
    for unit in units:
        if value < 1024 or unit == units[-1]:
            if value >= 100:
                return f"{value:.0f} {unit}"
            return f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{num:.0f} B"


def utc_now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def sha256_file(path: str | Path, chunk_size: int = CHUNK_SIZE) -> Tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


def copy_and_hash(
    src: str | Path,
    dst: str | Path,
    expected_size: int | None = None,
    expected_sha256: str | None = None,
    chunk_size: int = CHUNK_SIZE,
) -> Tuple[int, str]:
    """Stream-copy a file while hashing it.

    Raw ``os.read``/``os.write`` loops keep peak memory bounded by
    ``chunk_size`` and make a blocked FIFO read observable as staged bytes.
    """
    src = Path(src)
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    h = hashlib.sha256()
    size = 0
    src_fd = os.open(src, os.O_RDONLY)
    dst_fd = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        while True:
            chunk = os.read(src_fd, chunk_size)
            if not chunk:
                break
            h.update(chunk)
            view = memoryview(chunk)
            while view:
                written = os.write(dst_fd, view)
                view = view[written:]
            size += len(chunk)
        os.fsync(dst_fd)
    finally:
        os.close(src_fd)
        os.close(dst_fd)
    if expected_size is not None and size != expected_size:
        raise IntegrityError(
            f"size mismatch for {src}: expected {expected_size}, got {size}"
        )
    actual_sha = h.hexdigest()
    if expected_sha256 and actual_sha.lower() != expected_sha256.lower():
        raise IntegrityError(
            f"sha256 mismatch for {src}: expected {expected_sha256}, got {actual_sha}"
        )
    return size, actual_sha


def verify_file(
    path: str | Path,
    expected_size: int | None,
    expected_sha256: str | None,
    chunk_size: int = CHUNK_SIZE,
) -> Tuple[int, str]:
    path = Path(path)
    if not path.is_file():
        raise MissingArtifact(f"payload file missing: {path}")
    size, digest = sha256_file(path, chunk_size)
    if expected_size is not None and size != expected_size:
        raise IntegrityError(
            f"size mismatch for {path}: expected {expected_size}, got {size}"
        )
    if expected_sha256 and digest.lower() != expected_sha256.lower():
        raise IntegrityError(
            f"sha256 mismatch for {path}: expected {expected_sha256}, got {digest}"
        )
    return size, digest


def fsync_dir(path: str | Path) -> None:
    path = Path(path)
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_json(path: str | Path, obj: Any, *, indent: int | None = 2) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{os.urandom(6).hex()}")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=indent, sort_keys=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        fsync_dir(path.parent)
    except BaseException:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass
        raise


def read_json(path: str | Path) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def write_json(path: str | Path, obj: Any) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())


def validate_relative_path(value: str, *, what: str = "path") -> str:
    if not isinstance(value, str) or not value:
        raise ManifestError(f"{what} must be a non-empty string")
    if "\x00" in value:
        raise ManifestError(f"{what} contains NUL byte")
    if value.startswith("/") or value.startswith("\\"):
        raise ManifestError(f"{what} must be relative: {value!r}")
    parts = value.split("/")
    if any(part == "" for part in parts):
        raise ManifestError(f"{what} has empty path component: {value!r}")
    if any(part in {".", ".."} for part in parts):
        raise ManifestError(f"{what} must not contain '.' or '..': {value!r}")
    if len(value) > 4096:
        raise ManifestError(f"{what} is too long")
    return value


def validate_key(key: str) -> str:
    validate_relative_path(key, what="key")
    if len(key) > 1024:
        raise ManifestError("key is too long")
    # Keep keys filesystem-friendly and unambiguous in JSON/CLI output.
    forbidden = set('\n\r\t')
    if any(ch in forbidden for ch in key):
        raise ManifestError(f"key contains control characters: {key!r}")
    return key


def safe_join(base: str | Path, *parts: str) -> Path:
    base_path = Path(base).resolve(strict=False)
    target = base_path.joinpath(*parts)
    try:
        target.resolve(strict=False).relative_to(base_path)
    except ValueError as exc:
        raise ManifestError(f"path escapes destination: {parts!r}") from exc
    return target


def directory_size(path: str | Path) -> int:
    total = 0
    root = Path(path)
    if not root.exists():
        return 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            p = Path(dirpath) / name
            try:
                if p.is_file() and not p.is_symlink():
                    total += p.stat().st_size
            except FileNotFoundError:
                pass
    return total


def iter_regular_files(root: str | Path) -> Iterator[Path]:
    root = Path(root)
    if not root.exists():
        return
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            p = Path(dirpath) / name
            try:
                if p.is_file() and not p.is_symlink():
                    yield p
            except FileNotFoundError:
                continue


class CacheError(Exception):
    exit_code = 1


class UsageError(CacheError):
    exit_code = 2


class ManifestError(UsageError):
    pass


class MissError(CacheError):
    exit_code = 3


class MissingKey(MissError):
    def __init__(self, key: str):
        super().__init__(f"key not found: {key}")
        self.key = key
        self.reason = "missing_key"


class MissingArtifact(MissError):
    def __init__(self, message: str):
        super().__init__(message)
        self.reason = "missing_file"


class IntegrityError(MissError):
    def __init__(self, message: str):
        super().__init__(message)
        self.reason = "corrupt_file"


class CapacityExceeded(CacheError):
    exit_code = 4

    def __init__(self, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.details = details or {}
