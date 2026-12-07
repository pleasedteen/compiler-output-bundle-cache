"""Batch manifest parsing and normalization.

A manifest describes one atomic batch.  Every key in ``keys`` is committed and
made visible by the same index replacement.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .util import ManifestError, validate_key, validate_relative_path


@dataclass(frozen=True)
class PlannedFile:
    key_index: int
    key: str
    file_id: str
    rel_path: str
    source: Path
    declared_size: int | None
    expected_sha256: str | None


@dataclass
class PlannedBatch:
    manifest_path: Path | None
    batch_id: str | None
    keys: list[str]
    files: list[PlannedFile] = field(default_factory=list)

    @property
    def declared_bytes(self) -> int:
        return sum(f.declared_size or 0 for f in self.files)


def _optional_sha(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ManifestError("sha256 must be a string")
    v = value.strip().lower()
    if len(v) != 64 or any(c not in "0123456789abcdef" for c in v):
        raise ManifestError("sha256 must be 64 hexadecimal characters")
    return v


def load_manifest(manifest_path: str | Path, base_dir: str | Path | None = None) -> PlannedBatch:
    manifest_path = Path(manifest_path)
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ManifestError(f"manifest not found: {manifest_path}") from exc
    except json.JSONDecodeError as exc:
        raise ManifestError(f"invalid manifest JSON {manifest_path}: {exc}") from exc

    if not isinstance(raw, dict):
        raise ManifestError("manifest root must be a JSON object")
    keys_raw = raw.get("keys")
    if not isinstance(keys_raw, list) or not keys_raw:
        raise ManifestError("manifest must contain a non-empty 'keys' array")

    manifest_base = Path(base_dir) if base_dir else manifest_path.parent
    batch_id = raw.get("batch_id")
    if batch_id is not None and (not isinstance(batch_id, str) or not batch_id.strip()):
        raise ManifestError("batch_id must be a non-empty string")

    seen_keys: set[str] = set()
    planned: list[PlannedFile] = []
    key_names: list[str] = []

    for key_index, key_item in enumerate(keys_raw):
        if not isinstance(key_item, dict):
            raise ManifestError(f"keys[{key_index}] must be an object")
        key = validate_key(str(key_item.get("key", "")))
        if key in seen_keys:
            raise ManifestError(f"duplicate key in one batch: {key!r}")
        seen_keys.add(key)
        key_names.append(key)

        files_raw = key_item.get("files")
        if not isinstance(files_raw, list) or not files_raw:
            raise ManifestError(f"key {key!r} must contain a non-empty 'files' array")

        seen_paths: set[str] = set()
        for file_index, file_item in enumerate(files_raw):
            if not isinstance(file_item, dict):
                raise ManifestError(f"{key}.files[{file_index}] must be an object")
            rel_path = validate_relative_path(
                str(file_item.get("path", "")), what=f"{key}.files[{file_index}].path"
            )
            if rel_path in seen_paths:
                raise ManifestError(f"duplicate file path in key {key!r}: {rel_path!r}")
            seen_paths.add(rel_path)

            source_value = file_item.get("source")
            if not isinstance(source_value, str) or not source_value:
                raise ManifestError(f"{key}.{rel_path}: 'source' is required")
            source = Path(source_value)
            if not source.is_absolute():
                source = manifest_base / source
            source = source.resolve(strict=False)

            declared_size = file_item.get("size")
            if declared_size is not None:
                if isinstance(declared_size, bool) or not isinstance(declared_size, int):
                    raise ManifestError(f"{key}.{rel_path}.size must be an integer")
                if declared_size < 0:
                    raise ManifestError(f"{key}.{rel_path}.size must be non-negative")

            expected_sha = _optional_sha(file_item.get("sha256"))
            file_id = f"k{key_index:03d}-f{file_index:03d}"
            planned.append(
                PlannedFile(
                    key_index=key_index,
                    key=key,
                    file_id=file_id,
                    rel_path=rel_path,
                    source=source,
                    declared_size=declared_size,
                    expected_sha256=expected_sha,
                )
            )

    return PlannedBatch(
        manifest_path=manifest_path.resolve(strict=False),
        batch_id=batch_id,
        keys=key_names,
        files=planned,
    )
