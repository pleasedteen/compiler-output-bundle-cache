"""Process-safe, durable artifact cache storage engine.

The on-disk layout is:

``<root>/config.json``                 configurable capacity quotas
``<root>/cache.lock``                  global metadata/commit mutex (flock)
``<root>/meta/index.json``             atomically replaced visible index
``<root>/meta/journal.log``           append-only commit WAL
``<root>/txn/<txn-id>/``               staging and per-transaction lock
``<root>/objects/<txn-id>/<file-id>``  published / orphan payload bytes

Payload bytes are never held in memory as a whole.  All hashing and copying
uses fixed-size chunks, so memory use for a fixed number of entries is
independent of payload size.
"""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from .manifest import PlannedBatch
from . import util as u

_UNSET = object()


@dataclass
class PreparedBatch:
    store: "CacheStore"
    txn_id: str
    txn_dir: Path
    lock_fd: int
    batch: PlannedBatch
    reserved_bytes: int

    def staging_path(self, file_id: str) -> Path:
        return self.txn_dir / "staging" / file_id

    def close(self) -> None:
        try:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(self.lock_fd)
        except OSError:
            pass

    def abort(self) -> None:
        self.close()
        shutil.rmtree(self.txn_dir, ignore_errors=True)


class CacheStore:
    INDEX_FORMAT = "artifact-cache-index/1"
    CONFIG_FORMAT = "artifact-cache-config/1"
    JOURNAL_CHECKPOINT_BYTES = 2 * 1024 * 1024

    def __init__(self, root: str | Path):
        self.root = Path(root)
        if not self.root.is_absolute():
            self.root = Path.cwd() / self.root
        self.root = self.root.resolve(strict=False)
        self.config_path = self.root / "config.json"
        self.lock_path = self.root / "cache.lock"
        self.meta_dir = self.root / "meta"
        self.index_path = self.meta_dir / "index.json"
        self.journal_path = self.meta_dir / "journal.log"
        self.txn_dir = self.root / "txn"
        self.objects_dir = self.root / "objects"

    # ------------------------------------------------------------------ setup

    @classmethod
    def initialize(
        cls,
        root: str | Path,
        *,
        published_limit_bytes: int | None = None,
        total_limit_bytes: int | None = None,
    ) -> "CacheStore":
        _validate_limits(published_limit_bytes, total_limit_bytes)
        store = cls(root)
        store.root.mkdir(parents=True, exist_ok=True)
        store.meta_dir.mkdir(parents=True, exist_ok=True)
        store.txn_dir.mkdir(parents=True, exist_ok=True)
        store.objects_dir.mkdir(parents=True, exist_ok=True)

        # Create the lock file so later open() calls always have a stable inode.
        fd = os.open(store.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        os.close(fd)

        if store.config_path.exists():
            config = u.read_json(store.config_path)
            if published_limit_bytes is not None:
                config["published_limit_bytes"] = published_limit_bytes
            if total_limit_bytes is not None:
                config["total_limit_bytes"] = total_limit_bytes
            _validate_limits(
                config.get("published_limit_bytes"),
                config.get("total_limit_bytes"),
            )
            u.atomic_write_json(store.config_path, config)
        else:
            config = {
                "format": cls.CONFIG_FORMAT,
                "published_limit_bytes": published_limit_bytes,
                "total_limit_bytes": total_limit_bytes,
                "chunk_size": u.CHUNK_SIZE,
                "created_at": u.utc_now_iso(),
            }
            u.atomic_write_json(store.config_path, config)

        if not store.index_path.exists():
            u.atomic_write_json(store.index_path, cls._empty_index())
        if not store.journal_path.exists():
            with open(store.journal_path, "ab"):
                pass
        u.fsync_dir(store.root)
        return store

    def load_config(self) -> dict[str, Any]:
        if not self.config_path.exists():
            raise u.CacheError(
                f"cache is not initialized at {self.root}; run: artifact-cache init --root {self.root}"
            )
        config = u.read_json(self.config_path)
        _validate_limits(
            config.get("published_limit_bytes"), config.get("total_limit_bytes")
        )
        return config

    def update_limits(
        self,
        *,
        published_limit_bytes: int | None | object = _UNSET,
        total_limit_bytes: int | None | object = _UNSET,
    ) -> dict[str, Any]:
        with self.global_lock():
            config = self.load_config()
            if published_limit_bytes is not _UNSET:
                config["published_limit_bytes"] = published_limit_bytes
            if total_limit_bytes is not _UNSET:
                config["total_limit_bytes"] = total_limit_bytes
            _validate_limits(
                config.get("published_limit_bytes"),
                config.get("total_limit_bytes"),
            )
            config["updated_at"] = u.utc_now_iso()
            u.atomic_write_json(self.config_path, config)
            return config

    @staticmethod
    def _empty_index() -> dict[str, Any]:
        return {
            "format": CacheStore.INDEX_FORMAT,
            "commit_generation": 0,
            "next_hit_seq": 1,
            "keys": {},
        }

    # ------------------------------------------------------------------ locks

    @contextmanager
    def global_lock(self) -> Iterator[int]:
        self.root.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield fd
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def load_index_locked(self) -> dict[str, Any]:
        if not self.index_path.exists():
            state = self._empty_index()
            self.save_index_locked(state)
            return state
        try:
            state = u.read_json(self.index_path)
        except (json.JSONDecodeError, OSError) as exc:
            raise u.CacheError(f"cannot read index {self.index_path}: {exc}") from exc
        if not isinstance(state, dict) or not isinstance(state.get("keys"), dict):
            raise u.CacheError("index has invalid format")
        state.setdefault("commit_generation", 0)
        state.setdefault("next_hit_seq", 1)
        return state

    def save_index_locked(self, state: dict[str, Any]) -> None:
        state["format"] = self.INDEX_FORMAT
        u.atomic_write_json(self.index_path, state)

    # ------------------------------------------------------------- journal/WAL

    def _append_journal(self, record: dict[str, Any]) -> None:
        self.meta_dir.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
        fd = os.open(self.journal_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            view = memoryview(line)
            while view:
                written = os.write(fd, view)
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)

    def _replay_journal_locked(self, state: dict[str, Any]) -> dict[str, int]:
        if not self.journal_path.exists() or self.journal_path.stat().st_size == 0:
            return {"records": 0, "applied": 0, "torn_bytes": 0}

        data = self.journal_path.read_bytes()
        offset = 0
        valid_end = 0
        records: list[dict[str, Any]] = []
        for raw_line in data.splitlines(keepends=True):
            line = raw_line.strip()
            line_end = offset + len(raw_line)
            if not line:
                offset = line_end
                valid_end = line_end
                continue
            try:
                record = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                break
            if not isinstance(record, dict) or record.get("type") != "commit":
                break
            records.append(record)
            offset = line_end
            valid_end = line_end

        torn_bytes = max(0, len(data) - valid_end)
        if torn_bytes:
            fd = os.open(self.journal_path, os.O_RDWR)
            try:
                os.ftruncate(fd, valid_end)
                os.fsync(fd)
            finally:
                os.close(fd)

        applied = 0
        current_generation = int(state.get("commit_generation", 0))
        for record in records:
            generation = int(record.get("generation", 0))
            if generation <= current_generation:
                continue
            for key in record.get("evict_keys", []):
                state["keys"].pop(key, None)
            for entry in record.get("upserts", []):
                if isinstance(entry, dict) and isinstance(entry.get("key"), str):
                    state["keys"][entry["key"]] = entry
            state["commit_generation"] = max(current_generation, generation)
            current_generation = state["commit_generation"]
            applied += 1
        return {"records": len(records), "applied": applied, "torn_bytes": torn_bytes}

    def _maybe_checkpoint_journal(self) -> None:
        try:
            if self.journal_path.stat().st_size <= self.JOURNAL_CHECKPOINT_BYTES:
                return
            fd = os.open(self.journal_path, os.O_RDWR | os.O_TRUNC)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except FileNotFoundError:
            pass

    # ------------------------------------------------------------- accounting

    def _referenced_store_paths(self, state: dict[str, Any]) -> set[str]:
        referenced: set[str] = set()
        for entry in state.get("keys", {}).values():
            for file_record in entry.get("files", []):
                store_path = file_record.get("store_path")
                if isinstance(store_path, str):
                    referenced.add(Path(store_path).as_posix())
        return referenced

    def measure_usage_locked(self, state: dict[str, Any]) -> dict[str, Any]:
        published_bytes = 0
        published_files = 0
        for entry in state.get("keys", {}).values():
            for file_record in entry.get("files", []):
                published_bytes += int(file_record.get("size", 0))
                published_files += 1

        staging_actual_bytes = 0
        reserved_bytes = 0
        staging_charge_bytes = 0
        active_transactions = 0

        if self.txn_dir.exists():
            for txn_dir in sorted(p for p in self.txn_dir.iterdir() if p.is_dir()):
                active_transactions += 1
                actual = u.directory_size(txn_dir / "staging")
                reserved = 0
                reservation_path = txn_dir / "reservation.json"
                if reservation_path.exists():
                    try:
                        reservation = u.read_json(reservation_path)
                        reserved = int(reservation.get("reserved_bytes", 0))
                    except (OSError, json.JSONDecodeError, TypeError, ValueError):
                        reserved = 0
                staging_actual_bytes += actual
                reserved_bytes += reserved
                # A declaration reserves capacity even before bytes are written;
                # once data exists, charge the larger of the two.
                staging_charge_bytes += max(actual, reserved)

        referenced = self._referenced_store_paths(state)
        pending_cleanup_bytes = 0
        pending_files = 0
        if self.objects_dir.exists():
            for path in u.iter_regular_files(self.objects_dir):
                rel = path.relative_to(self.root).as_posix()
                if rel not in referenced:
                    pending_cleanup_bytes += path.stat().st_size
                    pending_files += 1

        garbage_dir = self.root / "garbage"
        if garbage_dir.exists():
            pending_cleanup_bytes += u.directory_size(garbage_dir)
            pending_files += sum(1 for _ in u.iter_regular_files(garbage_dir))

        index_bytes = 0
        if self.meta_dir.exists():
            for path in self.meta_dir.iterdir():
                if path.is_file() and "index.json" in path.name:
                    try:
                        index_bytes += path.stat().st_size
                    except FileNotFoundError:
                        pass
        journal_bytes = 0
        try:
            journal_bytes = self.journal_path.stat().st_size
        except FileNotFoundError:
            pass

        total_payload_bytes = (
            published_bytes + staging_charge_bytes + pending_cleanup_bytes
        )
        return {
            "published_bytes": published_bytes,
            "staging_actual_bytes": staging_actual_bytes,
            "reserved_bytes": reserved_bytes,
            "staging_charge_bytes": staging_charge_bytes,
            "pending_cleanup_bytes": pending_cleanup_bytes,
            "total_payload_bytes": total_payload_bytes,
            "index_bytes": index_bytes,
            "journal_bytes": journal_bytes,
            "index_and_journal_bytes": index_bytes + journal_bytes,
            "published_files": published_files,
            "key_count": len(state.get("keys", {})),
            "transaction_dirs": active_transactions,
            "pending_files": pending_files,
        }

    # --------------------------------------------------------------- recovery

    def _sweep_orphan_objects_locked(self, state: dict[str, Any]) -> dict[str, int]:
        referenced = self._referenced_store_paths(state)
        removed_files = 0
        reclaimed_bytes = 0
        if self.objects_dir.exists():
            for path in list(u.iter_regular_files(self.objects_dir)):
                rel = path.relative_to(self.root).as_posix()
                if rel not in referenced:
                    try:
                        size = path.stat().st_size
                        path.unlink()
                        removed_files += 1
                        reclaimed_bytes += size
                    except FileNotFoundError:
                        pass
            # Remove now-empty transaction object directories, but keep objects/.
            for dirpath, dirnames, filenames in os.walk(self.objects_dir, topdown=False):
                if Path(dirpath) == self.objects_dir:
                    continue
                try:
                    os.rmdir(dirpath)
                except OSError:
                    pass

        garbage_dir = self.root / "garbage"
        if garbage_dir.exists():
            reclaimed_bytes += u.directory_size(garbage_dir)
            shutil.rmtree(garbage_dir, ignore_errors=True)

        # Remove atomic-index temporary files left by a killed writer.  The
        # global lock is held here, so no current index replacement is in flight.
        if self.meta_dir.exists():
            for path in self.meta_dir.iterdir():
                if path.is_file() and path.name.startswith(".index.json.tmp-"):
                    try:
                        size = path.stat().st_size
                        path.unlink()
                        reclaimed_bytes += size
                    except FileNotFoundError:
                        pass
        return {"removed_files": removed_files, "reclaimed_bytes": reclaimed_bytes}

    def recover_locked(self, state: dict[str, Any]) -> dict[str, Any]:
        journal_report = self._replay_journal_locked(state)
        if journal_report["applied"]:
            self.save_index_locked(state)

        removed_transactions = 0
        committed_transactions = 0
        reclaimed_txn_bytes = 0
        txn_root = self.txn_dir
        if txn_root.exists():
            for txn_dir in sorted(p for p in txn_root.iterdir() if p.is_dir()):
                lock_path = txn_dir / "txn.lock"
                lock_fd: int | None = None
                try:
                    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        # The originating process is alive and still uploading.
                        os.close(lock_fd)
                        lock_fd = None
                        continue

                    # flock is the fast path.  The active marker is a portable
                    # fallback for filesystems whose advisory locks do not
                    # conflict across independently opened descriptors.
                    if _active_owner_alive(txn_dir / "active.json"):
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                        os.close(lock_fd)
                        lock_fd = None
                        continue

                    txn_bytes = u.directory_size(txn_dir)
                    committed = any(
                        entry.get("txn_id") == txn_dir.name
                        for entry in state.get("keys", {}).values()
                    )
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    os.close(lock_fd)
                    lock_fd = None
                    shutil.rmtree(txn_dir, ignore_errors=True)
                    if committed:
                        committed_transactions += 1
                    else:
                        removed_transactions += 1
                        reclaimed_txn_bytes += txn_bytes
                except FileNotFoundError:
                    pass
                finally:
                    if lock_fd is not None:
                        try:
                            os.close(lock_fd)
                        except OSError:
                            pass

        orphan_report = self._sweep_orphan_objects_locked(state)
        return {
            "journal_records": journal_report["records"],
            "journal_records_applied": journal_report["applied"],
            "torn_journal_bytes": journal_report["torn_bytes"],
            "removed_interrupted_transactions": removed_transactions,
            "removed_committed_transaction_dirs": committed_transactions,
            "reclaimed_staging_bytes": reclaimed_txn_bytes,
            "removed_orphan_files": orphan_report["removed_files"],
            "reclaimed_orphan_bytes": orphan_report["reclaimed_bytes"],
            "reclaimed_payload_bytes": reclaimed_txn_bytes
            + orphan_report["reclaimed_bytes"],
        }

    def recover(self) -> dict[str, Any]:
        with self.global_lock():
            state = self.load_index_locked()
            report = self.recover_locked(state)
            usage = self.measure_usage_locked(state)
            return {"ok": True, "root": str(self.root), "recovery": report, "usage": usage}

    # ------------------------------------------------------------- batch begin

    def begin_batch(self, batch: PlannedBatch) -> PreparedBatch:
        config = self.load_config()
        reserved_bytes = 0
        for planned in batch.files:
            if planned.declared_size is not None:
                reserved_bytes += planned.declared_size
            else:
                try:
                    reserved_bytes += planned.source.stat().st_size
                except OSError:
                    # FIFO/special input may report zero; actual bytes are
                    # accounted while staging.
                    reserved_bytes += 0

        txn_id = f"txn-{time.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:12]}"
        with self.global_lock():
            state = self.load_index_locked()
            self.recover_locked(state)
            usage = self.measure_usage_locked(state)
            total_limit = config.get("total_limit_bytes")
            if (
                total_limit is not None
                and usage["total_payload_bytes"] + reserved_bytes > int(total_limit)
            ):
                raise u.CapacityExceeded(
                    "batch reservation exceeds total payload quota",
                    {
                        "reason": "total_quota",
                        "total_limit_bytes": total_limit,
                        "current_total_payload_bytes": usage["total_payload_bytes"],
                        "reserved_bytes": reserved_bytes,
                        "required_bytes": usage["total_payload_bytes"] + reserved_bytes,
                    },
                )

            txn_dir = self.txn_dir / txn_id
            staging_dir = txn_dir / "staging"
            txn_dir.mkdir(parents=True, exist_ok=False)
            staging_dir.mkdir()
            lock_fd = os.open(txn_dir / "txn.lock", os.O_RDWR | os.O_CREAT, 0o644)
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:  # pragma: no cover - unique id
                os.close(lock_fd)
                shutil.rmtree(txn_dir, ignore_errors=True)
                raise u.CacheError("could not acquire transaction lock") from exc

            u.atomic_write_json(
                txn_dir / "request.json",
                {
                    "batch_id": batch.batch_id,
                    "keys": batch.keys,
                    "created_at": u.utc_now_iso(),
                    "pid": os.getpid(),
                },
            )
            u.atomic_write_json(
                txn_dir / "plan.json",
                [
                    {
                        "key_index": f.key_index,
                        "key": f.key,
                        "file_id": f.file_id,
                        "path": f.rel_path,
                        "source": str(f.source),
                        "declared_size": f.declared_size,
                        "sha256": f.expected_sha256,
                    }
                    for f in batch.files
                ],
            )
            u.atomic_write_json(
                txn_dir / "reservation.json",
                {
                    "reserved_bytes": reserved_bytes,
                    "created_at": u.utc_now_iso(),
                    "pid": os.getpid(),
                },
            )
            u.atomic_write_json(
                txn_dir / "active.json",
                {
                    "txn_id": txn_id,
                    "pid": os.getpid(),
                    "starttime_ticks": _process_starttime_ticks(os.getpid()),
                    "created_at": u.utc_now_iso(),
                },
            )

        return PreparedBatch(
            store=self,
            txn_id=txn_id,
            txn_dir=txn_dir,
            lock_fd=lock_fd,
            batch=batch,
            reserved_bytes=reserved_bytes,
        )

    def write_uploaded(self, prepared: PreparedBatch, records: list[dict[str, Any]]) -> None:
        u.atomic_write_json(prepared.txn_dir / "uploaded.json", records)

    # ------------------------------------------------------------ batch commit

    def commit_manifest(self, batch: PlannedBatch) -> dict[str, Any]:
        prepared = self.begin_batch(batch)
        try:
            uploaded: list[dict[str, Any]] = []
            for planned in batch.files:
                dst = prepared.staging_path(planned.file_id)
                size, digest = u.copy_and_hash(
                    planned.source,
                    dst,
                    expected_size=planned.declared_size,
                    expected_sha256=planned.expected_sha256,
                    chunk_size=int(self.load_config().get("chunk_size", u.CHUNK_SIZE)),
                )
                record = {
                    "key_index": planned.key_index,
                    "key": planned.key,
                    "file_id": planned.file_id,
                    "path": planned.rel_path,
                    "size": size,
                    "sha256": digest,
                }
                uploaded.append(record)
                self.write_uploaded(prepared, uploaded)
            return self.commit_batch(prepared.txn_id)
        except BaseException:
            # A failed upload or rejected final commit removes its private
            # staging area.  Already committed state is never touched here.
            prepared.abort()
            raise
        finally:
            prepared.close()

    def commit_batch(self, txn_id: str) -> dict[str, Any]:
        with self.global_lock():
            config = self.load_config()
            state = self.load_index_locked()
            recovery = self.recover_locked(state)

            txn_dir = self.txn_dir / txn_id
            plan_path = txn_dir / "plan.json"
            if not plan_path.is_file():
                raise u.CacheError(f"transaction plan missing: {plan_path}")
            plan = u.read_json(plan_path)
            uploaded_records: list[dict[str, Any]] = []
            uploaded_path = txn_dir / "uploaded.json"
            if uploaded_path.is_file():
                uploaded_records = u.read_json(uploaded_path)
            uploaded_by_id = {r["file_id"]: r for r in uploaded_records if isinstance(r, dict)}

            file_records: list[dict[str, Any]] = []
            batch_bytes = 0
            for planned in plan:
                file_id = planned["file_id"]
                staging_file = txn_dir / "staging" / file_id
                actual_size, actual_sha = u.sha256_file(staging_file)
                uploaded = uploaded_by_id.get(file_id)
                if uploaded is None:
                    raise u.IntegrityError(f"transaction {txn_id} has no upload record for {file_id}")
                if int(uploaded.get("size", -1)) != actual_size or uploaded.get("sha256") != actual_sha:
                    raise u.IntegrityError(f"staged file changed after upload: {file_id}")
                declared_size = planned.get("declared_size")
                if declared_size is not None and actual_size != int(declared_size):
                    raise u.IntegrityError(
                        f"staged size mismatch for {file_id}: declared {declared_size}, actual {actual_size}"
                    )
                expected_sha = planned.get("sha256")
                if expected_sha and actual_sha != expected_sha.lower():
                    raise u.IntegrityError(f"staged checksum mismatch for {file_id}")

                record = {
                    "key_index": int(planned["key_index"]),
                    "key": planned["key"],
                    "file_id": file_id,
                    "path": planned["path"],
                    "size": actual_size,
                    "sha256": actual_sha,
                    "store_path": f"objects/{txn_id}/{file_id}",
                }
                file_records.append(record)
                batch_bytes += actual_size

            reservation_path = txn_dir / "reservation.json"
            try:
                reservation_path.unlink()
            except FileNotFoundError:
                pass

            usage_before = self.measure_usage_locked(state)
            batch_keys = [item["key"] for item in plan]
            # Preserve manifest key order while grouping files.
            key_order: list[str] = []
            for item in plan:
                if item["key"] not in key_order:
                    key_order.append(item["key"])

            old_entries: dict[str, dict[str, Any] | None] = {
                key: state["keys"].get(key) for key in key_order
            }
            replaced_old_bytes = sum(
                int(entry.get("size", 0)) for entry in old_entries.values() if entry
            )
            planned_published_bytes = (
                usage_before["published_bytes"] - replaced_old_bytes + batch_bytes
            )
            projected_total_before_eviction = (
                usage_before["total_payload_bytes"] - replaced_old_bytes
            )

            published_limit = config.get("published_limit_bytes")
            total_limit = config.get("total_limit_bytes")
            need_published = 0
            if published_limit is not None:
                need_published = max(0, planned_published_bytes - int(published_limit))
            need_total = 0
            if total_limit is not None:
                need_total = max(0, projected_total_before_eviction - int(total_limit))
            needed_bytes = max(need_published, need_total)

            selected_evictions: list[str] = []
            evicted_bytes = 0
            eviction_details: list[dict[str, Any]] = []
            if needed_bytes > 0:
                protected = set(key_order)
                candidates = [
                    entry
                    for key, entry in state["keys"].items()
                    if key not in protected
                ]
                candidates.sort(key=_eviction_sort_key)
                for entry in candidates:
                    if evicted_bytes >= needed_bytes:
                        break
                    selected_evictions.append(entry["key"])
                    evicted_bytes += int(entry.get("size", 0))
                    eviction_details.append(
                        {
                            "key": entry["key"],
                            "size": int(entry.get("size", 0)),
                            "hit_count": int(entry.get("hit_count", 0)),
                            "last_hit_at": entry.get("last_hit_at"),
                        }
                    )
                if evicted_bytes < needed_bytes:
                    raise u.CapacityExceeded(
                        "batch rejected: not enough evictable capacity",
                        {
                            "reason": "insufficient_evictable_capacity",
                            "needed_bytes": needed_bytes,
                            "need_published_bytes": need_published,
                            "need_total_bytes": need_total,
                            "available_evictable_bytes": sum(
                                int(e.get("size", 0)) for e in candidates
                            ),
                            "published_limit_bytes": published_limit,
                            "total_limit_bytes": total_limit,
                            "planned_published_bytes": planned_published_bytes,
                            "projected_total_bytes": projected_total_before_eviction,
                            "batch_keys": key_order,
                        },
                    )

            # Move complete staged payloads into the immutable object area.
            # This adds no duplicate bytes and is safe to retry via recovery.
            object_txn_dir = self.objects_dir / txn_id
            object_txn_dir.mkdir(parents=True, exist_ok=True)
            for record in file_records:
                src = txn_dir / "staging" / record["file_id"]
                dst = self.root / record["store_path"]
                os.rename(src, dst)
            u.fsync_dir(object_txn_dir)
            u.fsync_dir(self.objects_dir)

            generation = int(state.get("commit_generation", 0)) + 1
            committed_at = u.utc_now_iso()
            new_entries: dict[str, dict[str, Any]] = {}
            for key in key_order:
                key_files = [r for r in file_records if r["key"] == key]
                entry_size = sum(int(r["size"]) for r in key_files)
                new_entries[key] = {
                    "key": key,
                    "entry_id": uuid.uuid4().hex,
                    "txn_id": txn_id,
                    "batch_id": (u.read_json(txn_dir / "request.json").get("batch_id") if (txn_dir / "request.json").exists() else None),
                    "generation": generation,
                    "created_at": committed_at,
                    # A replacement is a new payload version: its current bytes
                    # have not yet had a successful delivery.
                    "last_hit_at": None,
                    "hit_count": 0,
                    "hit_seq": 0,
                    "size": entry_size,
                    "file_count": len(key_files),
                    "files": [
                        {
                            "file_id": r["file_id"],
                            "path": r["path"],
                            "size": r["size"],
                            "sha256": r["sha256"],
                            "store_path": r["store_path"],
                        }
                        for r in key_files
                    ],
                }

            evicted_entries = [state["keys"][k] for k in selected_evictions if k in state["keys"]]
            for key in selected_evictions:
                state["keys"].pop(key, None)
            state["keys"].update(new_entries)
            state["commit_generation"] = generation

            journal_record = {
                "type": "commit",
                "txn_id": txn_id,
                "generation": generation,
                "at": committed_at,
                "upserts": list(new_entries.values()),
                "evict_keys": selected_evictions,
            }
            self._append_journal(journal_record)
            # Atomic index replacement is the linearization/visibility point.
            self.save_index_locked(state)

            # Commit is durable and visible.  Reclaim superseded/evicted bytes;
            # a crash here is repaired by orphan sweep on next open.
            for entry in evicted_entries:
                self._delete_entry_files(entry)
            for old_entry in old_entries.values():
                if old_entry is not None:
                    self._delete_entry_files(old_entry)
            orphan_report = self._sweep_orphan_objects_locked(state)
            shutil.rmtree(txn_dir, ignore_errors=True)
            self._maybe_checkpoint_journal()

            usage_after = self.measure_usage_locked(state)
            return {
                "ok": True,
                "status": "committed",
                "root": str(self.root),
                "txn_id": txn_id,
                "generation": generation,
                "batch_id": new_entries[key_order[0]].get("batch_id"),
                "keys": key_order,
                "key_count": len(key_order),
                "file_count": len(file_records),
                "bytes": batch_bytes,
                "evicted_keys": selected_evictions,
                "evicted_bytes": evicted_bytes,
                "eviction_candidates": eviction_details,
                "recovery": recovery,
                "post_commit_orphan_reclaimed_bytes": orphan_report["reclaimed_bytes"],
                "usage": usage_after,
            }

    def _delete_entry_files(self, entry: dict[str, Any]) -> None:
        for file_record in entry.get("files", []):
            store_path = file_record.get("store_path")
            if not isinstance(store_path, str):
                continue
            path = self.root / store_path
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            parent = path.parent
            while parent != self.objects_dir and self.objects_dir in parent.parents:
                try:
                    parent.rmdir()
                except OSError:
                    break
                parent = parent.parent

    # ----------------------------------------------------------------- reads

    def get_many(
        self,
        keys: list[str],
        dest: str | Path,
        *,
        layout: str = "keyed",
    ) -> dict[str, Any]:
        if not keys:
            raise u.UsageError("at least one --key is required")
        if len(set(keys)) != len(keys):
            raise u.UsageError("duplicate --key arguments are not allowed")
        if layout not in {"keyed", "flat"}:
            raise u.UsageError("layout must be 'keyed' or 'flat'")

        dest_path = Path(dest)
        if not dest_path.is_absolute():
            dest_path = Path.cwd() / dest_path
        dest_path = dest_path.resolve(strict=False)
        if dest_path.exists():
            raise u.UsageError(f"destination already exists; choose a new directory: {dest_path}")
        try:
            dest_path.relative_to(self.root)
            raise u.UsageError("destination must be outside the cache root")
        except ValueError:
            pass

        with self.global_lock():
            state = self.load_index_locked()
            self.recover_locked(state)

            delivery_plan: list[dict[str, Any]] = []
            flat_targets: set[Path] = set()
            for key in keys:
                entry = state["keys"].get(key)
                if entry is None:
                    raise u.MissingKey(key)
                for file_record in entry.get("files", []):
                    src = self.root / file_record["store_path"]
                    # Full integrity verification before anything is delivered.
                    u.verify_file(
                        src,
                        int(file_record["size"]),
                        file_record["sha256"],
                        chunk_size=int(self.load_config().get("chunk_size", u.CHUNK_SIZE)),
                    )
                    if layout == "keyed":
                        target = u.safe_join(dest_path, key, file_record["path"])
                    else:
                        target = u.safe_join(dest_path, file_record["path"])
                    if layout == "flat":
                        if target in flat_targets:
                            raise u.UsageError(
                                f"flat layout has overlapping output paths for requested keys: {target}"
                            )
                        flat_targets.add(target)
                    delivery_plan.append(
                        {
                            "key": key,
                            "entry": entry,
                            "file": file_record,
                            "src": src,
                            "dst": target,
                        }
                    )

            try:
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                os.mkdir(dest_path, mode=0o755)
            except FileExistsError as exc:
                raise u.UsageError(f"destination already exists: {dest_path}") from exc

            delivered_files: list[dict[str, Any]] = []
            delivered_bytes = 0
            try:
                for item in delivery_plan:
                    file_record = item["file"]
                    size, digest = u.copy_and_hash(
                        item["src"],
                        item["dst"],
                        expected_size=int(file_record["size"]),
                        expected_sha256=file_record["sha256"],
                        chunk_size=int(self.load_config().get("chunk_size", u.CHUNK_SIZE)),
                    )
                    delivered_bytes += size
                    delivered_files.append(
                        {
                            "key": item["key"],
                            "path": file_record["path"],
                            "delivered_path": str(item["dst"]),
                            "size": size,
                            "sha256": digest,
                        }
                    )
                u.fsync_dir(dest_path)

                # Record one successful group hit only after the whole delivery
                # has been copied and checked.
                now = u.utc_now_iso()
                next_seq = int(state.get("next_hit_seq", 1))
                key_results: list[dict[str, Any]] = []
                for key in keys:
                    entry = state["keys"][key]
                    entry["hit_count"] = int(entry.get("hit_count", 0)) + 1
                    entry["last_hit_at"] = now
                    entry["hit_seq"] = next_seq
                    next_seq += 1
                    key_results.append(self._public_entry(entry, include_files=True))
                state["next_hit_seq"] = next_seq
                self.save_index_locked(state)
            except BaseException:
                shutil.rmtree(dest_path, ignore_errors=True)
                raise

            return {
                "ok": True,
                "status": "hit",
                "root": str(self.root),
                "dest": str(dest_path),
                "layout": layout,
                "key_count": len(keys),
                "file_count": len(delivered_files),
                "bytes": delivered_bytes,
                "keys": key_results,
                "files": delivered_files,
            }

    # ------------------------------------------------------------------ info

    def stats(self) -> dict[str, Any]:
        with self.global_lock():
            config = self.load_config()
            state = self.load_index_locked()
            recovery = self.recover_locked(state)
            usage = self.measure_usage_locked(state)
            return {
                "ok": True,
                "root": str(self.root),
                "config_format": config.get("format"),
                "limits": {
                    "published_limit_bytes": config.get("published_limit_bytes"),
                    "total_limit_bytes": config.get("total_limit_bytes"),
                    "published_limit_human": u.format_bytes(config.get("published_limit_bytes")),
                    "total_limit_human": u.format_bytes(config.get("total_limit_bytes")),
                },
                "usage": {
                    **usage,
                    "published_bytes_human": u.format_bytes(usage["published_bytes"]),
                    "total_payload_bytes_human": u.format_bytes(usage["total_payload_bytes"]),
                    "index_bytes_human": u.format_bytes(usage["index_bytes"]),
                    "journal_bytes_human": u.format_bytes(usage["journal_bytes"]),
                },
                "commit_generation": state.get("commit_generation", 0),
                "recovery": recovery,
            }

    def list_keys(self, *, prefix: str | None = None) -> dict[str, Any]:
        with self.global_lock():
            state = self.load_index_locked()
            self.recover_locked(state)
            entries = [
                self._public_entry(entry, include_files=False)
                for key, entry in sorted(state["keys"].items())
                if prefix is None or key.startswith(prefix)
            ]
            return {
                "ok": True,
                "root": str(self.root),
                "count": len(entries),
                "keys": entries,
            }

    def inspect_key(self, key: str) -> dict[str, Any]:
        with self.global_lock():
            state = self.load_index_locked()
            self.recover_locked(state)
            entry = state["keys"].get(key)
            if entry is None:
                raise u.MissingKey(key)
            return {"ok": True, "root": str(self.root), "key": self._public_entry(entry, include_files=True)}

    @staticmethod
    def _public_entry(entry: dict[str, Any], *, include_files: bool) -> dict[str, Any]:
        result = {
            "key": entry["key"],
            "entry_id": entry.get("entry_id"),
            "txn_id": entry.get("txn_id"),
            "batch_id": entry.get("batch_id"),
            "generation": entry.get("generation"),
            "created_at": entry.get("created_at"),
            "last_hit_at": entry.get("last_hit_at"),
            "hit_count": int(entry.get("hit_count", 0)),
            "hit_seq": int(entry.get("hit_seq", 0)),
            "size": int(entry.get("size", 0)),
            "file_count": int(entry.get("file_count", len(entry.get("files", [])))),
        }
        if include_files:
            result["files"] = entry.get("files", [])
        return result


def _validate_limits(published: int | None, total: int | None) -> None:
    if published is not None and (not isinstance(published, int) or published < 0):
        raise u.UsageError("published limit must be a non-negative integer or null")
    if total is not None and (not isinstance(total, int) or total < 0):
        raise u.UsageError("total limit must be a non-negative integer or null")
    if published is not None and total is not None and published > total:
        raise u.UsageError("published_limit_bytes must be <= total_limit_bytes")


def _process_starttime_ticks(pid: int) -> int | None:
    """Return the process start time from /proc/<pid>/stat (field 22)."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
        after_comm = raw[raw.rfind(")") + 2 :]
        fields = after_comm.split()
        # fields[0] is stat field 3 (state); starttime is field 22.
        return int(fields[19])
    except (OSError, IndexError, ValueError):
        return None


def _active_owner_alive(marker_path: Path) -> bool:
    """Best-effort liveness check for a transaction's originating process."""
    try:
        marker = u.read_json(marker_path)
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(marker, dict):
        return False
    pid = marker.get("pid")
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    expected_start = marker.get("starttime_ticks")
    if isinstance(expected_start, int):
        actual_start = _process_starttime_ticks(pid)
        if actual_start is not None and actual_start != expected_start:
            return False
    return True


def _eviction_sort_key(entry: dict[str, Any]) -> tuple[int, int, str]:
    """Never-hit entries first; among hit entries, oldest success sequence first."""
    hit_count = int(entry.get("hit_count", 0))
    if hit_count == 0 or int(entry.get("hit_seq", 0)) == 0:
        return (0, int(entry.get("generation", 0)), str(entry.get("key", "")))
    return (1, int(entry.get("hit_seq", 0)), str(entry.get("key", "")))
