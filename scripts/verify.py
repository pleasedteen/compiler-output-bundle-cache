#!/usr/bin/env python3
"""Self-contained concurrency, atomicity, quota and recovery verification.

Run from the repository root:

    python3 -I scripts/verify.py

The script creates all payloads and manifests under a temporary directory,
spawns the real ``bin/artifact-cache`` entry point as independent processes,
and exercises:

* atomic multi-key commit and all-or-nothing multi-key delivery;
* checksum corruption and missing-key misses without half delivery;
* concurrent batch commits/gets and no mixed versions in a batch;
* a commit paused while reading a FIFO, while queries and another commit run;
* SIGKILL recovery with staging space reclaimed and old published data intact;
* never-hit-first / LRU eviction and whole-batch quota rejection.

It uses only the Python standard library and is designed to finish well under
80 seconds.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from artifact_cache import util as u  # noqa: E402
from artifact_cache.store import CacheStore  # noqa: E402

CLI_BASE = [sys.executable, "-I", str(REPO_ROOT / "bin" / "artifact-cache")]
KIB = 1024
MIB = 1024 * KIB


class CheckFailure(AssertionError):
    pass


CHECKS = 0


def check(condition: bool, message: str) -> None:
    global CHECKS
    if not condition:
        raise CheckFailure(message)
    CHECKS += 1
    print(f"  [PASS] {message}", flush=True)


def section(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


def info(message: str) -> None:
    print(f"  [INFO] {message}", flush=True)


def run_cli(args: list[str], *, timeout: float = 60.0) -> "CliResult":
    cmd = CLI_BASE + [str(a) for a in args]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            cwd=str(REPO_ROOT),
        )
    except subprocess.TimeoutExpired as exc:
        raise CheckFailure(f"CLI timeout: {' '.join(cmd)}\n{exc.stdout or ''}\n{exc.stderr or ''}") from exc
    data = None
    try:
        data = json.loads(proc.stdout)
    except (json.JSONDecodeError, TypeError):
        data = None
    return CliResult(proc.returncode, data, proc.stdout, proc.stderr, cmd)


class CliResult:
    def __init__(self, rc: int, data: dict[str, Any] | None, stdout: str, stderr: str, cmd: list[str]):
        self.rc = rc
        self.data = data if isinstance(data, dict) else {}
        self.stdout = stdout
        self.stderr = stderr
        self.cmd = cmd

    def expect_ok(self, what: str) -> dict[str, Any]:
        if self.rc != 0 or not self.data.get("ok", False):
            raise CheckFailure(
                f"{what} failed rc={self.rc}\nCMD: {' '.join(self.cmd)}\n"
                f"STDOUT:\n{self.stdout[:4000]}\nSTDERR:\n{self.stderr[:4000]}"
            )
        return self.data


def write_pattern(path: Path, size: int, seed: int = 0) -> bytes:
    block = bytes((i * 7 + seed * 13 + (i // 17)) & 0xFF for i in range(256))
    data = (block * (size // 256 + 1))[:size]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return data


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def make_manifest(path: Path, keys: list[dict[str, Any]]) -> Path:
    manifest = {"version": 1, "keys": keys}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return path


def simple_commit(
    cache: Path,
    key: str,
    size: int,
    seed: int,
    work: Path,
    *,
    file_name: str = "payload.bin",
    timeout: float = 30.0,
) -> CliResult:
    data_dir = work / "payloads" / re.sub(r"[^A-Za-z0-9_.-]+", "_", key)
    src = data_dir / file_name
    expected = write_pattern(src, size, seed)
    manifest = data_dir / "manifest.json"
    make_manifest(
        manifest,
        [
            {
                "key": key,
                "files": [{"path": file_name, "source": str(src), "size": size}],
            }
        ],
    )
    result = run_cli(["commit", "--root", cache, "--manifest", manifest], timeout=timeout)
    result.expected_bytes = expected  # type: ignore[attr-defined]
    return result


def list_key_map(cache: Path, prefix: str | None = None) -> dict[str, dict[str, Any]]:
    args = ["list", "--root", cache]
    if prefix is not None:
        args += ["--prefix", prefix]
    data = run_cli(args).expect_ok("list")
    return {entry["key"]: entry for entry in data.get("keys", [])}


def delivered_file(dest: Path, key: str, rel_path: str) -> Path:
    return dest / key / rel_path


def wait_for_staging_file(cache: Path, min_size: int, timeout: float = 8.0) -> tuple[Path, int]:
    deadline = time.monotonic() + timeout
    best: Path | None = None
    best_size = 0
    while time.monotonic() < deadline:
        staging_root = cache / "txn"
        if staging_root.exists():
            candidates = [p for p in staging_root.glob("*/staging/*") if p.is_file()]
            for path in candidates:
                try:
                    size = path.stat().st_size
                except FileNotFoundError:
                    continue
                if size > best_size:
                    best, best_size = path, size
            if best is not None and best_size >= min_size:
                return best, best_size
        time.sleep(0.02)
    raise CheckFailure(f"timed out waiting for staging file >= {min_size}; last={best} size={best_size}")


def kill_process_tree(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def phase_functional(work: Path) -> None:
    section("1/6 基本原子批次、多键查询、完整性与替换")
    root = work / "functional"
    cache = root / "cache"
    data = root / "data"
    r1_header = data / "round1" / "include" / "version.h"
    r1_desc = data / "round1" / "build-description.json"
    write_text(r1_header, "#pragma once\n#define BUILD_ROUND 1\n#define VERSION \"1.0.0\"\n")
    write_text(r1_desc, json.dumps({"round": 1, "header": "include/version.h", "files": ["version.h"]}, indent=2))
    m1 = root / "manifest-round1.json"
    make_manifest(
        m1,
        [
            {
                "key": "func/header",
                "files": [{"path": "include/version.h", "source": str(r1_header)}],
            },
            {
                "key": "func/description",
                "files": [{"path": "build-description.json", "source": str(r1_desc)}],
            },
        ],
    )
    init = run_cli(
        ["init", "--root", cache, "--published-limit", "16MiB", "--total-limit", "32MiB"]
    ).expect_ok("functional init")
    check(init["limits"]["published_limit_bytes"] == 16 * MIB, "可配置 published 上限被保存")

    commit1 = run_cli(["commit", "--root", cache, "--manifest", m1]).expect_ok("round1 commit")
    check(commit1["generation"] == 1 and commit1["key_count"] == 2, "两个键在同一事务中提交（generation=1）")
    check(commit1["bytes"] == r1_header.stat().st_size + r1_desc.stat().st_size, "批次字节数统计正确")

    out1 = root / "out-round1"
    get1 = run_cli(
        ["get", "--root", cache, "--key", "func/header", "--key", "func/description", "--dest", out1]
    ).expect_ok("round1 multi-key get")
    check(get1["status"] == "hit" and get1["file_count"] == 2, "多键查询一次命中整组两个文件")
    h = delivered_file(out1, "func/header", "include/version.h")
    d = delivered_file(out1, "func/description", "build-description.json")
    check(h.read_bytes() == r1_header.read_bytes(), "交付头文件内容一致")
    check(json.loads(d.read_text())["round"] == 1, "交付编译描述内容一致")

    out_hit = root / "out-round1-again"
    run_cli(["get", "--root", cache, "--key", "func/header", "--key", "func/description", "--dest", out_hit]).expect_ok("second get")
    store = CacheStore(cache)
    entry = store.inspect_key("func/header")["key"]
    check(entry["hit_count"] == 2 and entry["hit_seq"] == 3, "整组成功交付后两个键记录成功命中时间/序号")

    missing_dest = root / "out-missing"
    missing = run_cli(
        ["get", "--root", cache, "--key", "func/does-not-exist", "--key", "func/header", "--dest", missing_dest]
    )
    check(missing.rc == 3 and missing.data.get("status") == "miss", "缺键返回退出码 3 和 miss")
    check(missing.data.get("reason") == "missing_key", "miss 原因是 missing_key")
    check(not missing_dest.exists(), "缺键时不创建交付目录，不留下半套结果")

    corrupt_entry = store.inspect_key("func/header")["key"]
    corrupt_path = cache / corrupt_entry["files"][0]["store_path"]
    corrupt_path.write_bytes(b"CORRUPTED-BYTES")
    corrupt_dest = root / "out-corrupt"
    corrupt_get = run_cli(
        ["get", "--root", cache, "--key", "func/header", "--key", "func/description", "--dest", corrupt_dest]
    )
    check(corrupt_get.rc == 3 and corrupt_get.data.get("reason") == "corrupt_file", "校验失败返回 corrupt_file/miss")
    check(not corrupt_dest.exists(), "损坏时不交付任何文件")

    r2_header = data / "round2" / "include" / "version.h"
    r2_desc = data / "round2" / "build-description.json"
    r2_extra = data / "round2" / "notes.txt"
    write_text(r2_header, "#pragma once\n#define BUILD_ROUND 2\n#define VERSION \"2.0.0\"\n")
    write_text(r2_desc, json.dumps({"round": 2, "header": "include/version.h"}, indent=2))
    write_text(r2_extra, "round 2 extra generated artifact\n")
    m2 = root / "manifest-round2.json"
    make_manifest(
        m2,
        [
            {
                "key": "func/header",
                "files": [{"path": "include/version.h", "source": str(r2_header)}],
            },
            {
                "key": "func/description",
                "files": [{"path": "build-description.json", "source": str(r2_desc)}],
            },
            {
                "key": "func/extra",
                "files": [{"path": "notes.txt", "source": str(r2_extra)}],
            },
        ],
    )
    commit2 = run_cli(["commit", "--root", cache, "--manifest", m2]).expect_ok("round2 replacement commit")
    check(commit2["generation"] == 2 and commit2["key_count"] == 3, "替换旧两键并新增一键在同一批生效")

    out2 = root / "out-round2"
    get2 = run_cli(
        [
            "get", "--root", cache,
            "--key", "func/header", "--key", "func/description", "--key", "func/extra",
            "--dest", out2,
        ]
    ).expect_ok("round2 get")
    check(delivered_file(out2, "func/header", "include/version.h").read_bytes() == r2_header.read_bytes(), "替换后头文件为新版本")
    check(json.loads(delivered_file(out2, "func/description", "build-description.json").read_text())["round"] == 2, "替换后编译描述为新版本")
    check(delivered_file(out2, "func/extra", "notes.txt").read_bytes() == r2_extra.read_bytes(), "同批新增键可一起取回")

    existing_dest = run_cli(
        ["get", "--root", cache, "--key", "func/extra", "--dest", out2]
    )
    check(existing_dest.rc == 2, "调用方指定已存在目录时拒绝，要求新目录")

    stats = run_cli(["stats", "--root", cache]).expect_ok("stats")
    usage = stats["usage"]
    check(usage["index_bytes"] > 0 and usage["journal_bytes"] > 0, "索引和 WAL 日志大小被单独统计")
    check(usage["staging_actual_bytes"] == 0 and usage["pending_cleanup_bytes"] == 0, "正常提交后暂存和待清理均为 0")
    check(usage["total_payload_bytes"] == usage["published_bytes"], "容量总量只统计载荷，不包含索引/日志")
    info(f"functional cache usage: {u.format_bytes(usage['published_bytes'])} payload, "
         f"index {u.format_bytes(usage['index_bytes'])}, journal {u.format_bytes(usage['journal_bytes'])}")


def phase_concurrent_workers(work: Path) -> None:
    section("2/6 八个独立进程并发提交和查询")
    root = work / "concurrent"
    cache = root / "cache"
    run_cli(["init", "--root", cache, "--published-limit", "32MiB", "--total-limit", "64MiB"]).expect_ok("conc init")
    n_workers = 8

    def commit_worker(i: int) -> tuple[int, CliResult | None, Exception | None]:
        try:
            key_h = f"conc/w{i}/header"
            key_d = f"conc/w{i}/description"
            d = root / "worker" / f"w{i}"
            header = d / "include" / "widget.h"
            desc = d / "description.json"
            payload = write_pattern(d / "extra.bin", 20 * KIB, seed=100 + i)
            write_text(header, f"#pragma once\n#define WORKER_ID {i}\n#define WIDGET_SIZE {len(payload)}\n")
            write_text(desc, json.dumps({"worker": i, "payload_sha_like": payload[:8].hex()}))
            manifest = d / "manifest.json"
            make_manifest(
                manifest,
                [
                    {"key": key_h, "files": [{"path": "include/widget.h", "source": str(header)}]},
                    {"key": key_d, "files": [{"path": "description.json", "source": str(desc)}]},
                    {"key": f"conc/w{i}/payload", "files": [{"path": "extra.bin", "source": str(d / "extra.bin"), "size": len(payload)}]},
                ],
            )
            result = run_cli(["commit", "--root", cache, "--manifest", manifest], timeout=45)
            return i, result, None
        except Exception as exc:  # noqa: BLE001
            return i, None, exc

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        commit_results = list(pool.map(commit_worker, range(n_workers)))
    for i, result, exc in commit_results:
        if exc is not None:
            raise CheckFailure(f"worker {i} commit raised: {exc!r}")
        result.expect_ok(f"worker {i} concurrent commit")
        check(result.data["key_count"] == 3, f"worker {i} 的三键批次提交成功")

    def get_worker(i: int) -> tuple[int, bool, str]:
        dest_root = root / "gets"
        dest_root.mkdir(parents=True, exist_ok=True)
        dest = dest_root / f"w{i}"
        result = run_cli(
            [
                "get", "--root", cache,
                "--key", f"conc/w{i}/header",
                "--key", f"conc/w{i}/description",
                "--key", f"conc/w{i}/payload",
                "--dest", dest,
            ],
            timeout=45,
        )
        if result.rc != 0:
            return i, False, result.stderr or result.stdout
        header = delivered_file(dest, f"conc/w{i}/header", "include/widget.h")
        desc = delivered_file(dest, f"conc/w{i}/description", "description.json")
        payload = delivered_file(dest, f"conc/w{i}/payload", "extra.bin")
        ok = (
            f"#define WORKER_ID {i}\n" in header.read_text()
            and json.loads(desc.read_text())["worker"] == i
            and payload.stat().st_size == 20 * KIB
        )
        return i, ok, "" if ok else "delivered content mismatch"

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        get_results = list(pool.map(get_worker, range(n_workers)))
    for i, ok, err in get_results:
        check(ok, f"worker {i} 并发多键取回内容正确" + (f" ({err})" if err else ""))

    stats = run_cli(["stats", "--root", cache]).expect_ok("conc stats")
    check(stats["usage"]["key_count"] == 24, "8 个并发批次共 24 个键全部可见")


def phase_atomic_versions(work: Path) -> None:
    section("3/6 并发替换时多键查询始终来自同一版本")
    root = work / "versions"
    cache = root / "cache"
    run_cli(["init", "--root", cache, "--published-limit", "64MiB", "--total-limit", "128MiB"]).expect_ok("version init")

    base = root / "base"
    h0 = base / "version.h"
    d0 = base / "description.json"
    write_text(h0, "#define SHARED_VERSION 0\n")
    write_text(d0, json.dumps({"version": 0}))
    make_manifest(
        root / "base.json",
        [
            {"key": "shared/header", "files": [{"path": "version.h", "source": str(h0)}]},
            {"key": "shared/description", "files": [{"path": "description.json", "source": str(d0)}]},
        ],
    )
    run_cli(["commit", "--root", cache, "--manifest", root / "base.json"]).expect_ok("base shared batch")

    observed: list[int] = []
    errors: list[str] = []
    observed_lock = threading.Lock()
    writer_done = threading.Event()
    versions = 10

    def writer() -> None:
        try:
            for version in range(1, versions + 1):
                vdir = root / "versions-data" / f"v{version}"
                header = vdir / "version.h"
                desc = vdir / "description.json"
                write_text(header, f"#define SHARED_VERSION {version}\n#define BUILD_ROUND {version}\n")
                write_text(desc, json.dumps({"version": version, "round": version}))
                manifest = vdir / "manifest.json"
                make_manifest(
                    manifest,
                    [
                        {"key": "shared/header", "files": [{"path": "version.h", "source": str(header)}]},
                        {"key": "shared/description", "files": [{"path": "description.json", "source": str(desc)}]},
                    ],
                )
                result = run_cli(["commit", "--root", cache, "--manifest", manifest], timeout=30)
                if result.rc != 0:
                    errors.append(f"writer v{version}: rc={result.rc} {result.stdout} {result.stderr}")
                time.sleep(0.12)
        finally:
            writer_done.set()

    read_root = root / "reads"
    read_root.mkdir(parents=True, exist_ok=True)

    def reader(reader_id: int) -> None:
        for attempt in range(18):
            dest = read_root / f"r{reader_id}-a{attempt}"
            result = run_cli(
                ["get", "--root", cache, "--key", "shared/header", "--key", "shared/description", "--dest", dest],
                timeout=30,
            )
            if result.rc != 0:
                errors.append(f"reader {reader_id} attempt {attempt}: rc={result.rc} {result.stdout} {result.stderr}")
                time.sleep(0.02)
                continue
            try:
                header_text = delivered_file(dest, "shared/header", "version.h").read_text()
                desc_json = json.loads(delivered_file(dest, "shared/description", "description.json").read_text())
                match = re.search(r"SHARED_VERSION (\d+)", header_text)
                header_version = int(match.group(1)) if match else -1
                desc_version = int(desc_json["version"])
                if header_version != desc_version:
                    errors.append(
                        f"mixed visible state at {dest}: header={header_version}, description={desc_version}"
                    )
                else:
                    with observed_lock:
                        observed.append(header_version)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"reader {reader_id} validation error: {exc!r}")
            finally:
                shutil.rmtree(dest, ignore_errors=True)
            time.sleep(0.03)

    writer_thread = threading.Thread(target=writer, name="version-writer")
    reader_threads = [threading.Thread(target=reader, args=(i,), name=f"reader-{i}") for i in range(4)]
    start = time.monotonic()
    writer_thread.start()
    for thread in reader_threads:
        thread.start()
    writer_thread.join(timeout=40)
    for thread in reader_threads:
        thread.join(timeout=40)
    elapsed = time.monotonic() - start

    check(not writer_thread.is_alive(), "版本写入线程在时限内完成")
    check(not any(t.is_alive() for t in reader_threads), "并发读线程在时限内完成")
    check(not errors, "所有并发读均命中且头文件/描述版本成对一致" + (f"；错误={errors[:3]}" if errors else ""))
    check(len(observed) >= 12, f"并发期间完成 {len(observed)} 次一致多键读取")
    check(len(set(observed)) >= 3, f"读取覆盖多个原子版本（观察到 {sorted(set(observed))}）")
    info(f"版本一致性并发耗时 {elapsed:.1f}s，观察版本 {sorted(set(observed))}")


def phase_paused_input(work: Path) -> None:
    section("4/6 提交输入暂停时，查询和额度允许的发布不被阻塞")
    root = work / "paused"
    cache = root / "cache"
    run_cli(["init", "--root", cache, "--published-limit", "8MiB", "--total-limit", "16MiB"]).expect_ok("pause init")

    existing_src = root / "existing.txt"
    write_text(existing_src, "existing published artifact\n")
    existing_manifest = root / "existing.json"
    make_manifest(
        existing_manifest,
        [{"key": "pause/existing", "files": [{"path": "existing.txt", "source": str(existing_src)}]}],
    )
    run_cli(["commit", "--root", cache, "--manifest", existing_manifest]).expect_ok("pause existing commit")

    payload_size = 512 * KIB
    expected = root / "paused-expected.bin"
    expected_data = write_pattern(expected, payload_size, seed=77)
    fifo = root / "input.fifo"
    if fifo.exists():
        fifo.unlink()
    os.mkfifo(fifo)
    pause_manifest = root / "pause-manifest.json"
    make_manifest(
        pause_manifest,
        [
            {
                "key": "pause/paused-batch",
                "files": [{"path": "paused.bin", "source": str(fifo), "size": payload_size}],
            }
        ],
    )

    hold_seconds = 4.0
    producer_code = r"""
import sys, time
fifo_path, expected_path, chunk_text, hold_text = sys.argv[1:5]
chunk = int(chunk_text)
hold = float(hold_text)
data = open(expected_path, "rb").read()
with open(fifo_path, "wb") as out:
    out.write(data[:chunk])
    out.flush()
    time.sleep(hold)
    for start in range(chunk, len(data), chunk):
        out.write(data[start:start + chunk])
        out.flush()
        time.sleep(0.02)
"""
    producer = subprocess.Popen(
        [sys.executable, "-I", "-c", producer_code, str(fifo), str(expected), str(64 * KIB), str(hold_seconds)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    pause_proc: subprocess.Popen | None = None
    try:
        pause_proc = subprocess.Popen(
            CLI_BASE + ["commit", "--root", str(cache), "--manifest", str(pause_manifest)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=str(REPO_ROOT),
        )
        staging_path, staging_size = wait_for_staging_file(cache, min_size=64 * KIB)
        check(pause_proc.poll() is None, "暂停的提交进程仍在读取 FIFO 输入")
        info(f"暂停提交已写入暂存 {staging_size} B（{staging_path.parent.parent.name}），输入将保持暂停 {hold_seconds:.0f}s")
        concurrent_started = time.monotonic()

        query_dest = root / "query-while-paused"
        query = run_cli(
            ["get", "--root", cache, "--key", "pause/existing", "--dest", query_dest],
            timeout=20,
        )
        query.expect_ok("query while another upload is paused")
        check(
            (query_dest / "pause/existing" / "existing.txt").read_bytes() == existing_src.read_bytes(),
            "暂停期间其他进程的查询成功",
        )

        inter_src = root / "interleaved.txt"
        write_text(inter_src, "committed while paused\n")
        inter_manifest = root / "interleaved.json"
        make_manifest(
            inter_manifest,
            [{"key": "pause/interleaved", "files": [{"path": "interleaved.txt", "source": str(inter_src)}]}],
        )
        inter_commit = run_cli(
            ["commit", "--root", cache, "--manifest", inter_manifest], timeout=20
        )
        inter_commit.expect_ok("interleaved commit while paused")
        check(inter_commit.data["keys"] == ["pause/interleaved"], "暂停期间额度允许的新提交成功")

        inter_dest = root / "interleaved-dest"
        inter_get = run_cli(
            ["get", "--root", cache, "--key", "pause/interleaved", "--dest", inter_dest], timeout=20
        ).expect_ok("interleaved get")
        check(
            (inter_dest / "pause/interleaved" / "interleaved.txt").read_text() == "committed while paused\n",
            "暂停期间提交的新键可立即查询",
        )
        info(f"暂停窗口内完成查询+交错提交+取回，耗时 {time.monotonic() - concurrent_started:.2f}s")
    finally:
        if pause_proc is not None and pause_proc.poll() is None:
            # Give the slow producer enough time to finish normally; the test
            # above has already proven non-blocking behavior.
            try:
                pause_proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                kill_process_tree(pause_proc)
        try:
            producer.wait(timeout=10)
        except subprocess.TimeoutExpired:
            kill_process_tree(producer)

    assert pause_proc is not None
    stdout, stderr = pause_proc.communicate(timeout=5) if pause_proc.poll() is None else (
        pause_proc.stdout.read() if pause_proc.stdout else "",
        pause_proc.stderr.read() if pause_proc.stderr else "",
    )
    if pause_proc.returncode != 0:
        raise CheckFailure(f"paused commit did not finish: rc={pause_proc.returncode}\n{stdout}\n{stderr}")
    paused_result = json.loads(stdout)
    check(paused_result["status"] == "committed" and paused_result["bytes"] == payload_size, "暂停输入恢复后整批提交完成")
    if producer.returncode not in (0, None):
        info(f"producer return code {producer.returncode} (stderr={producer.stderr.read().decode(errors='replace')[:500]})")

    final_dest = root / "paused-final"
    run_cli(
        ["get", "--root", cache, "--key", "pause/paused-batch", "--dest", final_dest], timeout=20
    ).expect_ok("paused batch final get")
    delivered = delivered_file(final_dest, "pause/paused-batch", "paused.bin")
    check(delivered.read_bytes() == expected_data, "FIFO 慢速输入的载荷校验和内容完全一致")


def phase_kill_recovery(work: Path) -> None:
    section("5/6 SIGKILL 后恢复：已发布保留、中断批次回收")
    root = work / "recovery"
    cache = root / "cache"
    run_cli(["init", "--root", cache, "--published-limit", "16MiB", "--total-limit", "32MiB"]).expect_ok("recovery init")

    keep_size = 256 * KIB
    keep_src = root / "keep.bin"
    keep_data = write_pattern(keep_src, keep_size, seed=5)
    keep_manifest = root / "keep.json"
    make_manifest(
        keep_manifest,
        [
            {
                "key": "recovery/keep",
                "files": [{"path": "keep.bin", "source": str(keep_src), "size": keep_size}],
            },
            {
                "key": "recovery/keep-desc",
                "files": [{"path": "desc.json", "source": str(_write_json(root / "keep-desc.json", {"kept": True}))}],
            },
        ],
    )
    run_cli(["commit", "--root", cache, "--manifest", keep_manifest]).expect_ok("keep commit before kill")

    kill_size = 4 * MIB
    kill_expected = root / "killed-expected.bin"
    write_pattern(kill_expected, kill_size, seed=9)
    fifo = root / "kill-input.fifo"
    if fifo.exists():
        fifo.unlink()
    os.mkfifo(fifo)
    kill_manifest = root / "kill-manifest.json"
    make_manifest(
        kill_manifest,
        [
            {
                "key": "recovery/killed",
                "files": [{"path": "killed.bin", "source": str(fifo), "size": kill_size}],
            }
        ],
    )
    producer_code = r"""
import sys, time
fifo_path, expected_path = sys.argv[1:3]
data = open(expected_path, "rb").read()
with open(fifo_path, "wb") as out:
    for start in range(0, len(data), 64 * 1024):
        out.write(data[start:start + 64 * 1024])
        out.flush()
        time.sleep(0.02)
"""
    producer = subprocess.Popen(
        [sys.executable, "-I", "-c", producer_code, str(fifo), str(kill_expected)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    kill_proc = subprocess.Popen(
        CLI_BASE + ["commit", "--root", str(cache), "--manifest", str(kill_manifest)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=str(REPO_ROOT),
    )
    try:
        staging_path, staging_size = wait_for_staging_file(cache, min_size=1 * MIB)
        check(kill_proc.poll() is None, "被强制终止的提交正在写入暂存")
        txn_id = staging_path.parent.parent.name
        leftover_before = u.directory_size(cache / "txn")
        info(f"发送 SIGKILL 给提交进程 {kill_proc.pid}（txn={txn_id}, staging={staging_size} B, txn 目录={leftover_before} B）")
        kill_proc.kill()
        kill_rc = kill_proc.wait(timeout=5)
        check(kill_rc == -9, "写进程被 SIGKILL 强制终止")
        kill_process_tree(producer)

        recover = run_cli(["recover", "--root", cache], timeout=20).expect_ok("explicit recovery")
        rep = recover["recovery"]
        check(rep["removed_interrupted_transactions"] >= 1, "恢复识别并删除中断事务")
        check(rep["reclaimed_staging_bytes"] >= 1 * MIB, f"恢复收回遗留暂存空间（{u.format_bytes(rep['reclaimed_staging_bytes'])}）")
        check(recover["usage"]["staging_actual_bytes"] == 0, "恢复后暂存字节归零")
        check(recover["usage"]["pending_cleanup_bytes"] == 0, "恢复后待清理孤儿载荷归零")
        check(not list((cache / "txn").iterdir()), "事务目录已清空")

        keep_dest = root / "keep-after-recovery"
        keep_get = run_cli(
            ["get", "--root", cache, "--key", "recovery/keep", "--key", "recovery/keep-desc", "--dest", keep_dest],
            timeout=20,
        ).expect_ok("published data survives restart/recovery")
        check(
            delivered_file(keep_dest, "recovery/keep", "keep.bin").read_bytes() == keep_data,
            "已经生效的发布在写进程被杀后完整保留",
        )
        check(json.loads(delivered_file(keep_dest, "recovery/keep-desc", "desc.json").read_text())["kept"] is True, "同批描述也保留")

        killed_dest = root / "killed-after-recovery"
        killed_get = run_cli(
            ["get", "--root", cache, "--key", "recovery/killed", "--dest", killed_dest], timeout=20
        )
        check(killed_get.rc == 3 and killed_get.data.get("reason") == "missing_key", "中断批次未生效，查询为 miss")
        check(not killed_dest.exists(), "中断批次没有交付半套结果")

        stats = run_cli(["stats", "--root", cache]).expect_ok("recovery stats")
        check(stats["usage"]["published_bytes"] == keep_size + len(json.dumps({"kept": True}).encode()), "容量账只保留已发布批次")
        info(f"恢复报告：{json.dumps(rep, ensure_ascii=False)}")
    finally:
        kill_process_tree(kill_proc)
        kill_process_tree(producer)


def _write_json(path: Path, obj: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj), encoding="utf-8")
    return path


def phase_capacity(work: Path) -> None:
    section("6/6 容量上限、LRU 回收与整批拒绝")
    root = work / "capacity"
    cache = root / "cap-cache"
    run_cli(
        ["init", "--root", cache, "--published-limit", "300KiB", "--total-limit", "2MiB"]
    ).expect_ok("capacity init")
    size_100 = 100 * KIB

    a = simple_commit(cache, "cap/a", size_100, seed=1, work=root)
    a.expect_ok("commit A")
    b = simple_commit(cache, "cap/b", size_100, seed=2, work=root)
    b.expect_ok("commit B")
    c = simple_commit(cache, "cap/c", size_100, seed=3, work=root)
    c.expect_ok("commit C")
    check(set(list_key_map(cache, "cap/")) == {"cap/a", "cap/b", "cap/c"}, "三个 100KiB 条目占满 300KiB 发布额度")

    get_a = run_cli(["get", "--root", cache, "--key", "cap/a", "--dest", root / "get-a"]).expect_ok("get A")
    check((root / "get-a" / "cap/a" / "payload.bin").stat().st_size == size_100, "A 成功命中")

    d = simple_commit(cache, "cap/d", size_100, seed=4, work=root)
    d_data = d.expect_ok("commit D with eviction")
    check(d_data["evicted_keys"] == ["cap/b"], "新批次需要空间时先回收从未命中且最旧的 B")
    check(set(list_key_map(cache, "cap/")) == {"cap/a", "cap/c", "cap/d"}, "B 被回收，A/C/D 仍可用")

    run_cli(["get", "--root", cache, "--key", "cap/c", "--dest", root / "get-c"]).expect_ok("get C")
    run_cli(["get", "--root", cache, "--key", "cap/d", "--dest", root / "get-d"]).expect_ok("get D")

    e = simple_commit(cache, "cap/e", size_100, seed=5, work=root)
    e_data = e.expect_ok("commit E with LRU eviction")
    check(e_data["evicted_keys"] == ["cap/a"], "全部候选都命中过时，按最近成功命中序号回收最旧的 A")
    check(set(list_key_map(cache, "cap/")) == {"cap/c", "cap/d", "cap/e"}, "A 被回收，C/D/E 保留")

    run_cli(["get", "--root", cache, "--key", "cap/e", "--dest", root / "get-e"]).expect_ok("get E")
    g = simple_commit(cache, "cap/g", size_100, seed=7, work=root)
    g_data = g.expect_ok("commit G with LRU eviction")
    check(g_data["evicted_keys"] == ["cap/c"], "E 已刷新命中时间后，最旧命中的 C 被回收")
    current = list_key_map(cache, "cap/")
    check(set(current) == {"cap/d", "cap/e", "cap/g"}, "LRU 顺序正确，剩余 D/E/G")

    f = simple_commit(cache, "cap/f", 400 * KIB, seed=6, work=root)
    check(f.rc == 4 and f.data.get("status") == "rejected" and f.data.get("reason") == "capacity",
          "无法腾够空间时整批 F 被拒绝（退出码 4）")
    details = f.data.get("details", {})
    check(details.get("reason") == "insufficient_evictable_capacity", "拒绝原因包含可回收容量不足明细")
    check(set(list_key_map(cache, "cap/")) == {"cap/d", "cap/e", "cap/g"}, "拒绝后原有条目仍完整可用")
    for key, seed in [("cap/d", 4), ("cap/e", 5), ("cap/g", 7)]:
        dest = root / f"after-reject-{key.split('/')[1]}"
        result = run_cli(["get", "--root", cache, "--key", key, "--dest", dest]).expect_ok(f"existing {key} after rejection")
        delivered = delivered_file(dest, key, "payload.bin")
        check(delivered.stat().st_size == size_100, f"被保护的原有条目 {key} 可取回")

    stats = run_cli(["stats", "--root", cache]).expect_ok("capacity stats")
    usage = stats["usage"]
    check(usage["key_count"] == 3 and usage["published_bytes"] == 3 * size_100, "拒绝批次的暂存已清理，发布用量回到 300KiB")
    check(usage["staging_actual_bytes"] == 0 and usage["pending_cleanup_bytes"] == 0, "拒绝后没有遗留暂存/待清理空间")

    total_root = work / "total-cap"
    total_cache = total_root / "cache"
    run_cli(["init", "--root", total_cache, "--published-limit", "256KiB", "--total-limit", "256KiB"]).expect_ok("total quota init")
    keep = simple_commit(total_cache, "tot/keep", 100 * KIB, seed=11, work=total_root)
    keep.expect_ok("total quota existing commit")
    big = simple_commit(total_cache, "tot/big", 200 * KIB, seed=12, work=total_root)
    check(big.rc == 4 and big.data.get("details", {}).get("reason") == "total_quota", "总量上限（含暂存预留）在输入前拒绝超配额整批")
    keep_get = run_cli(["get", "--root", total_cache, "--key", "tot/keep", "--dest", total_root / "keep-out"])
    keep_get.expect_ok("existing entry after total quota rejection")
    check((total_root / "keep-out" / "tot/keep" / "payload.bin").exists(), "总量拒绝后旧条目交付正常")
    total_stats = run_cli(["stats", "--root", total_cache]).expect_ok("total stats")
    check(total_stats["usage"]["published_bytes"] == 100 * KIB and total_stats["usage"]["staging_actual_bytes"] == 0, "总量拒绝未影响旧条目且无暂存残留")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", default=None, help="保留/指定工作目录（默认使用临时目录并在成功后清理）")
    parser.add_argument("--keep", action="store_true", help="成功后保留临时工作目录")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    started = time.monotonic()
    if args.work_dir:
        work = Path(args.work_dir).resolve()
        work.mkdir(parents=True, exist_ok=True)
        keep_work = True
    else:
        work = Path(tempfile.mkdtemp(prefix="artifact-cache-verify-"))
        keep_work = args.keep
    print(f"Artifact cache verification")
    print(f"Repository: {REPO_ROOT}")
    print(f"Work dir:   {work}")
    print(f"Python:     {sys.version.split()[0]}")
    succeeded = False
    try:
        phase_functional(work)
        phase_concurrent_workers(work)
        phase_atomic_versions(work)
        phase_paused_input(work)
        phase_kill_recovery(work)
        phase_capacity(work)
        succeeded = True
    except CheckFailure as exc:
        print(f"\n[FAIL] {exc}", file=sys.stderr, flush=True)
        print(f"Work directory retained for inspection: {work}", file=sys.stderr, flush=True)
        return 1
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        print(f"\n[FAIL] unexpected error; work directory: {work}", file=sys.stderr, flush=True)
        return 1
    finally:
        elapsed = time.monotonic() - started
        if succeeded and not keep_work:
            shutil.rmtree(work, ignore_errors=True)
        print(f"\nChecks passed: {CHECKS}")
        print(f"Elapsed: {elapsed:.1f}s (limit 80s)")
        if elapsed >= 80:
            print("[FAIL] verification exceeded 80 seconds", file=sys.stderr)
        elif succeeded:
            print("ALL VERIFICATION CHECKS PASSED")
    return 0 if succeeded and time.monotonic() - started < 80 else 1


if __name__ == "__main__":
    raise SystemExit(main())
