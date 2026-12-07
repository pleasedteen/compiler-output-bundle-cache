"""Command-line interface for the local artifact cache."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Sequence

from . import util as u
from .manifest import load_manifest
from .store import CacheStore


def print_json(payload: Any, *, stream: Any = sys.stdout) -> None:
    json.dump(payload, stream, ensure_ascii=False, indent=2, sort_keys=False)
    stream.write("\n")


def _parse_limit(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        return u.parse_size(value)
    except ValueError as exc:
        raise u.UsageError(str(exc)) from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="artifact-cache",
        description="本地持久化、多进程安全的 C++ 构建产物缓存（Python 标准库实现）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="初始化缓存目录和容量配置")
    p_init.add_argument("--root", required=True, help="缓存根目录（建议本地文件系统）")
    p_init.add_argument(
        "--published-limit",
        default=None,
        help="已发布载荷上限，如 256MiB；省略表示不限制",
    )
    p_init.add_argument(
        "--total-limit",
        default=None,
        help="全部载荷上限（含暂存和待清理），如 512MiB；省略表示不限制",
    )
    p_init.set_defaults(func=cmd_init)

    p_commit = sub.add_parser("commit", help="原子提交一个批次的多个键和文件")
    p_commit.add_argument("--root", required=True)
    p_commit.add_argument("--manifest", required=True, help="批次清单 JSON")
    p_commit.add_argument(
        "--base-dir",
        default=None,
        help="清单中相对 source 的基准目录，默认为清单所在目录",
    )
    p_commit.set_defaults(func=cmd_commit)

    p_get = sub.add_parser("get", help="查询一个或多个键，并整组交付到新目录")
    p_get.add_argument("--root", required=True)
    p_get.add_argument("--key", action="append", required=True, help="缓存键，可重复")
    p_get.add_argument("--dest", required=True, help="调用方指定的新目录（必须不存在）")
    p_get.add_argument(
        "--layout",
        choices=["keyed", "flat"],
        default="keyed",
        help="keyed=dest/<key>/<path>（默认，避免键间冲突）；flat=dest/<path>",
    )
    p_get.set_defaults(func=cmd_get)

    p_stats = sub.add_parser("stats", help="查看容量口径、用量和索引/日志开销")
    p_stats.add_argument("--root", required=True)
    p_stats.set_defaults(func=cmd_stats)

    p_list = sub.add_parser("list", help="列出当前可见键")
    p_list.add_argument("--root", required=True)
    p_list.add_argument("--prefix", default=None, help="只列出该前缀的键")
    p_list.set_defaults(func=cmd_list)

    p_inspect = sub.add_parser("inspect", help="查看单个键的元数据和存储路径")
    p_inspect.add_argument("--root", required=True)
    p_inspect.add_argument("--key", required=True)
    p_inspect.set_defaults(func=cmd_inspect)

    p_recover = sub.add_parser("recover", help="执行崩溃恢复并回收遗留暂存/孤儿载荷")
    p_recover.add_argument("--root", required=True)
    p_recover.set_defaults(func=cmd_recover)

    p_config = sub.add_parser("config", help="查看或修改容量上限")
    p_config.add_argument("--root", required=True)
    p_config.add_argument("--set-published-limit", default=None, help="新的已发布载荷上限")
    p_config.add_argument("--set-total-limit", default=None, help="新的全部载荷上限")
    p_config.set_defaults(func=cmd_config)

    return parser


def cmd_init(args: argparse.Namespace) -> int:
    published = _parse_limit(args.published_limit)
    total = _parse_limit(args.total_limit)
    store = CacheStore.initialize(
        args.root,
        published_limit_bytes=published,
        total_limit_bytes=total,
    )
    config = store.load_config()
    print_json(
        {
            "ok": True,
            "status": "initialized",
            "root": str(store.root),
            "limits": {
                "published_limit_bytes": config.get("published_limit_bytes"),
                "total_limit_bytes": config.get("total_limit_bytes"),
                "published_limit_human": u.format_bytes(config.get("published_limit_bytes")),
                "total_limit_human": u.format_bytes(config.get("total_limit_bytes")),
            },
            "next": "artifact-cache commit --root <root> --manifest <manifest.json>",
        }
    )
    return 0


def cmd_commit(args: argparse.Namespace) -> int:
    batch = load_manifest(args.manifest, args.base_dir)
    store = CacheStore(args.root)
    result = store.commit_manifest(batch)
    print_json(result)
    return 0


def cmd_get(args: argparse.Namespace) -> int:
    store = CacheStore(args.root)
    result = store.get_many(args.key, args.dest, layout=args.layout)
    print_json(result)
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    store = CacheStore(args.root)
    print_json(store.stats())
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    store = CacheStore(args.root)
    print_json(store.list_keys(prefix=args.prefix))
    return 0


def cmd_inspect(args: argparse.Namespace) -> int:
    store = CacheStore(args.root)
    print_json(store.inspect_key(args.key))
    return 0


def cmd_recover(args: argparse.Namespace) -> int:
    store = CacheStore(args.root)
    print_json(store.recover())
    return 0


def cmd_config(args: argparse.Namespace) -> int:
    store = CacheStore(args.root)
    if args.set_published_limit is None and args.set_total_limit is None:
        print_json({"ok": True, "root": str(store.root), "config": store.load_config()})
        return 0
    updates: dict[str, int | None] = {}
    if args.set_published_limit is not None:
        updates["published_limit_bytes"] = _parse_limit(args.set_published_limit)
    if args.set_total_limit is not None:
        updates["total_limit_bytes"] = _parse_limit(args.set_total_limit)
    config = store.update_limits(**updates)  # type: ignore[arg-type]
    print_json({"ok": True, "status": "updated", "root": str(store.root), "config": config})
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except u.MissError as exc:
        print_json(
            {
                "ok": False,
                "status": "miss",
                "reason": getattr(exc, "reason", "miss"),
                "error": str(exc),
            }
        )
        return exc.exit_code
    except u.CapacityExceeded as exc:
        print_json(
            {
                "ok": False,
                "status": "rejected",
                "reason": "capacity",
                "error": str(exc),
                "details": exc.details,
            }
        )
        return exc.exit_code
    except u.CacheError as exc:
        print_json(
            {"ok": False, "status": "error", "error": str(exc)},
            stream=sys.stderr,
        )
        return exc.exit_code
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print_json(
            {"ok": False, "status": "error", "error": f"{type(exc).__name__}: {exc}"},
            stream=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
