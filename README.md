# Artifact Cache — 多进程 C++ 构建产物本地缓存

用 Python 标准库实现的**本地持久化产物缓存**，供多个相互独立的 C++ 代码生成/编译进程共用。它把同一轮生成的头文件、编译描述等组织成一个原子批次：整批提交、整批可见、整组校验并交付，避免构建过程混用新旧版本。

- 无第三方依赖，Python 3.10+
- 多进程安全：`flock` 全局元数据锁 + 每事务锁 + 进程存活标记
- 原子批次：WAL + 原子替换的 `meta/index.json`
- 多键查询来自同一个索引可见状态
- SHA-256 + 大小完整性校验；缺键/损坏一律 miss，不产生半套交付
- `published` 与 `total` 双容量上限；LRU 回收策略；额度不足整批拒绝
- SIGKILL 后可恢复：已提交发布保留，中断暂存和孤儿载荷被回收
- 提供真实多进程并发、FIFO 暂停输入、SIGKILL 恢复和容量淘汰的一键验证

## 1. 快速开始

仓库中的可运行入口是 [`bin/artifact-cache`](bin/artifact-cache)（也可以用 `python3 -m artifact_cache`）：

```bash
cd /workspace

# 初始化缓存；容量单位支持 B、KiB/MiB/GiB，也支持 K/M/G
./bin/artifact-cache init \
  --root .cache/codegen \
  --published-limit 64MiB \
  --total-limit 128MiB
```

自带一个 C++ codegen 示例清单 [`examples/manifest.json`](examples/manifest.json)：

```bash
# 原子提交两个键：头文件 + 编译描述
./bin/artifact-cache commit \
  --root .cache/codegen \
  --manifest examples/manifest.json

# 一次查询两个键，并交付到一个必须不存在的新目录
./bin/artifact-cache get \
  --root .cache/codegen \
  --dest /tmp/codegen-round-1 \
  --key codegen/version-header \
  --key codegen/build-description
```

默认使用 `keyed` 布局，交付结果为：

```text
/tmp/codegen-round-1/
├── codegen/
│   ├── version-header/
│   │   └── include/version.h
│   └── build-description/
│       └── build-description.json
```

命令输出 JSON。成功时 `get` 返回 `"status": "hit"`；缺键或校验失败返回 `"status": "miss"` 和退出码 `3`。

也可以安装为控制台命令（可选）：

```bash
python3 -m pip install -e .
artifact-cache --help
```

## 2. 批次清单接口

`commit --manifest manifest.json` 的格式如下：

```json
{
  "version": 1,
  "batch_id": "codegen-round-42",
  "keys": [
    {
      "key": "codegen/round-42/header",
      "files": [
        {
          "path": "include/version.h",
          "source": "/path/to/generated/version.h",
          "size": 1234,
          "sha256": "可选的 64 位十六进制摘要"
        }
      ]
    },
    {
      "key": "codegen/round-42/build-description",
      "files": [
        {
          "path": "build-description.json",
          "source": "/path/to/build-description.json"
        }
      ]
    }
  ]
}
```

规则：

- 一个清单就是一个事务；其中所有键**一起新增或替换**，索引只有在整批元数据和 WAL 落盘后才切换。
- 同一清单内键不能重复；同一键内 `path` 不能重复。
- `path` 是键包内的相对路径，禁止绝对路径、`..` 和空组件。
- `source` 可以是绝对路径；相对路径相对于清单所在目录，或用 `--base-dir` 指定。
- `size`/`sha256` 可选；提交时会流式计算实际大小和 SHA-256，并在最终提交前重新核对暂存文件。
- 一个键可以包含多个文件；一个查询可以包含多个键。

C++ 构建进程只需在代码生成完成后写出清单并调用 CLI。[`examples/cpp_cache_client.cpp`](examples/cpp_cache_client.cpp) 是一个 `fork/exec` 薄封装，可按如下方式编译使用：

```bash
g++ -std=c++17 -O2 -Wall examples/cpp_cache_client.cpp -o /tmp/cpp_cache_client

ARTIFACT_CACHE_BIN=/workspace/bin/artifact-cache \
  /tmp/cpp_cache_client commit \
  --root /workspace/.cache/codegen \
  --manifest /workspace/examples/manifest.json
```

C++ 侧根据退出码处理：`0` 成功；`3` 表示缺键或损坏，应重新生成/重建；`4` 表示容量拒绝；`2` 表示参数或目标目录错误。

## 3. 命令与退出码

| 命令 | 作用 |
| --- | --- |
| `init --root DIR [--published-limit S] [--total-limit S]` | 创建缓存、配置和空索引；重复执行可更新已给出的限额 |
| `commit --root DIR --manifest FILE [--base-dir DIR]` | 原子提交一个多键批次 |
| `get --root DIR --key K [--key K ...] --dest NEW_DIR [--layout keyed\|flat]` | 校验并整组交付 |
| `stats --root DIR` | 查看限额、载荷用量、暂存/待清理、索引和日志开销 |
| `list --root DIR [--prefix P]` | 列出当前可见键及命中统计 |
| `inspect --root DIR --key K` | 查看键元数据和内部存储路径 |
| `recover --root DIR` | 显式执行崩溃恢复和空间回收 |
| `config --root DIR [--set-published-limit S] [--set-total-limit S]` | 查看或修改限额；`unlimited`/`null` 表示不限 |

退出码：

| 码 | 含义 |
| --- | --- |
| `0` | 成功 |
| `1` | 内部 I/O 或缓存错误 |
| `2` | 参数、清单、目标目录已存在等使用错误 |
| `3` | miss：键缺失、载荷文件缺失或完整性校验失败 |
| `4` | 容量不足，整批被拒绝 |

所有正常结果和 miss/容量拒绝都输出结构化 JSON 到 stdout；未预期错误输出 JSON 到 stderr。

Python API 也可直接使用：

```python
from artifact_cache import CacheStore
from artifact_cache.manifest import load_manifest

store = CacheStore("/path/to/cache")
batch = load_manifest("manifest.json")
committed = store.commit_manifest(batch)

result = store.get_many(
    ["codegen/round-42/header", "codegen/round-42/build-description"],
    "/path/to/new-output-dir",
)
print(result["dest"], result["files"])
```

## 4. 查询、一致性与交付

一次 `get` 的执行顺序：

1. 获取缓存全局锁，执行恢复/WAL 回放。
2. 从同一份 `index.json` 内存状态中解析全部请求键。
3. 对每个载荷按记录的 `size` 和 `sha256` 流式校验；任何键缺失或任何文件损坏都立即返回 miss。
4. 全部通过后才 `mkdir` 调用方指定的新目录（目录必须不存在）。
5. 以固定大小块复制并再次校验目标流，逐文件 fsync，最后 fsync 目录。
6. 复制/校验任一失败会删除整个目标目录，因此不会留下半套结果。
7. 整组交付成功后，才为本次请求的所有键递增命中次数并写入成功命中序号/时间。

`--layout keyed`（默认）把文件放到 `<dest>/<key>/<file.path>`，适合多个键或多轮版本并存。`--layout flat` 直接使用 `file.path`；若所选键的输出路径冲突，会在创建目录前报使用错误。

查询期间持有全局互斥，因此一次多键查询看到的是同一个已提交索引状态；并发替换不会让头文件来自版本 A、编译描述来自版本 B。

## 5. 容量口径与回收策略

### 5.1 两个可配置上限

- `published_limit_bytes`：当前可见索引中所有键载荷的逻辑字节数，即各文件 `size` 之和。
- `total_limit_bytes`：缓存当前持有的全部产物内容，包括：
  - 已发布载荷 `published_bytes`；
  - 未完成提交的暂存内容 `staging_charge_bytes`；
  - 已从索引摘除但尚未物理删除的对象/`garbage` 待清理内容 `pending_cleanup_bytes`。

容量判定时，每个活动事务的暂存占用按 `max(已落盘字节, 提交前预留字节)` 计算；`stats` 同时报告真实 `staging_actual_bytes` 和 `reserved_bytes`。这样即使一个提交正在慢速写入，它声明的整批空间也会被其他进程看到。

以下开销**不计入**两个载荷上限，并在 `stats` 中单独报告：

- `index_bytes`：`meta/index.json` 及索引临时文件；
- `journal_bytes`：`meta/journal.log` WAL；
- `index_and_journal_bytes`：两者合计。

`config.json`、`cache.lock`、事务锁和目录元数据也不属于产物载荷。

限额可在 `init` 时设置，也可用 `config` 修改。若同时设置两个限额，要求 `published <= total`；省略或设为 `unlimited` 表示该维度不限制。

### 5.2 腾空间顺序

提交新批次时，若按提交后的可见状态超过 `published` 限额，或按替换完成后的持有量超过 `total` 限额，缓存会在**修改索引之前**选择可回收键：

1. 先回收所有从未成功交付命中的键（`hit_count == 0`），组内按提交代次/键名确定顺序；
2. 其余键按最近一次成功命中的单调序号 `hit_seq` 从旧到新回收（等价于最近成功命中时间从早到晚，且避免同时间戳歧义）。

回收以整个键包为单位。被当前批次替换的旧键属于本次原子替换，不计入 LRU 淘汰候选；批次中的新键也不会被当作淘汰对象。

如果即使回收所有非本批键仍不足以容纳整批，提交返回退出码 `4` 和详细明细；此时不修改索引、不删除旧条目，当前批次的私有暂存会被清理，原有键仍可正常查询。

## 6. 持久化、暂停输入与崩溃恢复

磁盘布局：

```text
<root>/
├── config.json
├── cache.lock                 # 全局元数据/提交互斥（flock）
├── meta/
│   ├── index.json             # 原子替换的可见索引快照
│   └── journal.log            # 追加式提交 WAL
├── txn/<txn-id>/
│   ├── txn.lock               # 事务级 flock
│   ├── active.json            # PID + /proc 启动时间标记
│   ├── request.json
│   ├── plan.json
│   ├── reservation.json
│   ├── uploaded.json
│   └── staging/<file-id>      # 暂停输入时数据停留在这里
└── objects/<txn-id>/<file-id> # 已发布/待回收载荷
```

提交流程：

1. `begin` 在全局锁内做恢复、容量预留检查，创建私有事务目录和事务锁，然后**释放全局锁**。
2. CLI 流式读取调用方提供的文件（包括 FIFO/慢速源），写入 `txn/<id>/staging` 并计算摘要。此阶段阻塞在输入上不会阻止其他进程查询或提交。
3. 最终提交重新获取全局锁，恢复其他崩溃事务、复核暂存摘要和当前容量、选择必要的 LRU 回收。
4. 将暂存文件 `rename` 到 `objects/<txn-id>/`（同文件系统，不复制载荷）。
5. 追加包含整批 upsert/evict 的 WAL 并 fsync，然后原子替换 `index.json` 并 fsync 目录。**索引替换是可见性切换点。**
6. 提交可见后删除被替换/淘汰的旧载荷并扫描孤儿对象；崩溃在这一步会在下次打开时回收。

恢复时：

- 回放 WAL 中代次高于快照的完整提交；
- 对 `txn/<id>` 尝试非阻塞事务锁；锁不可用说明提交进程仍存活，跳过；
- 若锁可获取，再检查 `active.json` 中的 PID 和进程启动时间，兼容某些网络文件系统上 `flock` 描述符语义差异；
- 进程已死亡的中断事务整体删除；
- 删除索引未引用的 `objects/` 文件和空目录；
- 恢复只读取元数据和目录项，**不会重新哈希或重读未受影响的产物内容**。

写进程被 `SIGKILL` 后，下一次任意缓存命令都会触发恢复；已经原子提交的发布继续可查询，中断批次不会出现部分键可见。

## 7. 一键验证并发与恢复

测试脚本 [`scripts/verify.py`](scripts/verify.py) 只使用 Python 标准库，自动生成确定性数据、清单和 FIFO，并启动真实的 `bin/artifact-cache` 独立进程。运行：

```bash
cd /workspace
python3 -I scripts/verify.py
```

它在临时目录中完成六组验证：

1. 基本原子批次、单/多键查询、SHA-256 损坏 miss、缺键无目录、同批替换和新增；
2. 8 个独立进程并发提交 24 个键，再并发取回并逐字节比对；
3. 一个写入线程连续替换共享的两个键，4 个读线程完成 72 次多键读取，确认头文件与编译描述版本始终成对一致；
4. 通过 FIFO 让一个提交只写入 64 KiB 后暂停 4 秒，期间执行查询和另一个额度内提交/取回；
5. 对写入 4 MiB 慢速载荷的提交发送 `SIGKILL`，验证恢复回收约 1 MiB 以上暂存、保留此前发布、中断键 miss 且无半套目录；
6. 用 300 KiB `published` 限额验证“从未命中优先 → 命中后 LRU”的淘汰顺序，以及无法腾够空间时整批拒绝、旧条目仍可用；另验证 `total` 限额的暂存预留拒绝。

当前环境的最终一次完整结果为 **79 项检查全部通过，约 9.2 秒**：

```text
Checks passed: 79
Elapsed: 9.2s (limit 80s)
ALL VERIFICATION CHECKS PASSED
```

默认成功后清理临时工作目录；需要保留现场时使用：

```bash
python3 -I scripts/verify.py --work-dir /workspace/.verify-work --keep
```

脚本退出码为 `0` 表示全部通过，非 `0` 表示有检查失败；失败时会打印具体断言和保留的工作目录。

## 8. 代码结构

```text
artifact_cache/
├── __init__.py        # 包入口
├── __main__.py        # python -m artifact_cache
├── cli.py             # argparse CLI、JSON 输出和退出码
├── manifest.py        # 清单解析与路径安全校验
├── store.py           # 锁、索引/WAL、事务、容量、淘汰、恢复、交付
└── util.py            # 分块哈希/复制、原子 JSON、尺寸解析、异常
bin/artifact-cache     # 可执行本地入口
scripts/verify.py      # 并发/恢复/容量端到端验证
examples/              # 示例清单、自带数据和 C++ 调用适配器
```

该缓存面向单机本地文件系统；不需要启动常驻服务，C++ 构建进程通过 CLI/Python API 即可共享。
