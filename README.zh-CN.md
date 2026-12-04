# durable-agent-checkpoint

在多步 Agent 崩溃后恢复执行，核对每一次工具调用，对历史日志做受租约与审批/子运行保护的冷前缀压缩，并检查重复副作用。v1.4.0 需要 Python 3.11 或更高版本、Pydantic v2 和标准库 SQLite。安装与工作流示例、分支补偿、归档和链验证见[中文基础指南](README_zh.md)。

## 分布式 Saga（v1.4.0）

通过 `DistributedSagaCoordinator.start_saga` 注册非空步骤列表。调用 `run_saga` 时传入各服务的执行与补偿函数，服务端按操作和幂等键去重。某一步失败后，协调器按提交的逆序补偿。即使某项补偿耗尽重试次数，也会继续处理更早的步骤。终态回执可在重启后按原字节读取。

```sh
dac saga-inspect --store orders.sqlite --saga-id order-42 > receipt.json
dac saga-verify --receipt receipt.json
dac export-schemas --version 1.4.0 --out-dir contracts
dac benchmark --check
```

检查命令以只读方式打开数据库。离线验证会核对哈希链，并按事件重建回执摘要。本版提供 17 份 Schema 和 18 个基准场景。

## 受租约与治理事件保护的多运行压缩 GC（v1.3.0）

`compaction_gc.py` 经 Best-of-2 + TEX 2×2 交叉互杀优选（`293/293` 联合对抗用例全绿），在不干扰活跃 Worker 租约、待决 HITL 审批与未完成子运行的前提下执行原子多运行压缩，并生成可离线验真的 `MerkleEpochReceipt`：

```sh
dac plan-gc --store orders.sqlite --run-id order-42 --keep-last-events 4 --min-events 8 --now 20.0
dac run-gc --store orders.sqlite --run-id order-42 --now 20.0 --leases leases.json --out gc-report.json
dac verify-gc-receipt --receipt receipt.json --pre-events pre-events.json --expected-pre-root <sha256>
dac export-schemas --version 1.3.0 --out-dir contracts
dac benchmark --version 1.3.0 --check
```

v1.3.0 共导出 14 份 Draft 2020-12 Schema（原 12 份契约逐字节不变），16 场景确定性基准摘要为 `f0bd4028531a232eb26e6a8989d0d60a2fe8d5b97c64b87b14b89ebab4d17850`。

## 在执行写操作前等待人工审批

在首次执行主分支步骤前，用 `ApprovalGate.request_approval` 保存请求。传入运行标识、步骤、操作说明，以及对 `{"tool": 工具名, "args": 参数}` 计算的规范 JSON 摘要。进程重启后，用同一运行标识重新打开日志。重复提交相同请求会取得原记录和原到期时间。

每位审批人用独立密钥调用 `ApprovalDecision.sign`。运行方用 `record_decision` 核验签名、身份、角色和时间。默认每人一票，拒绝票必须填写原因。达到人数要求后，用 `resume_step` 执行已审批的 `KeyedTool`。接收方须在同一事务保存业务结果和幂等键，以便崩溃恢复时复用回执。

```sh
dac verify-approval --store orders.sqlite --run-id order-42 --request-id seat-review --now-ms 1030 --keys reviewers.json
dac prove-checkpoint --store orders.sqlite --run-id order-42 --seq 1 --verify --out proof.json
dac export-schemas --version 1.2.0 --out-dir contracts
```

凭据文件按审批人标识保存 `role` 和 `key_hex`，每个密钥至少 32 个随机字节。也可通过环境变量 `DAC_APPROVAL_KEYS` 指定该文件。指定 `--expected-payload-sha256` 可将审批记录与待执行参数独立比对。逻辑时钟工作流应传入 `--now-ms`，省略时 CLI 使用当前 Unix 毫秒时间。

Merkle 证明绑定完整日志条目。CLI 的序号从 1 开始，Python 叶索引从 0 开始。离线核验时向 `verify_inclusion_proof` 传入原条目以及独立留存的根哈希、树大小和叶索引。64 个条目的每条证明包含 6 个兄弟哈希。v1.2.0 共导出 12 个 schema，14 场景基准摘要为 `dd699a8694f80e448539b25d6dce718e1587dcbc05404058848338ce3755abdc`。

## 写入和检查 SQLite 日志

每个进程或线程独立打开连接。租约和日志使用同一个数据库文件。取得租约后，将它传给 `SqliteJournalStore` 或 `DurableAgentRunner`。同一 run 的新持有者会取得更大的 fencing token。过期的持有者再次写入时会收到 `StaleLeaseError`。

```python
from durable_agent_checkpoint import SqliteJournalStore, SqliteLeaseStore, ToolReceipt

with SqliteLeaseStore("orders.sqlite") as leases:
    lease = leases.acquire("order-42", "worker-a", 30)
    try:
        with SqliteJournalStore("orders.sqlite", lease=lease) as store:
            with store.transaction():
                store.append_entry("order-42", "main", "total", output_json="42")
                store.record_receipt("order-42", "order-42/total", ToolReceipt(42))
                store.save_snapshot("order-42")
    finally:
        leases.release(lease)
```

`store.export_to_file_journal("order-42", "transfer")` 返回导出的日志路径。`target.import_from_file_journal("transfer")` 在一个事务内导入。旧版 `ExecutionJournal` 可读取导出文件中的日志和快照。数据库中的租约期限使用原时钟域，接管者应使用相同的时钟。

## 复跑故障调度

```sh
dac sqlite-verify orders.sqlite --json
dac chaos-soak --seed 7 --trials 12 --workers 3 --backend both --json
python benchmarks/run_suite.py --check
dac report --from-benchmark --version 1.1.0 --out audit.html
dac export-schemas --version 1.1.0 --out-dir contracts
```

默认的 12 次试验让两个后端各覆盖六个崩溃阶段。相同种子和参数生成相同的规范 JSON。每次试验都记录接收端的重复执行数、过期写入的拒绝次数、哈希链验证结果，以及恢复状态与预期值的比对结果。离线 HTML 可逐行查看各次试验。

`--version 1.1.0` 导出十个模型的 schema。省略版本时，CLI 沿用 v1.0.0 的八模型导出。十二场景基准的 SHA-256 为 `a39836960a9292c1b683a6fcf991e6d13abc3e81e8dc62066fc826d7c829c2ab`。
