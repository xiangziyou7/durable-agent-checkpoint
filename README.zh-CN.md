# durable-agent-checkpoint

在多步 Agent 崩溃后恢复执行，核对每一次工具调用，并检查重复副作用。v1.1.0 需要 Python 3.11 或更高版本、Pydantic v2 和标准库 SQLite。安装与工作流示例、分支补偿、归档和链验证见[中文基础指南](README_zh.md)。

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
