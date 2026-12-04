# durable-agent-checkpoint

[English documentation](README.md)

v1.4.0 新增分布式 Saga 协调器，可从 SQLite 日志恢复跨服务调用，并按提交的逆序执行补偿。用 `dac saga-inspect --store orders.sqlite --saga-id order-42` 只读导出回执，再用 `dac saga-verify --receipt receipt.json` 离线验证。服务注册和幂等键约定见[中文使用说明](README.zh-CN.md)。

v1.2.0 的持久审批、Merkle 证明，以及存储、迁移、租约和混沌试验命令见[中文使用说明](README.zh-CN.md)。

这个库让多步 Agent 在进程崩溃后继续执行，保留每一步的工具回执，并支持撤销推测分支。v1.0.0 使用 Python 3.11+、Pydantic v2 和标准库 SQLite，可离线运行。它与负责评测的 `agent-eval-harness`、负责运行时隔离的 `mcp-sandbox-guard` 配套。

## 运行示例

```sh
python -m pip install .
python examples/durable_workflow.py --directory demo
python examples/durable_workflow.py --directory demo
dac inspect --db demo/workflow.sqlite --run-id booking --json
dac verify-chain --db demo/workflow.sqlite --run-id booking
```

示例先预订两个座位，再在分支上试订一个座位，随后撤销试订。执行器和订座服务各用一个数据库。第二次运行从日志读取已提交结果，可以在输出中看到回放命中数。接收端把每次订座或释放座位的操作与回执放在同一事务里。

## 工具调用与恢复保证

通过 `runner.run_step(step_key, fn, args, kind=..., compensate=...)` 执行一步。`args` 是关键字参数字典。输入输出须为 JSON 值，对象键须为字符串，数值须有限。规范序列化会排序对象键、转义 Unicode 并保留整数和浮点数的表示差异。相同分支内复用步骤键时，工具名称、参数或副作用类别发生变化会触发 `ReplayDivergenceError`。实现语义改变时应使用新的工具版本名。

| 重启时的持久状态 | 执行器行为 |
| --- | --- |
| 已登记，尚未领取 | 领取并调用工具 |
| 已发送，只读操作结果未知 | 重新读取 |
| 已发送，带幂等键的写入结果未知 | 查询可选回执，必要时使用原键重新请求 |
| 已发送，普通写回调结果未知 | 抛出 `IndeterminateEffect`，保留意图供核对 |
| 已保存结果，尚未提交 | 使用已保存的结果完成提交 |
| 已提交 | 直接返回解码后的结果副本 |

日志同时绑定派发协议。把结果未知的普通写回调改为带键调用会触发回放冲突。如果接收端已独立确认普通写入成功，可用 `runner.ledger.confirm_result(branch, step, idempotency_key=key, output=result)` 登记权威回执，再从原工作流入口恢复。派发键可从日志条目或结果未知异常中取得。

使用 `KeyedTool(name, apply, lookup)` 时，接收端需要在一个事务内完成业务写入、保存幂等键并保存结果。可选的 `lookup` 返回 `ToolReceipt(output)` 或 `None`。回执须保留至回放期限结束。仅靠执行器的 SQLite 无法判断崩溃前另一个系统是否已经完成写入。普通写回调享有最多派发一次的保证，结果未知时需从接收端取得证据。补偿调用遵循同一契约。工具可通过 `ToolRejected` 明确表示失败且没有产生副作用。

`runner.ledger.counts.replay_hits` 统计本次会话的缓存和接收端回执命中，`fresh_executions` 统计实际派发。验证器另外读取接收端的物理写入次数。每个工作线程使用独立日志连接。数据库应位于支持 SQLite 锁的本地文件系统上，由执行器控制事务边界。

## 分支、回滚与历史状态

使用 `child = runner.fork_branch("candidate", at_seq=seq)` 从已提交检查点分叉。子分支继承该时刻的状态，分支内的新步骤不会出现在父分支视图中。分支上的写操作需要提供补偿器。外部系统能在补偿完成前看到试探性写入。`child.commit_branch()` 原子晋升分支，父状态已推进时抛出 `BranchConflict`。`child.abandon_branch()` 按提交顺序逆序撤销分支内的操作。晋升后，补偿责任转移给父分支。

重启时从同一工作流入口运行，沿用运行 ID、步骤键及确定性控制流。再次传入补偿器，或在原分支调用 `register_compensation`。补偿器通过 `output` 关键字参数取得已提交结果。明确失败的步骤会自动触发回滚，结果未知的写入需要先核对。每个补偿操作有独立的持久幂等键和回执。

`journal.snapshot(run_id)` 保存序列化状态、状态摘要和提交引用。`journal.reconstruct_state(run_id, at_seq, branch_id)` 从最近检查点还原指定序号时的分支状态。日志按运行编号建立哈希链，另存链头供核对尾部截断。`verify_chain` 核对序号、前项摘要、条目摘要和输出摘要。检测整库被替换成合法旧副本，需要在库外另存可信链头。

## 崩溃验证与基准

`RecoveryVerifier().verify(factory)` 先运行基线，再遍历已观察到的前向和补偿调用边界，每次注入一次崩溃。工厂为每种情形接收独立目录，恢复时重新打开同一目录。它返回 `VerificationCase(workflow, observe)`。观察器从接收端提供每个键的实际写入次数和仍然生效的键。验证器核对工作流输出、最终状态、哈希链、副作用身份和分支清理结果。验证范围取决于给定工作流及实际覆盖的路径。

| 场景 | 崩溃位置数 | 单次完成后的接收端写入次数 |
| --- | ---: | ---: |
| single-crash-recovery | 18 | 2 |
| saga-rollback | 24 | 4 |
| branch-isolation | 24 | 4 |

另外三个场景覆盖日志篡改、回放漂移和离线报告与 CLI 往返。六个场景的摘要仅使用确定性结果。

v0.1.0 Benchmark SHA-256 `07bb8317c86a919c850a35717824b60d241a53327cf954269ac6618ccbff88e9`

v0.2.0 发布基准共有八个场景。新增场景一在接收端完成写入后取消异步任务，重新打开数据库后核对回执，并验证父步骤重放时只使用同一个子运行。新增场景二压缩父运行、导出并导入整棵运行树，再核对状态、OTLP 跨度和六份 JSON Schema。

v0.2.0 Benchmark SHA-256 `3e2578dc71aed111616fda38bd80b40e741ef0e0fa59a64d1798e217e4c9f0ed`

v1.0.0 基准包含十个场景。场景 9 在租约到期时切换工作进程，验证旧进程无法再次派发或提交。场景 10 在虚拟时间第 0、2、5 秒执行三次读取，并验证普通写操作遇到明确拒绝或结果未知时只调用一次。

v1.0.0 Benchmark SHA-256 `349d08d173dda0ce23338d36864fece9209531fc973274bfa254ba43a299a09b`

## 工作进程租约与重试

多个工作进程恢复同一运行时，应使用同一 SQLite 文件和同一时钟基准。首次取得租约后，该运行的后续写入均需有效凭证。每次重新取得租约都会获得更大的令牌。续租保留原令牌，释放后仍保留令牌计数。

```python
from durable_agent_checkpoint import DurableAgentRunner, ExecutionJournal, LeaseManager, RetryPolicy

with ExecutionJournal("agent.sqlite") as journal:
    manager = LeaseManager(journal)
    lease = manager.acquire("order-42", "worker-a", ttl_seconds=30)
    runner = DurableAgentRunner(journal, "order-42", lease=lease)
    runner.run_step("quote", int, {}, retry_policy=RetryPolicy(max_attempts=3))
    manager.release(lease)
```

可以为执行器或单步配置 `retry_policy`。默认策略只为读取和接收端按键去重的写入重试 `TransientStepError`。每次派发前先持久化尝试次数，重启时传入相同策略即可沿用剩余预算。测试时将同一个 `FakeClock()` 传给 `ExecutionJournal(clock=clock)`，并将 `sleep=clock.advance` 传给执行器。异步执行器也接受可等待的休眠钩子。

```sh
dac leases --db agent.sqlite --run-id order-42 --json
dac release-lease --db agent.sqlite --run-id order-42 --worker-id worker-a --token 1
```

```sh
python benchmarks/run_bench.py --check
dac benchmark --check --json
dac report --from-benchmark --out audit.html
dac replay-diff --db agent.sqlite --run-a order-42 --run-b order-43 --json
```

报告内嵌 SVG 和样式。成功退出码为 0，链或基准摘要不匹配为 1，输入或存储错误为 2。安装 `.[dev]` 后运行 `python -m pytest -q`、`ruff check src tests benchmarks` 和 `mypy --strict src`。复合 GitHub Action 会安装本地版本并检查基准。CI 配置在 Linux 和 Windows 上覆盖 Python 3.11、3.12 和 3.13。

## 异步执行、子运行与归档

使用 `AsyncDurableAgentRunner` 和 `await runner.arun_step(...)` 运行同步或异步工具。写入接收端的 `apply`、`lookup` 以及补偿函数都可以使用协程。通过 `runner.fork_branch(...)` 创建分支，使用 `await child.acommit_branch()` 提交或 `await child.aabandon_branch()` 撤销。取消会保留最近一次已提交的执行状态，恢复时仍按工具契约核对外部结果。

`spawn_subrun(parent, step_key, workflow)` 将委派记录写入父日志，并创建具有独立序列号的子运行。子工作流收到一个执行器，其返回值和父回执在同一事务中持久化。再次执行父步骤时会核对子运行链和终态摘要。子工作流应将外部操作放入持久步骤内。

`compact_run(journal, run_id, retain_from_seq)` 保存指定序号处的分支快照，将更早的条目打包存入压缩前缀。历史查询和重放仍可解析原序号。归档包含所有后代及其链头。需要验证归档来源时，可在独立可信位置保留导出清单的 `manifest_sha256`，通过 Python 导入接口的 `expected_manifest_sha256` 参数核对。

```sh
dac export-archive --db agent.sqlite --run-id order-42 --out order.jsonl
dac import-archive --db restored.sqlite --input order.jsonl
dac verify-tree --db restored.sqlite --run-id order-42 --json
dac export-otlp --db restored.sqlite --run-id order-42 --out spans.json --base-time-ns 1000
dac export-schemas --out-dir schemas
```

OTLP 时间戳由给定起点和事件序号生成，每次导出都可复现。归档格式、恢复协议和压缩锚点证明见[架构说明](docs/ARCHITECTURE.md)。

采用 [Apache-2.0 许可证](LICENSE)。
