# 设计说明：replace / balance 安全编排器

## 1. 问题与硬约束

在多设备文件系统上，设备替换（replace）与均衡（balance）可能被反复中断、
跨进程重启，甚至并发登记。系统必须同时满足：

| 约束 | 设计保证 |
| --- | --- |
| 不得出现不可恢复数据块 | 任何时刻每个 chunk 在不同故障域的 live 副本数不低于策略下限（默认 2）；源副本只在目标副本变 live 后才允许删除 |
| 同一 chunk 不能被两个操作并发迁移 | 每 chunk 一把带 TTL 的租约；队列按 chunk 去重，replace 优先 |
| 故障域冗余始终达标 | 后端 `drop_source` 是硬关卡，违反下限直接抛 `DurabilityError`；目标设备必须位于未占用的故障域 |
| 不超出维护窗口 | 新步骤启动前校验 `now + max_step_seconds <= deadline`；窗口关闭时操作安全 PAUSED，不留下半成品 |
| 业务写吞吐下降 ≤ 20% | 迁移流量受 `IoBudget` 令牌桶约束，始终为业务保留 ≥ 80% 基线带宽，业务写永不被阻塞 |
| 中断后可恢复且旧 replace 记录不丢 | append-only journal + append-only replace 注册表；状态机按事件重放并与后端实际布局对账 |

## 2. 模块结构

```
src/orchestrator/
  models.py       设备 / chunk / 副本 / 操作 / 策略等领域模型
  errors.py       类型化错误（冗余、租约、窗口、预算、锁）
  iobudget.py     虚拟时钟、共享链路计量、迁移 I/O 令牌桶
  journal.py      append-only 事件日志、replace 注册表、进程 flock
  backend.py      存储后端协议 + btrfs 语义模拟器（持久化、原子写、崩溃注入）
  planner.py      replace/balance 规划、故障域与容量感知选目标、合并去重
  coordinator.py  租约、迁移状态机、journal 重放、崩溃对账、窗口调度
  cli.py          命令行入口
tests/            30 个 unittest 用例，零第三方依赖
```

真实部署时只需实现 `StorageBackend` 协议（`allocate_target` /
`sync_replica` / `drop_source` / `mark_device`），把调用翻译成
`btrfs replace`、`btrfs balance` 子进程命令；协调器、journal、预算与状态机
完全复用。

## 3. 单 chunk 迁移状态机

```
PLANNED -> LEASED -> TARGET_ALLOCATED -> SYNCING -> SYNCED
         -> PROMOTED -> SOURCE_DROPPED -> DONE
```

每个状态转换都先写 journal 并 `fsync`，再执行或在后端动作完成后补记：

1. `LEASED`：获取该 chunk 的独占租约，写 `chunk_plan`（持久化源/目标意图）。
2. `TARGET_ALLOCATED`：后端在目标设备新增 **stale** 副本（只占空间，无数据），
   冗余不发生变化。
3. `SYNCING -> SYNCED`：经 `IoBudget` 限速拷贝数据，完成后目标副本翻 live，
   此时 live 故障域数只增不减。
4. `PROMOTED -> SOURCE_DROPPED`：后端在确认删除后仍满足
   `min_domain_copies` 时才删除源副本，否则拒绝并抛 `DurabilityError`。
5. `DONE`：释放租约并写 `lease_released`。

关键顺序是“先增后删”：冗余曲线永远不会向下穿越策略下限，因此不会出现
单副本故障域，更不会出现不可恢复块。

## 4. 并发互斥与去重

* **进程级**：`CoordinatorLock` 对状态目录加 `flock(LOCK_EX | LOCK_NB)`，
  两个协调器进程不可能同时运行。
* **chunk 级**：`Lease(op_id, chunk_id, ttl)`。其他操作对同一 chunk 获取租约
  立即抛 `LeaseStaleError`。
* **队列级**：`Planner.merge` 以 `chunk_id` 去重，replace 计划排在 balance
  之前；已 DONE（含历史 journal 中的 DONE 事件）和持有效租约的 chunk 不再
  作为新计划入队。
* **replace 设备级**：同一源设备存在未完成 replace 时，新 replace 被
  `ReplaceConflictError` 拒绝；源/目标处于同一故障域也直接拒绝。

崩溃恢复后，旧租约不会被盲目信任：协调器清空内存租约、依据 journal 与后端
实际布局对账，仅对仍在进行中的 chunk 重建租约，并为其生成“续跑计划”
（复用持久化的源/目标意图），因此一个 chunk 永远不会被第二次重新迁移，
也不会卡在中间状态。

## 5. 崩溃恢复与 replace 历史

journal 是 JSON-lines 追加日志，每行一次 `fsync`。重启时：

1. 顺序重放 `operation_registered` / `chunk_plan` / `chunk_step` /
   `operation_state` / `window_extended` / `lease_released`。
2. 清空租约，把 RUNNING 操作置为 PAUSED。
3. 对每个 chunk 用后端真实副本位置对账：
   - 目标存在且 live、源已删除 → DONE；
   - 目标 live、源还在 → PROMOTED（只补删源）；
   - 目标存在但 stale → TARGET_ALLOCATED（重发 sync）；
   - 无后端痕迹 → PLANNED（从头开始，幂等）。
4. 为仍在进行的 chunk 重建租约与续跑计划。

replace 注册表 `replaces.json` 采用原子写、版本号递增，且**只追加不覆盖**：
重复 op_id 注册会报错；同一物理槽位多次替换的完整链条在任意次重启后仍可
追溯。

## 6. 维护窗口

* `Policy.max_step_seconds` 是单步最坏耗时。窗口校验只在**启动新步骤前**
  进行；一旦步骤开始，必定走到 DONE，不会在窗口边界把 chunk 留在半路。
* 窗口不足时操作转 PAUSED，驱动记录阻塞 op 集合并尝试其他仍有窗口的操作，
  全部阻塞即退出，保证调度循环必然收敛（无忙等死循环）。
* `extend_window` 通过 journal 事件延期，后续维护窗口可无损续跑。

## 7. 业务 I/O 预算

`SimLink` 按 1 秒桶统计共享链路上的业务与迁移字节。`IoBudget` 的迁移上限：

```
migration_cap = link_capacity - headroom * business_baseline   (headroom=0.8)
```

业务写永远不被阻塞；迁移在预算不足时按桶等待（虚拟时钟下确定性推进），
因此业务写吞吐始终保留至少 80% 基线，即下降不超过 20%。业务瞬时超过基线
的尖峰由链路计量独立观测并作为业务侧背压处理，避免迁移预算被动态挤到零
而永久停摆。

## 8. 验收映射

| 验收场景 | 对应用例 |
| --- | --- |
| 多设备压力下反复中断 replace | `test_crash_after_every_phase_resumes_safely`（allocate/sync/drop 三阶段注入硬崩溃） |
| replace 与 balance 交替中断 | `test_repeated_interruptions_under_concurrent_operations`（25 次随机阶段崩溃 + 最终干净重启） |
| 无不可恢复块 / 冗余始终达标 | `test_redundancy.py`、`test_no_step_ever_reduces_live_domain_count`、后端 drop 硬关卡 |
| 同 chunk 不并发迁移 / 不重复搬迁 | `test_concurrency.py`、`_assert_no_chunk_migrated_twice` |
| 旧 replace 记录不被覆盖 | `test_replace_registry_keeps_history_across_restarts`、`test_registry_is_append_only` |
| 维护窗口不超标 | `test_window.py` |
| 业务写下降 ≤ 20% | `test_io_budget.py`（预算数学 + 端到端业务保护） |

运行：

```bash
./run_tests.sh
```
