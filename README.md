# btrfs-balance-device-replace-orchestrator
编排 Btrfs balance、设备替换和恢复

## 目标

在设备替换（replace）尚未完成时启动 balance 的场景下，同时守住四条红线：

- 任何时刻不出现不可恢复数据块，故障域冗余不低于策略下限；
- 同一 chunk 不会被两个操作并发迁移，也不会被重复搬迁；
- 迁移不超出维护窗口，窗口不足时安全暂停、后续无损续跑；
- 业务写吞吐下降不超过 20%，迁移流量受 I/O 预算约束。

## 实现

核心代码位于 `src/orchestrator/`，通过 `StorageBackend` 协议与存储交互，
内置持久化的 btrfs 语义模拟器（无需 root / 真实 btrfs）。设计细节见
[DESIGN.md](DESIGN.md)。

## 运行测试

```bash
./run_tests.sh
```

零第三方依赖，仅使用 Python 标准库 `unittest`。

## CLI 演示

```bash
PYTHONPATH=src python3 -m orchestrator.cli --state-dir <dir> replace \
    --source d00 --target d31 --deadline 2000000
PYTHONPATH=src python3 -m orchestrator.cli --state-dir <dir> balance \
    --deadline 2000000
PYTHONPATH=src python3 -m orchestrator.cli --state-dir <dir> run
PYTHONPATH=src python3 -m orchestrator.cli --state-dir <dir> status
```
