> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 五轴机加工工位排产增量索引与停机撤排回滚 (`cnc_spindle_index`)

面向精密机加车间的五轴加工工位排产增量索引与主轴停机撤排回滚系统。项目基于 Python 3.11 纯标准库构建，通过 SQLite WAL 事务日志与内存倒排/位图段协同维护可派单机台世代快照、主轴隔离单与可验证回滚凭证。

## 核心能力

- **增量排班流校验 (`mill_slot_stream`)**：解析五轴机床档案与排产增量事件（`UPSERT_SLOT` / `CANCEL_SLOT` / `LOCK_SPINDLE`），严格校验半开排班窗 `[start_min, end_min)`、刀库可用余量、主轴负载上限与 UTC ISO-8601 时间戳。
- **轴行程/转速倒排段 (`axis_spec_inverted`)**：按 X/Y/Z 行程、A 轴摆角、主轴最高转速、重复定位精度与时间窗建立倒排索引段，校验单机排班无重叠并绑定活跃 `config_hash`。
- **零点快换夹具位图段 (`fixture_bitmap_seg`)**：基于整型位图索引零点夹具（`ZERO_POINT_96`、`PALLET_EROWA_148`、`SCHUNK_VERO_S` 等）与测量探头（`PROBE_OMP60`、`LASER_TOOL_SETTER`），支持 Tombstone 删标记与阈值压缩。
- **WAL 乐观锁世代提交 (`shop_epoch_commit`)**：在 SQLite `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 写锁内验证 `expected_revision`，提交新世代快照并向 `axis_spec_inverted`、`machining_slot_query`、`shop_index_receipt` 广播刷新 `config_hash`。
- **主轴停机撤排回滚 (`spindle_fault_rollback`)**：响应主轴动平衡报警（`SPINDLE_VIBRATION_ISO10816`）或刀库卡刀（`TOOL_MAGAZINE_JAM`），签发主轴隔离单并原子回滚至指定健康世代。
- **跨世代持久可用状态与检修复机 (`machine_availability`)**：`LOCK_SPINDLE` 流式锁机与故障隔离单统一落盘到 `cnc_machine_locks` / `cnc_quarantined_spindles`，排产准入与检索共用同一持久可用集合，中断恢复或重启后已锁机台不会重回候选；检修验收（`PASS/FAIL`）写入 `cnc_machine_acceptances` 与 `MACHINE_ACCEPTANCE`/`MACHINE_RESUMED` 链式凭证，**只有对应机台验收 PASS** 才关闭隔离单、释放锁并推进 `RESUMED` 世代触发检索重算。
- **不可用机台新排班的暂存去向 (`cnc_staged_schedules`)**：目标机台处于锁定/隔离时，合法 `UPSERT_SLOT` 不再被静默丢弃或强拒，而是持久化为 `STAGING_QUEUE` 暂存单（`STG-*`），提交响应逐单返回 `staging_id`、`destination` 与 `receipt_id`，世代凭证 payload 同步留痕；复机时按到达顺序把暂存窗与已承诺档期做半开重叠对账，无冲突才晋升入新世代，撞档则置 `CONFLICT` 并记录 `conflict_with_slot_id` 交上游返工。`unavailable_policy="reject"` 可恢复强拒语义（`422 MACHINE_UNAVAILABLE`，带结构化明细且不推进版本）。
- **异构融合检索 (`machining_slot_query`)**：采用 Welford 单趟在线方差归约与零方差保护进行 Z-Score 归一化，结合 RRF（Reciprocal Rank Fusion）融合轴余量、主轴适应度与窗口紧迫度，保证空命中保护与单条/批推理一致性；检索路径注入持久可用状态门控，可用集合指纹进入缓存键。
- **防篡改凭证与原子导出 (`shop_index_receipt`)**：以 SHA-256 链式记录每次世代提交与停机撤排凭证，支持 `tempfile + fsync + os.replace` 原子 JSON 快照导出。

## 目录结构

- `configs/`：`cnc_defaults.json`、`cnc_policies.json`
- `sample_data/`：`cnc_workcenters.json`、`spindle_schedule_deltas.json`、`dirty_cnc_events.json`
- `src/cnc_spindle_index/`：`core/cnc_sqlite_wal.py`、8 个独立子包（含 `machine_availability`）、`cli.py`、`server.py`
- `tests/`：8 个子包独立单元测试与 `test_end_to_end.py`（共 62 项）

## 快速运行

```bash
# 运行完整单元测试（62 项）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行端到端演示与降级边界验证
PYTHONPATH=src python3 -m cnc_spindle_index.cli demo
PYTHONPATH=src python3 -m cnc_spindle_index.cli degraded

# 启动 HTTP 服务（默认端口 8000）
PYTHONPATH=src python3 -m cnc_spindle_index.server --host 0.0.0.0 --port 8000 --db ./var/cnc_spindle.db

# 容器构建与启动（宿主机端口 18705 -> 容器 8000）
docker compose up --build -d
```

## HTTP API 路由

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/healthz` | 服务健康状态、WAL 模式、当前世代哈希与持久可用/暂存计数 |
| `GET` | `/routes` | 路由清单与子系统绑定（`routes` 为原始 6 条契约，`extended_routes` 为 M8 扩展路由） |
| `POST` | `/api/v1/cnc/slots/commit` | 增量排班提交与乐观锁世代推进；不可用机台的合法排班默认暂存并在响应/凭证留去向（`unavailable_policy=stage\|reject`） |
| `POST` | `/api/v1/cnc/spindle/rollback` | 主轴故障隔离与指定健康世代回滚 |
| `POST` | `/api/v1/cnc/spindle/acceptance` | 检修验收：`result=PASS/FAIL`，PASS 关闭对应隔离单/锁、复机并对账暂存档期（别名 `/api/v1/cnc/machines/acceptance`） |
| `POST` | `/api/v1/cnc/machines/lock` | 显式持久化跨世代机台锁并触发检索重算 |
| `GET` | `/api/v1/cnc/machines/availability` | 持久锁、隔离单、验收记录与暂存队列的统一可用状态视图（可选 `machine_id`） |
| `GET` | `/api/v1/cnc/spindle/quarantine` | 隔离单清单（可选 `active_only`） |
| `GET` | `/api/v1/cnc/slots/staging` | 暂存排班清单（可选 `machine_id`、`status`） |
| `POST` | `/api/v1/cnc/slots/search` | 单条或批量工位检索（RRF / Z-Score，内置持久可用门控） |
| `GET` | `/api/v1/cnc/receipts` | 凭证链查询、完整性校验与原子快照导出（支持 `event_type=MACHINE_RESUMED/MACHINE_ACCEPTANCE/MACHINE_LOCK`） |

CLI 另提供 `accept-machine`、`availability`、`list-staging` 子命令。
