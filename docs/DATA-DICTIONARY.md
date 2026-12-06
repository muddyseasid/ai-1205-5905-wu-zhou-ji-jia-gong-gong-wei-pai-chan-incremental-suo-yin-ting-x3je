# 数据字典与核心表结构 (`DATA-DICTIONARY.md`)

## 1. 领域实体字段

### WorkcenterProfile（五轴机床静态档案）

| 字段 | 类型 | 约束/单位 | 说明 |
|---|---|---|---|
| `machine_id` | `str` | 非空主键 | 机床唯一编号（如 `WC-5X-DMU50-01`） |
| `x_travel_mm` / `y_travel_mm` / `z_travel_mm` | `float` | `> 0` (mm) | 三直线轴有效加工行程 |
| `a_tilt_deg` / `c_rotary_deg` | `float` | `> 0` (deg) | 摇篮/摆头旋转轴行程 |
| `max_rpm` | `int` | `> 0` (RPM) | 主轴最高额定转速 |
| `repeat_pos_um` | `float` | `> 0` (um) | 重复定位精度 |
| `tool_capacity` | `int` | `> 0` | 刀库总刀位数 |
| `fixtures` / `probes` | `tuple[str, ...]` | 规范化集合 | 零点快换夹具与测头配置 |

### SlotDeltaEvent（排产增量事件）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `event_id` | `str` | 非空去重键 | 增量事件流水号 |
| `op` | `DeltaOp` | `UPSERT_SLOT` / `CANCEL_SLOT` / `LOCK_SPINDLE` | 增量操作类型 |
| `slot_id` | `str` | 槽位唯一标识 | 排产工位槽 ID |
| `start_min` / `end_min` | `int` | `0 <= start_min < end_min` | 半开排班时间窗 `[start, end)`（分钟） |
| `available_tools` | `int` | `0 <= available_tools <= tool_capacity` | 当前可用刀具槽位数 |
| `spindle_load_pct` | `float` | `0.0 <= load <= 100.0` | 主轴负载百分比 |
| `thermal_offset_um` | `float` | `>= 0.0` (um) | 主轴热漂移补偿值 |
| `recorded_at` | `str` | UTC ISO-8601 | 采样时间 |

## 2. SQLite WAL 持久化表

- `cnc_epoch_meta`：单行活跃世代指针（`id=1`, `revision`, `active_epoch_id`, `active_config_hash`, `updated_at`）。
- `cnc_epoch_snapshots`：世代历史快照表（`epoch_id`, `revision`, `config_hash`, `parent_epoch_id`, `status`（`GENESIS/COMMITTED/ROLLED_BACK/MACHINE_LOCKED/RESUMED`）, `snapshot_json`, `created_at`）。
- `cnc_quarantined_spindles`：主轴停机隔离单表（`ticket_id`, `machine_id`, `fault_code`, `severity`, `target_epoch_id`, `quarantined_at`, `active`, `resumed_at`, `resume_acceptance_id`）；后两列由验收复机事务回写，旧库启动时幂等 `ALTER TABLE ADD COLUMN` 迁移。
- `cnc_machine_locks`：跨世代机台锁注册表（`lock_id`（`LCK-*`）, `machine_id`, `lock_kind`（`STREAM_LOCK/MANUAL_LOCK/QUARANTINE`）, `reason_code`, `source_ref`（流事件 ID 或 `QRT-*`）, `status`（`ACTIVE/RELEASED`）, `created_at`, `epoch_id`, `revision`, `released_at`, `release_acceptance_id`）。活跃锁与活跃隔离单取并集即为持久不可用机台集合。
- `cnc_machine_acceptances`：检修验收/复机记录（`acceptance_id`（`ACPT-*`）, `machine_id`, `ticket_id`（可空）, `result`（`PASS/FAIL`）, `inspector`, `checklist_json`, `note`, `accepted_at`, `epoch_id`, `revision`, `receipt_id`）。只有 `PASS` 会触发隔离单关闭与锁释放。
- `cnc_staged_schedules`：不可用机台新排班的暂存去向表（`staging_id`（`STG-*`）, `event_id`, `slot_id`, `machine_id`, `start_min`, `end_min`, `slot_json`（完整 `NormalizedSlotRecord` 快照）, `reason_code`, `active_holds_json`, `status`（`STAGED/PROMOTED/CONFLICT/CANCELLED`）, `destination`（`STAGING_QUEUE`）, `created_at`, `resolved_at`, `receipt_id`, `promoted_slot_id`, `conflict_with_slot_id`, `conflict_window_json`, `resolution_note`）。
- `cnc_receipts`：链式凭证表（`receipt_id`, `event_type`（`EPOCH_COMMIT/SPINDLE_ROLLBACK/TOMBSTONE_COMPACTION/MACHINE_LOCK/MACHINE_ACCEPTANCE/MACHINE_RESUMED`）, `epoch_id`, `revision`, `config_hash`, `prev_receipt_hash`, `receipt_hash`, `payload_json`, `created_at`）。暂存去向同时写入提交凭证 `payload.staged_schedules[]`，复机对账写入 `MACHINE_RESUMED` 凭证 `payload.reconciled_staged_schedules[]`。
