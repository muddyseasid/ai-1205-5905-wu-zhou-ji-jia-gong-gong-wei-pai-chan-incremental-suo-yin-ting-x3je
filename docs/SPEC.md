# 系统架构与接口契约规范 (`SPEC.md`)

## 1. 模块边界与依赖 DAG

所有业务子包位于 `src/cnc_spindle_index/` 下，仅允许通过目标模块的 `__init__.py`、`contracts.py` 或 `service.py` 衔接，禁止跨子包穿透导入内部算法文件。依赖拓扑严格无环（DAG）：

1. `mill_slot_stream`：独立底层流解析与半开时间窗校验。
2. `fixture_bitmap_seg` -> `mill_slot_stream`：零点快换夹具与探头位图段及 Tombstone 压缩。
3. `axis_spec_inverted` -> `mill_slot_stream`：5 轴倒排索引段与单机档期排重。
4. `machining_slot_query` -> `mill_slot_stream`, `axis_spec_inverted`, `fixture_bitmap_seg`：多通道检索、Welford 标准化与 RRF 融合；另注入 `machine_availability` 的可用集合提供器作为共享准入门控。
5. `shop_index_receipt` -> `core.cnc_sqlite_wal`：SHA-256 链式凭证落账与原子 JSON 快照。
6. `machine_availability` -> `core.cnc_sqlite_wal`：跨世代机台锁（`cnc_machine_locks`）、检修验收复机记录（`cnc_machine_acceptances`）与不可用机台暂存排班（`cnc_staged_schedules`）的持久化与对账。
7. `shop_epoch_commit` -> `core.cnc_sqlite_wal`, `mill_slot_stream`, `axis_spec_inverted`, `fixture_bitmap_seg`, `machining_slot_query`, `shop_index_receipt`, `machine_availability`：WAL 乐观锁世代推进、可用状态准入分类、锁/暂存同事务落账与全链路 `config_hash` 广播；`accept_machine_resume` 编排验收复机与暂存对账。
8. `spindle_fault_rollback` -> `core.cnc_sqlite_wal`, `mill_slot_stream`, `fixture_bitmap_seg`, `shop_epoch_commit`：主轴停机隔离与回滚编排，并把隔离单镜像为 `QUARANTINE` 锁；验收复机委托 `shop_epoch_commit`。
9. `server` / `cli`（组合根）-> 全部子包：装配共享的 `MachineAvailabilityService`，把同一持久可用集合同时交给提交准入与检索门控，并暴露 HTTP/CLI。

## 2. 世代状态机与事务协议

- **SQLite WAL 模式**：连接开启 `PRAGMA journal_mode=WAL;`、`PRAGMA synchronous=NORMAL;`、`PRAGMA busy_timeout=5000;`。
- **乐观锁提交**：写事务使用 `BEGIN IMMEDIATE` 读取 `cnc_epoch_meta` 当前 `revision`。若调用方 `expected_revision != actual_revision`，立即回滚并返回 HTTP `409 Conflict`（`RevisionConflictError`）。
- **主轴停机撤排**：收到有效报警码后生成 `QRT-*` 隔离单，写入 `cnc_quarantined_spindles`，加载健康世代快照并剔除被隔离机台工位，推进新世代并追加 `SPINDLE_ROLLBACK` 凭证，同时刷新三个下游模块的活跃 `config_hash`；隔离单在同一事务内镜像一条 `lock_kind='QUARANTINE'` 的 `cnc_machine_locks` 记录。
- **持久可用状态（跨世代）**：机台不可用集合 = `cnc_quarantined_spindles.active=1` ∪ `cnc_machine_locks.status='ACTIVE'`，由 `CncWalStore.list_quarantined_machines()` 统一读取，提交准入与检索门控共用。流内 `LOCK_SPINDLE` 不再只过滤当前批次：它在提交事务内写入 `STREAM_LOCK` 锁行（携带 `event_id` 来源与新世代号），后续批次与重启后的新引擎都必须继续拦截。
- **检修验收与复机**：`POST /api/v1/cnc/spindle/acceptance` 携带 `machine_id`、可选 `ticket_id`、`result=PASS|FAIL`、`inspector`、`checklist`。`FAIL` 仅落 `cnc_machine_acceptances` 与 `MACHINE_ACCEPTANCE` 凭证，机台保持不可用；`PASS` 在单个 `BEGIN IMMEDIATE` 事务内校验隔离单归属/活跃状态，关闭对应隔离单（写 `resumed_at`/`resume_acceptance_id`）、释放该机台全部 ACTIVE 锁、写入验收记录、对账暂存队列、推进 `status='RESUMED'` 新世代并追加 `MACHINE_RESUMED` 链式凭证，随后广播重建轴/位图段并清空检索缓存。**没有 PASS 验收，任何路径都不得把机台放回候选。**
- **暂存与对账去向**：提交批次中结构合法但目标机台不可用的 `UPSERT_SLOT` 默认（`unavailable_policy='stage'`）写入 `cnc_staged_schedules`（`STG-*`，含完整槽位快照与当时持有态），同一提交的 `EPOCH_COMMIT` 凭证 payload 记录 `staged_schedules` 去向清单并回写 `receipt_id`；提交响应的 `staged_schedules[]` 逐单给出 `staging_id/deferral_id`、`destination='STAGING_QUEUE'`、`destination_ref.endpoint` 与 `receipt_id`。复机对账按入队顺序把暂存窗与该机台当前已承诺档期（活跃快照 + 本轮已晋升项）做半开 `[start,end)` 重叠检测：无冲突晋升进 RESUMED 世代（`PROMOTED`），撞档保留为 `CONFLICT` 并记录 `conflict_with_slot_id/conflict_window`，绝不双重排程。`unavailable_policy='reject'` 时整批在写入前抛 `AvailabilityError('MACHINE_UNAVAILABLE')`，HTTP `422` 且 `details.deferred_schedules` 给出去向明细，版本不推进。

## 3. HTTP 接口契约

- `GET /healthz`：返回 `{status, service, journal_mode, active_epoch_id, revision, config_hash, axis_slot_count, bitmap_live_slots, receipt_chain_valid, unavailable_machines, unavailable_machine_count, active_quarantine_count, active_lock_count, staged_schedule_count}`。
- `GET /routes`：返回 `{routes: [原始 6 条契约], extended_routes: [M8 扩展路由]}`。
- `POST /api/v1/cnc/slots/commit`：请求体 `{workcenters, deltas, expected_revision?, strict_stream?, unavailable_policy?}`（`unavailable_policy` 默认 `stage`，可取 `reject`）；成功返回 `200`，版本冲突返回 `409`，非法窗口或档期重叠返回 `422`；响应在既有世代字段外新增 `staged_schedules[]`（每项含 `staging_id`、`deferral_id`、`slot_id`、`machine_id`、窗口、`reason_code`、`destination`、`destination_ref`、`receipt_id`）、`staged_count`、`locked_machines`、`unavailable_machines`、`availability_disposition`。`unavailable_policy=reject` 遇到不可用机台排班返回 `422`，错误码 `MACHINE_UNAVAILABLE`，`details` 内含明细。
- `POST /api/v1/cnc/spindle/rollback`：请求体 `{machine_id, fault_code, vibration_mm_s?, target_epoch_id?, expected_revision?}`；成功返回 `200`，未知报警码返回 `422`，目标世代不存在返回 `404`。
- `POST /api/v1/cnc/spindle/acceptance`（别名 `POST /api/v1/cnc/machines/acceptance`）：请求体 `{machine_id, ticket_id?, result: PASS|FAIL, inspector?, checklist?, note?, expected_revision?}`；PASS 成功 `200` 返回 `MachineResumeResult`（`resumed=true`、新 `epoch_id/revision/config_hash`、`receipt_id`、`released_ticket_ids`、`released_lock_ids`、`reconciled_staged_schedules[]`、`remaining_unavailable_machines`）；FAIL 返回 `200` 且 `resumed=false`；未知/不活跃/机台不匹配的 `ticket_id` 分别返回 `404 ACCEPTANCE_TICKET_NOT_FOUND` 或 `422 ACCEPTANCE_MACHINE_MISMATCH/ACCEPTANCE_TICKET_INACTIVE/INVALID_ACCEPTANCE_RESULT`；版本冲突 `409`。
- `POST /api/v1/cnc/machines/lock`：请求体 `{machine_id, reason_code?, source_ref?, expected_revision?}`，持久化显式锁、剔除该机台当前工位并推进 `MACHINE_LOCKED` 世代，返回锁记录与 `evicted_slot_ids`。
- `GET /api/v1/cnc/machines/availability?machine_id=`：返回统一可用状态（不可用机台、活跃隔离单、活跃锁、验收记录、暂存计数与逐机视图）。
- `GET /api/v1/cnc/spindle/quarantine?active_only=true`：返回隔离单清单。
- `GET /api/v1/cnc/slots/staging?machine_id=&status=`：返回暂存排班完整记录（含 `PROMOTED/CONFLICT` 对账结果）。
- `POST /api/v1/cnc/slots/search`：支持单条工单检索或 `{"queries": [...]}` 批量检索；检索在轴/位图过滤后再套用持久可用集合门控；若携带过期 `expected_config_hash` 返回 `409`，无匹配工位返回 `200` 且 `degraded_reason="NO_MATCHING_SLOTS"`。
- `GET /api/v1/cnc/receipts`：支持可选查询参数 `event_type`（含 `EPOCH_COMMIT/SPINDLE_ROLLBACK/TOMBSTONE_COMPACTION/MACHINE_LOCK/MACHINE_ACCEPTANCE/MACHINE_RESUMED`）、`epoch_id`、`export_path`（触发原子 JSON 导出）。
