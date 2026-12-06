# 系统架构与接口契约规范 (`SPEC.md`)

## 1. 模块边界与依赖 DAG

所有业务子包位于 `src/cnc_spindle_index/` 下，仅允许通过目标模块的 `__init__.py`、`contracts.py` 或 `service.py` 衔接，禁止跨子包穿透导入内部算法文件。依赖拓扑严格无环（DAG）：

1. `mill_slot_stream`：独立底层流解析与半开时间窗校验。
2. `fixture_bitmap_seg` -> `mill_slot_stream`：零点快换夹具与探头位图段及 Tombstone 压缩。
3. `axis_spec_inverted` -> `mill_slot_stream`：5 轴倒排索引段与单机档期排重。
4. `machining_slot_query` -> `mill_slot_stream`, `axis_spec_inverted`, `fixture_bitmap_seg`：多通道检索、Welford 标准化与 RRF 融合。
5. `shop_index_receipt` -> `core.cnc_sqlite_wal`：SHA-256 链式凭证落账与原子 JSON 快照。
6. `shop_epoch_commit` -> `core.cnc_sqlite_wal`, `mill_slot_stream`, `axis_spec_inverted`, `fixture_bitmap_seg`, `machining_slot_query`, `shop_index_receipt`：WAL 乐观锁世代推进与全链路 `config_hash` 广播。
7. `spindle_fault_rollback` -> `core.cnc_sqlite_wal`, `mill_slot_stream`, `fixture_bitmap_seg`, `shop_epoch_commit`：主轴停机隔离与回滚编排。

## 2. 世代状态机与事务协议

- **SQLite WAL 模式**：连接开启 `PRAGMA journal_mode=WAL;`、`PRAGMA synchronous=NORMAL;`、`PRAGMA busy_timeout=5000;`。
- **乐观锁提交**：写事务使用 `BEGIN IMMEDIATE` 读取 `cnc_epoch_meta` 当前 `revision`。若调用方 `expected_revision != actual_revision`，立即回滚并返回 HTTP `409 Conflict`（`RevisionConflictError`）。
- **主轴停机撤排**：收到有效报警码后生成 `QRT-*` 隔离单，写入 `cnc_quarantined_spindles`，加载健康世代快照并剔除被隔离机台工位，推进新世代并追加 `SPINDLE_ROLLBACK` 凭证，同时刷新三个下游模块的活跃 `config_hash`。

## 3. HTTP 接口契约

- `GET /healthz`：返回 `{status, service, journal_mode, active_epoch_id, revision, config_hash, axis_slot_count, bitmap_live_slots, receipt_chain_valid}`。
- `POST /api/v1/cnc/slots/commit`：请求体 `{workcenters, deltas, expected_revision?, strict_stream?}`；成功返回 `200`，版本冲突返回 `409`，非法窗口或档期重叠返回 `422`。
- `POST /api/v1/cnc/spindle/rollback`：请求体 `{machine_id, fault_code, vibration_mm_s?, target_epoch_id?, expected_revision?}`；成功返回 `200`，未知报警码返回 `422`，目标世代不存在返回 `404`。
- `POST /api/v1/cnc/slots/search`：支持单条工单检索或 `{"queries": [...]}` 批量检索；若携带过期 `expected_config_hash` 返回 `409`，无匹配工位返回 `200` 且 `degraded_reason="NO_MATCHING_SLOTS"`。
- `GET /api/v1/cnc/receipts`：支持可选查询参数 `event_type`、`epoch_id`、`export_path`（触发原子 JSON 导出）。
