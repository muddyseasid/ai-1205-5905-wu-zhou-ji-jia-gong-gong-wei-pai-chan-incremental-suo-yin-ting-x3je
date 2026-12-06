# 架构与核心设计 · 五轴机加工工位排产增量索引与停机撤排回滚 (`cnc_spindle_index`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `mill_slot_stream` | 五轴排班/刀库/行程增量流解析与半开排班窗 `[start, end)` 校验 | `src/cnc_spindle_index/mill_slot_stream/contracts.py` `src/cnc_spindle_index/mill_slot_stream/slot_ingestor.py` `src/cnc_spindle_index/mill_slot_stream/service.py` | `tests/test_mill_slot_stream.py` |
| `axis_spec_inverted` | 轴行程/主轴转速/定位精度倒排段、重叠档期检测与活跃世代哈希绑定 | `src/cnc_spindle_index/axis_spec_inverted/contracts.py` `src/cnc_spindle_index/axis_spec_inverted/axis_index.py` `src/cnc_spindle_index/axis_spec_inverted/service.py` | `tests/test_axis_spec_inverted.py` |
| `fixture_bitmap_seg` | 零点快换夹具与探测头位图过滤段、Tombstone 删标记压缩 | `src/cnc_spindle_index/fixture_bitmap_seg/contracts.py` `src/cnc_spindle_index/fixture_bitmap_seg/bitmap_segment.py` `src/cnc_spindle_index/fixture_bitmap_seg/service.py` | `tests/test_fixture_bitmap_seg.py` |
| `shop_epoch_commit` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁提交排产世代并多模块广播刷新 `config_hash` | `src/cnc_spindle_index/shop_epoch_commit/contracts.py` `src/cnc_spindle_index/shop_epoch_commit/epoch_ledger.py` `src/cnc_spindle_index/shop_epoch_commit/service.py` | `tests/test_shop_epoch_commit.py` |
| `spindle_fault_rollback` | 主轴动平衡报警/刀库卡刀触发停机隔离与撤排回滚至指定健康世代 | `src/cnc_spindle_index/spindle_fault_rollback/contracts.py` `src/cnc_spindle_index/spindle_fault_rollback/spindle_revert.py` `src/cnc_spindle_index/spindle_fault_rollback/service.py` | `tests/test_spindle_fault_rollback.py` |
| `machining_slot_query` | Welford 单趟方差归一化、RRF/Z-Score 异构融合、空命中保护与批推理不变性 | `src/cnc_spindle_index/machining_slot_query/contracts.py` `src/cnc_spindle_index/machining_slot_query/slot_retriever.py` `src/cnc_spindle_index/machining_slot_query/service.py` | `tests/test_machining_slot_query.py` |
| `shop_index_receipt` | 世代提交与停机回滚 SHA-256 链式凭证落账及原子 JSON 快照导出 | `src/cnc_spindle_index/shop_index_receipt/contracts.py` `src/cnc_spindle_index/shop_index_receipt/receipt_store.py` `src/cnc_spindle_index/shop_index_receipt/service.py` | `tests/test_shop_index_receipt.py` |
| `machine_availability` | 跨世代机台锁/隔离统一可用状态、检修验收 PASS 复机、不可用机台排班暂存与复机对账 | `src/cnc_spindle_index/machine_availability/contracts.py` `src/cnc_spindle_index/machine_availability/availability_store.py` `src/cnc_spindle_index/machine_availability/service.py` | `tests/test_machine_availability.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 通用数据/流边界：半开排班窗 `[start, end)` 边界判定，允许紧邻交班 `[0, 480)` 与 `[480, 960)` 衔接并拒绝零长度/倒置窗口 | `src/cnc_spindle_index/mill_slot_stream/slot_ingestor.py:38` | `tests/test_mill_slot_stream.py::TestMillSlotStream::test_rejects_zero_duration_and_inverted_windows` |
| INV-02 | 索引时间线排重：单机排班倒排段重建时按 `(start_min, end_min)` 扫描，阻断重叠档期污染索引 | `src/cnc_spindle_index/axis_spec_inverted/axis_index.py:34` | `tests/test_axis_spec_inverted.py::TestAxisSpecInverted::test_adjacent_slots_allowed_overlapping_rejected` |
| INV-03 | 事务乐观锁：SQLite WAL 模式下使用 `BEGIN IMMEDIATE` 写锁检查 `expected_revision`，过期版本立即回滚并抛出 `RevisionConflictError` | `src/cnc_spindle_index/shop_epoch_commit/epoch_ledger.py:121` | `tests/test_shop_epoch_commit.py::TestShopEpochCommit::test_optimistic_commit_and_revision_conflict_rollback` |
| INV-04 | 搜索数值稳定性：Welford 单趟在线方差归约消除 `1e9 + delta` 大偏置抵消误差，并在全常数零方差输入时输出 `0.0` 防除零 | `src/cnc_spindle_index/machining_slot_query/slot_retriever.py:23` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_welford_large_offset_precision_and_zero_variance_safety` |
| INV-05 | 检索空命中保护：轴行程或零点夹具位图交集为空时返回结构化 `NO_MATCHING_SLOTS` 空结果，避免空序列归约异常 | `src/cnc_spindle_index/machining_slot_query/service.py:135` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_empty_hit_protection_on_unmatched_fixture_or_empty_index` |
| INV-06 | 异构评分融合：针对不同量纲的轴余量、主轴适应度与窗口紧迫度通道执行 RRF 倒数秩融合与 Z-Score 标准化融合 | `src/cnc_spindle_index/machining_slot_query/slot_retriever.py:87` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_rrf_and_zscore_heterogeneous_fusion_scale_invariance` |
| INV-07 | 批推理一致性：单条检索与批量检索复用无状态纯函数评分路径，消除跨请求统计串扰保证排序严格一致 | `src/cnc_spindle_index/machining_slot_query/service.py:160` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_batch_vs_single_inference_invariance` |
| INV-08 | 多模块哈希同步：世代提交与主轴回滚同步刷新 `axis_spec_inverted`、`machining_slot_query`、`shop_index_receipt` 的 `config_hash`，过期查询直接报错拦截 | `src/cnc_spindle_index/shop_epoch_commit/service.py:56` | `tests/test_shop_epoch_commit.py::TestShopEpochCommit::test_config_hash_broadcast_across_three_modules` |
| INV-09 | 锁定/隔离跨世代持久：`LOCK_SPINDLE` 与故障隔离单统一落入 `cnc_machine_locks`/`cnc_quarantined_spindles` 并集，提交准入与检索共用 `CncWalStore.list_quarantined_machines()`；重启新引擎后已锁机台仍被拦截 | `src/cnc_spindle_index/core/cnc_sqlite_wal.py`、`src/cnc_spindle_index/shop_epoch_commit/service.py` | `tests/test_machine_availability.py::PersistentStreamLockTests::test_lock_and_staging_survive_engine_restart` |
| INV-10 | 验收通过才复机：隔离单/锁只有在 `PASS` 检修验收事务中才关闭释放并推进 `RESUMED` 世代；`FAIL` 不改可用状态；无验收不得放回候选 | `src/cnc_spindle_index/shop_epoch_commit/service.py::accept_machine_resume` | `tests/test_machine_availability.py::AcceptanceResumeTests` |
| INV-11 | 不可用机台排班留去向：合法 UPSERT 默认进入 `cnc_staged_schedules`，响应 `staged_schedules[]` 与 `EPOCH_COMMIT`/`MACHINE_RESUMED` 凭证均带 `STG-*` 去向和 `receipt_id`；`reject` 策略 `422 MACHINE_UNAVAILABLE` 且不推进版本 | `src/cnc_spindle_index/shop_epoch_commit/service.py::commit_deltas` | `tests/test_machine_availability.py::test_staged_schedule_has_destination_in_response_and_receipt_credential` |
| INV-12 | 复机对账防撞档：暂存窗晋升前与已承诺档期及本轮晋升项做半开重叠检测，撞档置 `CONFLICT` 并记录冲突槽，绝不双重排程；可用集合指纹进入检索缓存键并在世代广播时清缓存重算 | `src/cnc_spindle_index/shop_epoch_commit/service.py::_commit_pass_resume`、`src/cnc_spindle_index/machining_slot_query/service.py` | `tests/test_machine_availability.py::StagingCollisionTests` |
