# 系统设计文档 · 五轴机加工工位排产增量索引与停机撤排回滚（`cnc_spindle_index`）

## 1. 系统定位与架构概览

- **项目**：五轴机加工工位排产增量索引与停机撤排回滚（`cnc_spindle_index`）
- **领域**：AI/ML - 搜索与推荐
- **阶段定位**：索引增量发布与撤单回滚（精密机加车间五轴工位排产增量流与夹具位图索引 -> 一致性可派单机台世代快照与主轴停机撤排回滚凭证）
- **运行形态**：纯后端（CLI / HTTP API，Python 3.11 标准库零第三方依赖）
- **业务对象与输出**：对象：精密机加车间五轴工位排产增量流与夹具位图索引；结果：一致性可派单机台世代快照与主轴停机撤排回滚凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `mill_slot_stream` | 五轴排班/刀库/行程增量流解析与半开排班窗 `[start, end)` 校验 | 模块门面 `service.py` | `src/cnc_spindle_index/mill_slot_stream/contracts.py`, `src/cnc_spindle_index/mill_slot_stream/slot_ingestor.py`, `src/cnc_spindle_index/mill_slot_stream/service.py` | `tests/test_mill_slot_stream.py` |
| `axis_spec_inverted` | 轴行程/主轴转速/定位精度倒排段、重叠档期检测与活跃世代哈希绑定 | 模块门面 `service.py` | `src/cnc_spindle_index/axis_spec_inverted/contracts.py`, `src/cnc_spindle_index/axis_spec_inverted/axis_index.py`, `src/cnc_spindle_index/axis_spec_inverted/service.py` | `tests/test_axis_spec_inverted.py` |
| `fixture_bitmap_seg` | 零点快换夹具与探测头位图过滤段、Tombstone 删标记压缩 | 模块门面 `service.py` | `src/cnc_spindle_index/fixture_bitmap_seg/contracts.py`, `src/cnc_spindle_index/fixture_bitmap_seg/bitmap_segment.py`, `src/cnc_spindle_index/fixture_bitmap_seg/service.py` | `tests/test_fixture_bitmap_seg.py` |
| `shop_epoch_commit` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁提交排产世代并多模块广播刷新 `config_hash` | 模块门面 `service.py` | `src/cnc_spindle_index/shop_epoch_commit/contracts.py`, `src/cnc_spindle_index/shop_epoch_commit/epoch_ledger.py`, `src/cnc_spindle_index/shop_epoch_commit/service.py` | `tests/test_shop_epoch_commit.py` |
| `spindle_fault_rollback` | 主轴动平衡报警/刀库卡刀触发停机隔离与撤排回滚至指定健康世代 | 模块门面 `service.py` | `src/cnc_spindle_index/spindle_fault_rollback/contracts.py`, `src/cnc_spindle_index/spindle_fault_rollback/spindle_revert.py`, `src/cnc_spindle_index/spindle_fault_rollback/service.py` | `tests/test_spindle_fault_rollback.py` |
| `machining_slot_query` | Welford 单趟方差归一化、RRF/Z-Score 异构融合、空命中保护与批推理不变性 | 模块门面 `service.py` | `src/cnc_spindle_index/machining_slot_query/contracts.py`, `src/cnc_spindle_index/machining_slot_query/slot_retriever.py`, `src/cnc_spindle_index/machining_slot_query/service.py` | `tests/test_machining_slot_query.py` |
| `shop_index_receipt` | 世代提交与停机回滚 SHA-256 链式凭证落账及原子 JSON 快照导出 | 模块门面 `service.py` | `src/cnc_spindle_index/shop_index_receipt/contracts.py`, `src/cnc_spindle_index/shop_index_receipt/receipt_store.py`, `src/cnc_spindle_index/shop_index_receipt/service.py` | `tests/test_shop_index_receipt.py` |
| `machine_availability` | 锁定与隔离跨世代持久保存、检修验收 PASS 复机、不可用机台排班暂存与复机撞档对账，向排产准入与检索提供同一可用集合 | 模块门面 `service.py` | `src/cnc_spindle_index/machine_availability/contracts.py`, `src/cnc_spindle_index/machine_availability/availability_store.py`, `src/cnc_spindle_index/machine_availability/service.py` | `tests/test_machine_availability.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | 通用数据/流边界 | 半开排班窗 `[start, end)` 边界判定，允许紧邻交班 `[0, 480)` 与 `[480, 960)` 衔接并拒绝零长度/倒置窗口 | `src/cnc_spindle_index/mill_slot_stream/slot_ingestor.py:38` | `tests/test_mill_slot_stream.py::TestMillSlotStream::test_rejects_zero_duration_and_inverted_windows` |
| 版本生效时间窗重叠控制 | 索引时间线排重 | 单机排班倒排段重建时按 `(start_min, end_min)` 扫描，阻断重叠档期污染索引 | `src/cnc_spindle_index/axis_spec_inverted/axis_index.py:34` | `tests/test_axis_spec_inverted.py::TestAxisSpecInverted::test_adjacent_slots_allowed_overlapping_rejected` |
| 并发更新乐观锁冲突拦截 | 事务乐观锁 | SQLite WAL 模式下使用 `BEGIN IMMEDIATE` 写锁检查 `expected_revision`，过期版本立即回滚并抛出 `RevisionConflictError` | `src/cnc_spindle_index/shop_epoch_commit/epoch_ledger.py:121` | `tests/test_shop_epoch_commit.py::TestShopEpochCommit::test_optimistic_commit_and_revision_conflict_rollback` |
| 单趟方差归约与零方差保护 | 搜索数值稳定性 | Welford 单趟在线方差归约消除 `1e9 + delta` 大偏置抵消误差，并在全常数零方差输入时输出 `0.0` 防除零 | `src/cnc_spindle_index/machining_slot_query/slot_retriever.py:23` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_welford_large_offset_precision_and_zero_variance_safety` |
| 空集与零正样本安全评测 | 检索空命中保护 | 轴行程或零点夹具位图交集为空时返回结构化 `NO_MATCHING_SLOTS` 空结果，避免空序列归约异常 | `src/cnc_spindle_index/machining_slot_query/service.py:135` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_empty_hit_protection_on_unmatched_fixture_or_empty_index` |
| 多路异构分数融合与位置纠偏 | 异构评分融合 | 针对不同量纲的轴余量、主轴适应度与窗口紧迫度通道执行 RRF 倒数秩融合与 Z-Score 标准化融合 | `src/cnc_spindle_index/machining_slot_query/slot_retriever.py:87` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_rrf_and_zscore_heterogeneous_fusion_scale_invariance` |
| 单条与拼批推理结果一致性 | 批推理一致性 | 单条检索与批量检索复用无状态纯函数评分路径，消除跨请求统计串扰保证排序严格一致 | `src/cnc_spindle_index/machining_slot_query/service.py:160` | `tests/test_machining_slot_query.py::TestMachiningSlotQuery::test_batch_vs_single_inference_invariance` |
| 版本与参数变更缓存自动失效 | 多模块哈希同步 | 世代提交与主轴回滚同步刷新 `axis_spec_inverted`、`machining_slot_query`、`shop_index_receipt` 的 `config_hash`，过期查询直接报错拦截 | `src/cnc_spindle_index/shop_epoch_commit/service.py:56` | `tests/test_shop_epoch_commit.py::TestShopEpochCommit::test_config_hash_broadcast_across_three_modules` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **可用状态单一事实源**：排产准入与检索共用 `cnc_quarantined_spindles ∪ cnc_machine_locks` 的持久不可用集合；锁定/隔离/验收复机等准入规则变化都在同一 WAL 事务内落账并推进世代、广播刷新检索段与查询缓存，重启后从 SQLite 重建，不依赖进程内批次记忆。
- **复机验收闸门**：机台只能在对应隔离单/锁获得 `PASS` 检修验收后恢复接单；`FAIL` 保持隔离。不可用机台的新排班必须留下 `STG-*` 暂存去向（接口响应 + 链式凭证），复机晋升前完成与已承诺档期的半开重叠对账，撞档留 `CONFLICT` 而不是双重派出。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
