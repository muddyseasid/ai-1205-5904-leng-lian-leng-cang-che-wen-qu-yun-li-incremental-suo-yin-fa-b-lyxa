# 架构与核心设计 · cold-truck-index

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `reefer_delta_ingest` | 双温区（-18℃冷冻 / 0~4℃冷藏）运力增量流校验与半开时间窗 `[start, end)` 解析 | `src/cold_truck_index/reefer_delta_ingest/contracts.py` `src/cold_truck_index/reefer_delta_ingest/delta_validator.py` `src/cold_truck_index/reefer_delta_ingest/service.py` | `tests/test_reefer_delta_ingest.py` |
| `thermal_zone_indexer` | 温区-载重分桶-线路倒排索引段构建与世代快照 `config_hash` 联动切换 | `src/cold_truck_index/thermal_zone_indexer/contracts.py` `src/cold_truck_index/thermal_zone_indexer/zone_inverted.py` `src/cold_truck_index/thermal_zone_indexer/service.py` | `tests/test_thermal_zone_indexer.py` |
| `reefer_segment_pack` | 不可变倒排段合并压缩、Tombstone 逻辑删防复活与运营时间窗重叠检查 | `src/cold_truck_index/reefer_segment_pack/contracts.py` `src/cold_truck_index/reefer_segment_pack/segment_compactor.py` `src/cold_truck_index/reefer_segment_pack/service.py` | `tests/test_reefer_segment_pack.py` |
| `gen_pointer_switch` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换活跃世代并广播 `config_hash` | `src/cold_truck_index/gen_pointer_switch/contracts.py` `src/cold_truck_index/gen_pointer_switch/epoch_catalog.py` `src/cold_truck_index/gen_pointer_switch/service.py` | `tests/test_gen_pointer_switch.py` |
| `compressor_revoke_ops` | 压缩机失温/失压告警评估、Fencing Token 校验与回滚至上一健康世代 | `src/cold_truck_index/compressor_revoke_ops/contracts.py` `src/cold_truck_index/compressor_revoke_ops/fault_revoker.py` `src/cold_truck_index/compressor_revoke_ops/service.py` | `tests/test_compressor_revoke_ops.py` |
| `lane_capacity_search` | 多路召回异构分 Z-Score/RRF 融合、稳定 Softmax、空召回保护与批单一致性 | `src/cold_truck_index/lane_capacity_search/contracts.py` `src/cold_truck_index/lane_capacity_search/capacity_matcher.py` `src/cold_truck_index/lane_capacity_search/service.py` | `tests/test_lane_capacity_search.py` |
| `reefer_reconcile_log` | 世代切换与撤单回滚四账对账凭证核验、SQLite 持久化与原子 JSON 落盘 | `src/cold_truck_index/reefer_reconcile_log/contracts.py` `src/cold_truck_index/reefer_reconcile_log/reconcile_journal.py` `src/cold_truck_index/reefer_reconcile_log/service.py` | `tests/test_reefer_reconcile_log.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 半开运营时间窗 `[start, end)` 解析与边界校验（拒绝 `start==end`、倒挂 `start>end` 及右端点 `ts==end` 越界命中） | `src/cold_truck_index/reefer_delta_ingest/delta_validator.py:39` | `tests/test_reefer_delta_ingest.py::TestReeferDeltaIngest::test_half_open_window_boundaries_and_zero_inverted_rejected` |
| INV-02 | 不可变段合并压缩中的 Tombstone 防复活水位线与同车牌同温区半开区间重叠冲突检查 | `src/cold_truck_index/reefer_segment_pack/segment_compactor.py:29` | `tests/test_reefer_segment_pack.py::TestReeferSegmentPack::test_tombstone_prevents_resurrection_from_older_segment` `tests/test_reefer_segment_pack.py::TestReeferSegmentPack::test_overlapping_window_conflict_detected_and_strict_raises` |
| INV-03 | SQLite WAL `BEGIN IMMEDIATE` 乐观锁 CAS 切换活跃世代指针，陈旧 `expected_epoch`/`expected_revision` 触发 `OptimisticLockError` | `src/cold_truck_index/gen_pointer_switch/epoch_catalog.py:41` | `tests/test_gen_pointer_switch.py::TestGenPointerSwitch::test_optimistic_lock_rejects_stale_epoch_and_stale_revision` |
| INV-04 | 数值稳定 Softmax（先减去 `max(logits)` 并钳位非有限值），消除大数值 `exp` 上溢与 `NaN` 传播 | `src/cold_truck_index/lane_capacity_search/capacity_matcher.py:56` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_stable_softmax_prevents_overflow_and_nan` |
| INV-05 | 空召回集与全过滤/全撤单边界保护，返回结构化 `degraded=True` 与 `EMPTY_RECALL_CANDIDATES`，避免空序列异常 | `src/cold_truck_index/lane_capacity_search/capacity_matcher.py:166` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_empty_recall_guard_returns_structured_degraded_response` |
| INV-06 | 多路召回异构量纲（BM25 线路分、温控余量分、载重地理分）Z-Score 零方差安全退化与 RRF 倒排秩融合 | `src/cold_truck_index/lane_capacity_search/capacity_matcher.py:72` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_zscore_zero_std_and_heterogeneous_fusion` |
| INV-07 | 批推理 `score_batch` 与单条 `score_single` 逐条结果与排序严格等价，无批内统计量泄漏 | `src/cold_truck_index/lane_capacity_search/service.py:90` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_batch_vs_single_scoring_exact_parity` |
| INV-08 | 世代切换与回滚同步广播 `config_hash` 至 `thermal_zone_indexer`、`lane_capacity_search` 与 `reefer_reconcile_log` 并校验回执一致 | `src/cold_truck_index/gen_pointer_switch/service.py:57` | `tests/test_gen_pointer_switch.py::TestGenPointerSwitch::test_config_hash_broadcast_syncs_three_modules` `tests/test_end_to_end.py::TestEndToEndColdTruckIndex::test_config_hash_propagates_across_three_modules_on_publish_and_rollback` |
