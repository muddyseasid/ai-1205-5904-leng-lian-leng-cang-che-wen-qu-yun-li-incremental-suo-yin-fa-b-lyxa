# 系统设计文档 · 冷链冷藏车温区运力增量索引发布与故障撤单回滚（`cold_truck_index`）

## 1. 系统定位与架构概览

- **项目代号**：cold-truck-index（城际冷链冷藏车双温区运力增量索引发布与故障撤单回滚）
- **领域**：AI/ML - 搜索与推荐
- **形态**：CLI/API（Python 3.11 纯标准库）
- **业务对象与输出**：对象：城际冷链冷藏车双温区运力增量流与倒排分片；结果：原子切换可调度冷车世代视图与压缩机故障撤单回滚单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `reefer_delta_ingest` | 双温区（-18℃冷冻 / 0~4℃冷藏）运力增量流校验与半开时间窗 `[start, end)` 解析 | 模块门面 `service.py` | `src/cold_truck_index/reefer_delta_ingest/contracts.py` `src/cold_truck_index/reefer_delta_ingest/delta_validator.py` `src/cold_truck_index/reefer_delta_ingest/service.py` | `tests/test_reefer_delta_ingest.py` |
| `thermal_zone_indexer` | 温区-载重分桶-线路倒排索引段构建与世代快照 `config_hash` 联动切换 | 模块门面 `service.py` | `src/cold_truck_index/thermal_zone_indexer/contracts.py` `src/cold_truck_index/thermal_zone_indexer/zone_inverted.py` `src/cold_truck_index/thermal_zone_indexer/service.py` | `tests/test_thermal_zone_indexer.py` |
| `reefer_segment_pack` | 不可变倒排段合并压缩、Tombstone 逻辑删防复活与运营时间窗重叠检查 | 模块门面 `service.py` | `src/cold_truck_index/reefer_segment_pack/contracts.py` `src/cold_truck_index/reefer_segment_pack/segment_compactor.py` `src/cold_truck_index/reefer_segment_pack/service.py` | `tests/test_reefer_segment_pack.py` |
| `gen_pointer_switch` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换活跃世代并广播 `config_hash` | 模块门面 `service.py` | `src/cold_truck_index/gen_pointer_switch/contracts.py` `src/cold_truck_index/gen_pointer_switch/epoch_catalog.py` `src/cold_truck_index/gen_pointer_switch/service.py` | `tests/test_gen_pointer_switch.py` |
| `compressor_revoke_ops` | 压缩机失温/失压告警评估、Fencing Token 校验与回滚至上一健康世代 | 模块门面 `service.py` | `src/cold_truck_index/compressor_revoke_ops/contracts.py` `src/cold_truck_index/compressor_revoke_ops/fault_revoker.py` `src/cold_truck_index/compressor_revoke_ops/service.py` | `tests/test_compressor_revoke_ops.py` |
| `lane_capacity_search` | 多路召回异构分 Z-Score/RRF 融合、稳定 Softmax、空召回保护与批单一致性 | 模块门面 `service.py` | `src/cold_truck_index/lane_capacity_search/contracts.py` `src/cold_truck_index/lane_capacity_search/capacity_matcher.py` `src/cold_truck_index/lane_capacity_search/service.py` | `tests/test_lane_capacity_search.py` |
| `reefer_reconcile_log` | 世代切换与撤单回滚四账对账凭证核验、SQLite 持久化与原子 JSON 落盘 | 模块门面 `service.py` | `src/cold_truck_index/reefer_reconcile_log/contracts.py` `src/cold_truck_index/reefer_reconcile_log/reconcile_journal.py` `src/cold_truck_index/reefer_reconcile_log/service.py` | `tests/test_reefer_reconcile_log.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | 半开运营时间窗 `[start | end)` 解析与边界校验（拒绝 `start==end`、倒挂 `start>end` 及右端点 `ts==end` 越界命中） | `src/cold_truck_index/reefer_delta_ingest/delta_validator.py:39` | `tests/test_reefer_delta_ingest.py::TestReeferDeltaIngest::test_half_open_window_boundaries_and_zero_inverted_rejected` |
| 版本生效时间窗重叠控制 | 边界输入与退化状态处理（版本生效时间窗重叠控制） | 不可变段合并压缩中的 Tombstone 防复活水位线与同车牌同温区半开区间重叠冲突检查 | `src/cold_truck_index/reefer_segment_pack/segment_compactor.py:29` | `tests/test_reefer_segment_pack.py::TestReeferSegmentPack::test_tombstone_prevents_resurrection_from_older_segment` `tests/test_reefer_segment_pack.py::TestReeferSegmentPack::test_overlapping_window_conflict_detected_and_strict_raises` |
| 并发更新乐观锁冲突拦截 | SQLite WAL `BEGIN IMMEDIATE` 乐观锁 CAS 切换活跃世代指针 | 陈旧 `expected_epoch`/`expected_revision` 触发 `OptimisticLockError` | `src/cold_truck_index/gen_pointer_switch/epoch_catalog.py:41` | `tests/test_gen_pointer_switch.py::TestGenPointerSwitch::test_optimistic_lock_rejects_stale_epoch_and_stale_revision` |
| 极端得分数值溢出稳定性 | 数值稳定 Softmax（先减去 `max(logits)` 并钳位非有限值） | 消除大数值 `exp` 上溢与 `NaN` 传播 | `src/cold_truck_index/lane_capacity_search/capacity_matcher.py:56` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_stable_softmax_prevents_overflow_and_nan` |
| 空集与零正样本安全评测 | 空召回集与全过滤/全撤单边界保护 | 返回结构化 `degraded=True` 与 `EMPTY_RECALL_CANDIDATES`，避免空序列异常 | `src/cold_truck_index/lane_capacity_search/capacity_matcher.py:166` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_empty_recall_guard_returns_structured_degraded_response` |
| 多路异构分数融合与位置纠偏 | 边界输入与退化状态处理（多路异构分数融合与位置纠偏） | 多路召回异构量纲（BM25 线路分、温控余量分、载重地理分）Z-Score 零方差安全退化与 RRF 倒排秩融合 | `src/cold_truck_index/lane_capacity_search/capacity_matcher.py:72` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_zscore_zero_std_and_heterogeneous_fusion` |
| 单条与拼批推理结果一致性 | 批推理 `score_batch` 与单条 `score_single` 逐条结果与排序严格等价 | 无批内统计量泄漏 | `src/cold_truck_index/lane_capacity_search/service.py:90` | `tests/test_lane_capacity_search.py::TestLaneCapacitySearch::test_batch_vs_single_scoring_exact_parity` |
| 版本与参数变更缓存自动失效 | 边界输入与退化状态处理（版本与参数变更缓存自动失效） | 世代切换与回滚同步广播 `config_hash` 至 `thermal_zone_indexer`、`lane_capacity_search` 与 `reefer_reconcile_log` 并校验回执一致 | `src/cold_truck_index/gen_pointer_switch/service.py:57` | `tests/test_gen_pointer_switch.py::TestGenPointerSwitch::test_config_hash_broadcast_syncs_three_modules` `tests/test_end_to_end.py::TestEndToEndColdTruckIndex::test_config_hash_propagates_across_three_modules_on_publish_and_rollback` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
