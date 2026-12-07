# cold-truck-index 技术规格说明

## 1. 系统定位与模块 DAG

`cold_truck_index` 面向城际冷链冷藏车双温区（`-18℃` 深冷冷冻 `FREEZER_M18` 与 `0~4℃` 生鲜冷藏 `CHILLER_P2`）运力检索场景，提供增量索引发布、不可变段压缩、SQLite WAL 世代切换、压缩机失温撤单回滚以及四账对账凭证持久化能力。项目严格使用 Python 3.11 标准库实现，无任何第三方包依赖。

模块依赖严格保持有向无环图（DAG），跨模块仅经由 `__init__.py`、`contracts.py` 与 `service.py` 衔接：

- `M1 reefer_delta_ingest`（无模块依赖）
- `M2 thermal_zone_indexer` -> `M1`
- `M3 reefer_segment_pack` -> `M1`, `M2`
- `M7 reefer_reconcile_log` -> `M1`
- `M6 lane_capacity_search` -> `M1`, `M2`, `M3`
- `M4 gen_pointer_switch` -> `M1`, `M2`, `M3`, `M6`, `M7`
- `M5 compressor_revoke_ops` -> `M1`, `M4`, `M7`

## 2. 世代发布与故障回滚流程

1. **增量校验（M1）**：校验温区边界、压缩机最低压力、`capacity_kg >= available_kg >= 0`、有限浮点数以及半开运营时间窗 `[window_start, window_end)`。
2. **不可变段压缩（M3）**：按 `seq_no` 降序归并基线不可变段与新增增量，记录 Tombstone 水位线防止旧序号记录复活，并对同车同温区的重叠半开窗口给出冲突审计或严格拒绝。
3. **倒排索引快照构建（M2）**：将活跃运力按温区、线路代码、载重分桶及中英文 bigram 词项构建不可变 `ZoneInvertedSnapshot`，绑定唯一 `epoch_id` 与 `config_hash`。
4. **乐观锁指针切换与广播（M4）**：在 SQLite `WAL` 模式下通过 `BEGIN IMMEDIATE` 执行 `WHERE stream_name=? AND current_epoch=? AND revision=?` CAS 更新；若并发写入或陈旧版本提交导致更新行数为 0，立即抛出 `OptimisticLockError`。切换成功后同步向 `thermal_zone_indexer`、`lane_capacity_search` 与 `reefer_reconcile_log` 广播 `config_hash`。
5. **压缩机故障撤单回滚（M5）**：校验 Fencing Epoch 与当前活跃世代一致后，评估压力骤降或温控越限告警，自动定位上一健康世代并移除故障车厢（写入 Tombstone 标记），生成新回滚世代并标记原异常世代为 `TAINTED`。
6. **四账对账落盘（M7）**：核验入库账、压缩段账、世代指针账与撤单回滚账的数量与载重守恒关系及 `config_hash` 一致性，写入 SQLite 表 `reconcile_vouchers` 并通过 `tempfile + os.fsync + os.replace` 原子更新 JSON 凭证。

## 3. HTTP API 与 CLI 接口

### HTTP 路由（`src/cold_truck_index/server.py`）

- `GET /healthz`：健康检查，返回 `journal_mode=wal`、`current_epoch` 与 `config_hash`。
- `GET /routes`：返回全部可用路由清单。
- `POST /api/v1/reefer/delta/publish`：提交 `deltas` 数组与可选 `expected_epoch`，返回发布回执（乐观锁冲突返回 HTTP `409`）。
- `POST /api/v1/reefer/fault/revoke`：提交压缩机告警与 `expected_epoch`，执行撤单回滚并返回处置单（Fencing 冲突返回 HTTP `409`）。
- `POST /api/v1/reefer/search`：执行单条或 `queries` 批量多路召回打分检索。
- `GET /api/v1/reefer/generations`：查看当前指针、各世代快照状态、各模块 `config_hash`、最近对账凭证与 `shift_statistics` 分班统计。
- `GET /api/v1/reefer/shift-stats`：按发车时段（夜间/早班/午班/下午/晚班）汇总班次数、车辆数、载重，并给出词频计权口径诊断。
- `GET /api/v1/reefer/shifts`：列出当前世代全部班次（`shift_key`、车、温区、线路、半开窗、载重）。

#### 班次身份与相邻班次检索

- 班次文档键 `shift_key = truck_id::zone_type@[window_start/window_end)`；`composite_key = truck_id::zone_type` 仍用于 Tombstone 水位线与故障撤单分组。同一批发布的早班（如 `06:00-12:00`）与午班（`12:00-18:00`）是两个独立文档，在各自发车时刻（半开窗口内含）均可命中。
- 检索请求支持 `dispatch_at` 时间锚点；带时间锚点的请求默认展开同车同温区的相邻班次（可用 `include_adjacent_shifts=false` 关闭，兼容别名 `include_adjacent` / `adjacent_shifts` / `with_adjacent`；半径 `adjacent_radius` 及别名 `adjacent_shift_radius` / `neighbor_radius`）。命中项带 `shift_key`、`window_start`、`window_end`、`adjacent`、`adjacency_relation`（`ON_TIME` / `PREVIOUS_SHIFT` / `NEXT_SHIFT`）、`adjacency_distance`；响应另含 `anchor_count`、`adjacent_count` 与 `adjacent_hits`。排序时覆盖发车时刻的锚点班次优先于相邻扩展班次，组内仍按融合分排序。
- 计权口径不变式：倒排以班次为文档 corpus（`doc_freq` 按去重文档计数），任何词满足 `doc_freq[term] <= active_doc_count`；快照同时提供车-温区口径 `vehicle_doc_freq` / `vehicle_doc_count`（同一辆车密集排班只计一个计权文档），BM25 内对 `df` 再做 `min(df, N)` 钳制，杜绝 `df > N` 导致的负 IDF 排序失真。

#### 载重变动对账（`load_reconciliation`）

- 每张发布/撤单凭证与回执/处置单均携带 `load_reconciliation`：以 `shift_key` 对齐变动前后世代的在役班次载重，给出 `before_load_kg` / `after_load_kg` / `net_delta_kg`（及 `load_before_kg` 等别名）、`gross_added_kg`、`gross_removed_kg`、`updated_load_delta_kg`、`revoked_load_kg` 与逐班次 `changes`（`LOAD_UPDATE` 改载 / `SHIFT_ADDED` / `SHIFT_REMOVED` / `FAULT_REVOKED`），并校验 `net = 新增 - 移除 + 改载净变` 的守恒关系。
- 因此同窗口 newer UPSERT 的改载净增减（如 `8000 -> 6200` 为 `-1800`）与故障撤单造成的净减少（变动前后载重之差）都可直接从凭证核出；发布凭证与撤单凭证通过 `epoch_ledger` 的 `prev_epoch/active_epoch`、`voucher_id` 与告警 `alarm_id` 串联对账。

### CLI 子命令（`src/cold_truck_index/cli.py`）

- `python3 -m cold_truck_index.cli demo`
- `python3 -m cold_truck_index.cli degraded`
- `python3 -m cold_truck_index.cli publish-delta --input <json> [--db <path>] [--expected-epoch N]`
- `python3 -m cold_truck_index.cli revoke-fault --input <json> [--db <path>] [--expected-epoch N]`
