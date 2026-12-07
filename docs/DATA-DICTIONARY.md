# 数据字典与存储契约

## 1. 双温区运力增量记录（`ReeferDeltaRecord`）

| 字段名 | 类型 | 约束与说明 |
| --- | --- | --- |
| `event_id` | string | 非空事件唯一编号 |
| `seq_no` | integer | 单调递增序列号（`> 0`），用于 Tombstone 水位线与段合并裁决 |
| `op` | string | `UPSERT` 或 `TOMBSTONE` |
| `truck_id` | string | 车辆主键，与 `zone_type` 组成 `composite_key` |
| `plate_no` | string | 车牌号（例如 `粤B-91804冷`） |
| `corridor` | string | 城际冷链干线编码（例如 `SZ-SH`、`SH-NJ`、`BJ-TJ`） |
| `zone_type` | string | `FREEZER_M18`（-26.0~-15.0℃）或 `CHILLER_P2`（0.0~4.0℃） |
| `temp_c` | float | 舱内实时温度（摄氏度，有限浮点） |
| `compressor_bar` | float | 压缩机吸气/高压压力（bar） |
| `capacity_kg` | float | 温区额定载重上限（`> 0`） |
| `available_kg` | float | 当前可调度余量（`[0, capacity_kg]`；`TOMBSTONE` 强制归零） |
| `distance_km` | float | 线路里程（`> 0`） |
| `window_start` | string | ISO-8601 UTC 时间戳，半开区间 `[window_start, window_end)` 左端点（包含） |
| `window_end` | string | ISO-8601 UTC 时间戳，半开区间 `[window_start, window_end)` 右端点（排除） |

## 2. SQLite WAL 核心表结构（`REEFER_DB_PATH`）

1. `epoch_pointers`：存储主键 `stream_name`、`current_epoch`、`healthy_epoch`、乐观锁 `revision`、`config_hash` 与 `updated_at`。
2. `generation_snapshots`：按 `epoch_id` 存储不可变段序列化 JSON、倒排 postings 摘要、`status`（`ACTIVE` / `ROLLED_BACK` / `TAINTED`）及 `healthy` 标记。
3. `segment_manifests`：存储每代不可变段 `segment_id`、`tier`、`record_count`、`tombstone_count`、`min_seq_no`、`max_seq_no` 与 SHA-256 `checksum`。
4. `reconcile_vouchers`：存储四账对账结果 `voucher_id`、`action`、`config_hash`、`reconciled` 与完整凭证 JSON。
5. `fault_revoke_orders`：存储压缩机告警撤单处置单 `alarm_id`、`truck_id`、`fault_code`、`target_epoch`、`rollback_to_epoch`、`fencing_epoch` 与 `status`。

## 3. 四账对账凭证（`ReconcileVoucher`）

- `ingest_ledger`：`accepted_count`、`rejected_count`、`accepted_capacity_kg`
- `segment_ledger`：`segment_id`、`active_count`、`tombstone_count`、`compacted_available_kg`、`checksum`
- `epoch_ledger`：`action`、`prev_epoch`、`active_epoch`、`healthy_epoch`、`revision`、`config_hash`
- `revoke_ledger`：`alarm_id`、`fault_code`、`revoked_keys`、`rollback_target_epoch`、`restored_capacity_kg`、`revoked_load_kg`
- `load_reconciliation`（班次载重前后对账）：`action`、`before_shift_count`、`after_shift_count`、`before_load_kg`、`after_load_kg`、`net_delta_kg`、`gross_added_kg`、`gross_removed_kg`、`updated_load_delta_kg`、`revoked_load_kg`、`conservation_ok`、`changes[]`（按 `shift_key` 记录 `before_available_kg`/`after_available_kg`/`delta_kg`/`change_kind`）

### 班次键与检索命中扩展字段

- `ReeferDeltaRecord.shift_key`：`truck_id::zone_type@{window_start_iso}/{window_end_iso}`，一个半开运营班次一个文档；`composite_key`（`truck_id::zone_type`）标识同车同温区，用于相邻班次分组与撤单。
- `LaneCandidateHit` 扩展：`shift_key`、`window_start`、`window_end`、`departure_at`、`adjacent`、`adjacency_relation`（`ON_TIME`/`PREVIOUS_SHIFT`/`NEXT_SHIFT`）、`adjacency_distance`。
- `ZoneInvertedSnapshot` 扩展：`doc_freq` 为班次文档口径（`df <= active_doc_count`），`vehicle_doc_freq`/`vehicle_doc_count` 为车-温区计权口径。
