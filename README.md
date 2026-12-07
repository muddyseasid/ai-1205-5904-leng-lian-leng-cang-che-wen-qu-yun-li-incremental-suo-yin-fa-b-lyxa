> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# cold-truck-index

城际冷链冷藏车双温区（`-18℃` 冷冻 / `0~4℃` 冷藏）运力增量索引发布、多路召回排序与压缩机故障撤单回滚服务。

- **技术栈**：Python 3.11 纯标准库（零第三方包依赖）、SQLite WAL 事务与乐观锁、原生日誌原子落盘、`ThreadingHTTPServer`
- **默认端口**：`18704`（容器内监听 `8000`）
- **数据库路径环境变量**：`REEFER_DB_PATH`（默认 `/app/var/cold_truck.db`）

## 目录结构

- `src/cold_truck_index/core/`：SQLite WAL 持久化引擎、乐观锁事务与原子 JSON 写入
- `src/cold_truck_index/reefer_delta_ingest/`：双温区运力增量流校验与半开时间窗 `[start, end)` 解析
- `src/cold_truck_index/thermal_zone_indexer/`：温区-载重-线路倒排索引构建与快照切换联动
- `src/cold_truck_index/reefer_segment_pack/`：不可变倒排段压缩、Tombstone 防复活与区间重叠检查
- `src/cold_truck_index/gen_pointer_switch/`：SQLite WAL `BEGIN IMMEDIATE` 世代指针切换与 `config_hash` 广播
- `src/cold_truck_index/compressor_revoke_ops/`：压缩机故障告警评估、Fencing 防旧提交与回滚处置
- `src/cold_truck_index/lane_capacity_search/`：多路召回 Z-Score/RRF 融合、稳定 Softmax、空召回降级与批单一致打分
- `src/cold_truck_index/reefer_reconcile_log/`：四账对账凭证核验与原子 JSON 快照记录

## 快速验证

```bash
# 运行全部单元测试与端到端测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行完整演示流（发布 -> 检索 -> 故障撤单回滚 -> 再检索）
PYTHONPATH=src python3 -m cold_truck_index.cli demo

# 运行异常退化与脏数据校验流
PYTHONPATH=src python3 -m cold_truck_index.cli degraded

# 启动 HTTP API 服务
PYTHONPATH=src python3 -m cold_truck_index.server --host 0.0.0.0 --port 18704
```

## 容器部署

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18704/healthz
```
