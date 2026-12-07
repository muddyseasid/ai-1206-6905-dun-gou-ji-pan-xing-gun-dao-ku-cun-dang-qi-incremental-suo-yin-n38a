> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 盾构机盘形滚刀库存档期增量索引发布与故障撤单回滚引擎 (`tbm_cutter_index`)

面向地铁盾构机务段与维保调度系统的纯 Python 3.11 标准库后端服务，负责盘形滚刀（中心双联滚刀、正面单刃滚刀、边缘刮/滚刀）刃环磨损增量流清洗、刀盘轨距与岩层抗压倒排分段索引构建、偏磨崩刃/密封漏油撤单墓碑与世代回滚、多路召回 RRF 融合与半开档期窗口过滤、批不变性寿命置信校准与领域外工单拒识、**调拨工单批量预占（稀缺性仲裁、重叠档期互斥、重试幂等）**、以及检索命中离线评测与台账导出。

## 目录结构

```text
.
├── configs/
│   ├── tbm_index_policy.json       # BM25/RRF/校准/OOD/物理限值策略配置
│   └── rock_strata_profiles.json   # 典型地铁地层抗压与耐磨参数档案
├── docs/
│   ├── DESIGN.md                   # 系统模块划分、防错策略与工程不变式
│   └── SPEC.md                     # 数据契约、数学公式、错误码与接口规格
├── sample_data/
│   ├── cutter_wear_deltas.json     # 含正常流、幂等重放、冲突键、空值哨兵与越界脏数据
│   ├── spall_abort_events.json     # 偏磨/崩刃/密封漏油撤单与半开检修锁定窗样例
│   ├── tbm_search_queries.json     # 正常地层检索、窗口边界、OOD 拒识与评测真值集
│   └── transfer_orders.json        # 调拨工单批次：用刀档期、需求数量、最晚领刀时间与相撞仲裁样例
├── src/tbm_cutter_index/
│   ├── wal_db.py                   # SQLite WAL 持久化与 BEGIN IMMEDIATE 乐观锁存储
│   ├── coordinator.py              # 跨模块业务编排器
│   ├── http_service.py             # 标准库 ThreadingHTTPServer JSON API 路由
│   ├── cli.py                      # argparse 命令行入口
│   ├── cutter_delta_intake/        # 增量流清洗、哨兵检测与幂等去重隔离
│   ├── track_ring_inv_idx/         # 刀盘轨距/刃宽/抗压倒排段构建与增量合并
│   ├── spall_abort_tombstone/      # 崩刃撤单墓碑、半开检修窗与回滚恢复
│   ├── cutter_window_match/        # BM25 + 岩层向量 RRF 多路召回与档期过滤
│   ├── ring_life_scorer/           # 平移 LogSumExp 校准、批不变评分与 OOD 拒识
│   ├── cutter_transfer_reservation/ # 调拨工单批量预占：稀缺性仲裁、档期互斥与重试幂等
│   ├── cutter_epoch_switch/        # 世代原子切换/回滚与 config_hash 失效传播
│   ├── tbm_index_journal/          # 哈希链审计台账与原子 JSON 快照导出
│   └── cutter_hit_metrics/         # Recall@K / NDCG@K / MRR 与空集安全评测
└── tests/                          # 9 个独立模块单元测试 + 端到端回归测试
```

## 快速启动与验证

本工程仅使用 Python 3.11 标准库，无需安装任何第三方依赖。

### 1. 运行全套单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 演练正常链路与退化场景

```bash
# 正常增量入库、建段发布、多路召回、校准打分、评测与台账导出
PYTHONPATH=src python3 -m tbm_cutter_index.cli demo --data-dir sample_data

# 脏数据隔离、冲突拒绝、崩刃撤单回滚、OOD 拒识与空集评测保护
PYTHONPATH=src python3 -m tbm_cutter_index.cli degraded --data-dir sample_data
```

### 3. 调拨工单批量预占演练

`sample_data/transfer_orders.json` 内置了题目所述的档期相撞场景：`WO-EARLY-0800` 早班距 08:00 开工仅 10 分钟，其最优刀 `0042-F04` 同时是中班 `WO-MID-1400` 在检修锁与寿命门限之后**唯一可用**的刀。默认 `SCARCITY_URGENCY` 仲裁把 `F04` 判给不可替代的中班（分配原因 `SCARCITY_SOLE_SOURCE_PROTECTED`），早班改配次优可用刀 `0042-G08`；OOD 工单的全部候选被寿命评分判拒 → 缺额 2，数量缺口工单返回 `shortage_qty` 与逐单争议记录 `contests`。

```bash
# 一键链路：入库建段发布 -> 录入样例检修锁 -> 批量预占仲裁 -> 输出每单刀号/缺额/争议审计
PYTHONPATH=src python3 -m tbm_cutter_index.cli --db-path /tmp/tbm_transfer.sqlite3 \
  transfer-demo --data-dir sample_data

# 或对已发布的库直接提交调拨批次 JSON（字段契约见 docs/SPEC.md 第 4 节）
PYTHONPATH=src python3 -m tbm_cutter_index.cli --db-path /tmp/tbm_transfer.sqlite3 \
  reserve --input sample_data/transfer_orders.json
```

HTTP 接口（服务启动后）：

```bash
curl -s http://127.0.0.1:8000/api/transfer/reserve \
  -H 'Content-Type: application/json' \
  -d @sample_data/transfer_orders.json
# 返回 batch_id / summary / results[]：每单 reserved_cutter_ids、shortage_qty、
# fulfillment_status、reservations[]（含寿命结论与仲裁原因）、contests[] 争议记录
curl -s 'http://127.0.0.1:8000/api/transfer/orders?order_id=WO-MID-1400'
curl -s http://127.0.0.1:8000/api/transfer/reservations
```

不变式：

- 寿命结论为 `REJECT_OOD`（判拒）或 `HOLD_FOR_INSPECTION`（待复检）的召回刀一律不进入预占候选；
- 同一把刀在重叠半开档期 `[start, end)` 内只能归属一张工单，边界相接（`end == other.start`）放行；
- 同一 `order_id` 重试且负载摘要一致时原样返回已预占刀号，绝不改换；负载不同返回 `409 ORDER_PAYLOAD_CONFLICT`；
- 并发申领由 SQLite WAL `BEGIN IMMEDIATE` 单写锁串行化 + `cutter_reservations` 重叠触发器双重保证；
- 仲裁策略可在 `configs/tbm_index_policy.json` 的 `reservation.arbitration_strategy` 切换：
  `SCARCITY_URGENCY`（默认：稀缺余量优先、紧迫度兜底，回答“唯一能用的刀留给不可替代的班次”）、
  `URGENCY_FIRST`（最晚领刀时间优先，早班可赢）、`FIFO`（按批次提交顺序）。

### 4. 启动 HTTP 服务（默认端口 `8000`，Compose 映射 `19405:8000`）

```bash
PYTHONPATH=src python3 -m tbm_cutter_index.cli serve --host 0.0.0.0 --port 8000
# 检查健康状态与路由清单
curl -s http://127.0.0.1:8000/healthz
curl -s http://127.0.0.1:8000/routes
```

### 5. 容器构建与运行

```bash
docker compose up --build -d
curl -s http://127.0.0.1:19405/healthz
docker compose down --remove-orphans
```
