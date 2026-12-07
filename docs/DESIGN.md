# 盾构机盘形滚刀库存档期增量索引发布与故障撤单回滚设计文档

## 1. 项目定位与核心目标
- **应用领域**：AI/ML - 搜索与推荐（索引增量发布与撤单回滚）
- **工程定位**：面向地铁盾构机务滚刀库存与换刀档期的增量索引发布、在线多路检索与故障回滚引擎，基于 SQLite WAL 事务版本表与原子 JSON 快照实现世代视图一致切换。
- **目标场景**：地铁盾构机务工程师与备件调度员在连续掘进换刀作业期间，接收来自车间探伤台账的刃环磨损增量流，构建按刀盘轨距、刃宽与岩石单轴抗压强度分段组织的倒排与特征索引；当发生偏磨、崩刃或轴承密封漏油故障时，立即签发撤单墓碑并原子回滚至上一稳定世代。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `cutter_delta_intake` | 滚刀磨损增量清洗、前导零保形、空值哨兵拦截与幂等冲突隔离 | `CLI intake` / `POST /api/intake/clean` | `src/tbm_cutter_index/cutter_delta_intake/` | `tests/test_cutter_delta_intake.py` |
| `track_ring_inv_idx` | 刀盘轨距/刃宽/岩石抗压倒排段构建、Upsert 增量合并与配置缓存校验 | `POST /api/index/stage` | `src/tbm_cutter_index/track_ring_inv_idx/` | `tests/test_track_ring_inv_idx.py` |
| `spall_abort_tombstone` | 偏磨/崩刃/密封漏油墓碑标记、半开检修窗口过滤与回滚恢复 | `CLI abort` / `POST /api/tombstone/abort` | `src/tbm_cutter_index/spall_abort_tombstone/` | `tests/test_spall_abort_tombstone.py` |
| `cutter_window_match` | BM25 + 岩层向量余弦 RRF 融合召回与半开档期窗口过滤 | `CLI search` / `POST /api/search/cutters` | `src/tbm_cutter_index/cutter_window_match/` | `tests/test_cutter_window_match.py` |
| `ring_life_scorer` | 平移 LogSumExp 温度校准、批不变性评分与领域外工单自由能拒识 | `POST /api/score/ring-life` | `src/tbm_cutter_index/ring_life_scorer/` | `tests/test_ring_life_scorer.py` |
| `cutter_transfer_reservation` | 调拨工单批量预占：复用召回/评分门限、稀缺性+紧迫度确定性仲裁、半开档期互斥、SQLite 事务与触发器并发保护、工单重试幂等 | `CLI reserve` / `CLI transfer-demo` / `POST /api/transfer/reserve` | `src/tbm_cutter_index/cutter_transfer_reservation/` | `tests/test_cutter_transfer_reservation.py` |
| `cutter_epoch_switch` | SQLite WAL 乐观锁世代切换/回滚与跨模块配置指纹失效传播 | `CLI publish` / `POST /api/epoch/switch` | `src/tbm_cutter_index/cutter_epoch_switch/` | `tests/test_cutter_epoch_switch.py` |
| `tbm_index_journal` | 哈希链审计凭证台账记录、摘要缓存与原子 JSON 替换导出 | `GET /api/journal/entries` / `POST /api/journal/export` | `src/tbm_cutter_index/tbm_index_journal/` | `tests/test_tbm_index_journal.py` |
| `cutter_hit_metrics` | 离线召回率、MRR、NDCG 与校准桶分片统计（空集安全保护） | `CLI eval` / `POST /api/eval/metrics` | `src/tbm_cutter_index/cutter_hit_metrics/` | `tests/test_cutter_hit_metrics.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 检修锁定与可预约档期边界重合 | 闭区间判定导致同一时刻被重复归属或漏放行 | 统一采用左闭右开半开区间 `[start, end)` 与严格区间交集判定 | `src/tbm_cutter_index/spall_abort_tombstone/service.py` | `tests/test_spall_abort_tombstone.py::TestSpallAbortTombstone::test_half_open_maintenance_window_boundary` |
| 并发发版/回滚窗口写入竞争 | 滞后请求无条件覆盖较新世代指针 | SQLite WAL `BEGIN IMMEDIATE` 校验 `expected_generation`，不匹配即回滚并拒绝 | `src/tbm_cutter_index/cutter_epoch_switch/service.py` | `tests/test_cutter_epoch_switch.py::TestCutterEpochSwitch::test_stale_generation_switch_rejected` |
| 极端岩石抗压与磨损异常放大原始 Logits | 直接 `exp(x)` 上溢为 `inf`/`nan` 或下溢成 `0/0` | 减局部最大值 `max(logits)` 的平移 LogSumExp 与在线 Softmax 重缩放 | `src/tbm_cutter_index/ring_life_scorer/service.py` | `tests/test_ring_life_scorer.py::TestRingLifeScorer::test_extreme_logits_logsumexp_stability` |
| 无相关真值或零命中检索查询评测 | 朴素 `hits / len(rel)` 与 `dcg / idcg` 触发除零异常 | 区分四类切片状态，返回 `0.0` 并单独统计空集分母数 | `src/tbm_cutter_index/cutter_hit_metrics/service.py` | `tests/test_cutter_hit_metrics.py::TestCutterHitMetrics::test_empty_hits_and_all_negative_no_div_zero` |
| 异常地层超压/超磨蚀或非标刀盘尺寸输入 | 未校准模型给出高置信放行 | 温度缩放校准配合自由能阈值与马氏/标准差 Z 距离双门限拒识 | `src/tbm_cutter_index/ring_life_scorer/service.py` | `tests/test_ring_life_scorer.py::TestRingLifeScorer::test_ood_work_order_rejected_and_ece_improves` |
| BM25 词项分与岩层余弦相似度量纲悬殊 | 直接相加被单路尺度垄断且受首屏位置偏差干扰 | 采用尺度无关的 RRF 秩融合与基于曝光位次的 IPS 逆倾向加权 | `src/tbm_cutter_index/cutter_window_match/service.py` | `tests/test_cutter_window_match.py::TestCutterWindowMatch::test_rrf_scale_invariance_and_ips_debias` |
| 单条工单评分与补齐拼批评分结果漂移 | 批内均值方差污染导致同一样本在不同批次得分改变 | 锁定预拟合参考均值/方差并对批内无效槽位做显式掩码隔离 | `src/tbm_cutter_index/ring_life_scorer/service.py` | `tests/test_ring_life_scorer.py::TestRingLifeScorer::test_batch_invariance_single_vs_padded_batch` |
| 策略参数更新或回滚后下游继续命中旧缓存 | 新旧索引段、召回参数与导出摘要错配 | 基于 `config_hash` 的级联失效注册与缓存键强校验，失配即强制重建 | `src/tbm_cutter_index/cutter_epoch_switch/service.py` | `tests/test_cutter_epoch_switch.py::TestCutterEpochSwitch::test_config_hash_invalidates_downstream_caches` |
| 早班临近开工但最优刀是另一班唯一可用刀，档期相撞 | 按输入顺序贪心“先到先得”会让偏好需求偷走不可替代需求，造成另一班必缺 | 默认 `SCARCITY_URGENCY`：按 `(人工优先级, 稀缺余量 m-q, 可行数 m, 领刀紧迫度, 截止时间, 档期起点, 序号, order_id)` 确定性排序，唯一来源工单先得争议刀，同等稀缺才由紧迫度决胜；逐刀半开冲突检查并输出 `contests` 审计；另提供 `URGENCY_FIRST`/`FIFO` 策略 | `src/tbm_cutter_index/cutter_transfer_reservation/service.py::arbitrate_and_allocate` | `tests/test_cutter_transfer_reservation.py::TestArbitrationPolicy::test_scarcity_policy_protects_sole_source_over_urgent_early_shift` |
| 寿命评分判拒或待复检的召回刀被预占 | 不合格/待复检刀流入调拨，现场换刀失败 | 预占可行集只接受 `decision == ACCEPT_FIT`；`REJECT_OOD` 与 `HOLD_FOR_INSPECTION` 进入 `excluded_candidates` 留痕 | `src/tbm_cutter_index/cutter_transfer_reservation/contracts.py` | `tests/test_cutter_transfer_reservation.py::TestArbitrationPolicy::test_blocked_life_decisions_are_never_eligible`、`TestTransferDemoEndToEnd` |
| 并发申领同一把刀的重叠档期 | 两个并发批次各自读到空闲后都插入预占，同一刀同时归属两单 | 整批查重/仲裁/插入在单个 SQLite `BEGIN IMMEDIATE` 事务内串行；`cutter_reservations` 上建半开重叠 `RAISE(ABORT)` 触发器兜底；线程并发测试断言唯一 owner | `src/tbm_cutter_index/wal_db.py`、`cutter_transfer_reservation/service.py` | `tests/test_cutter_transfer_reservation.py::TestReservationPersistenceAndConcurrency::test_concurrent_distinct_batches_single_owner_per_overlapping_cutter` |
| 同一工单重试时已预占刀被重新仲裁改换 | 重试导致调度结果漂移、现场领刀号不一致 | `order_id` 为主键与负载摘要幂等键：摘要一致直接重放已持久化预占行（`IDEMPOTENT_REPLAY`），摘要不同返回 409 并回滚 | `src/tbm_cutter_index/cutter_transfer_reservation/service.py::CutterTransferReservationService.reserve_batch` | `tests/test_cutter_transfer_reservation.py::TestReservationPersistenceAndConcurrency::test_batch_persists_and_retry_replays_identical_cutters`、`test_concurrent_retry_of_same_order_never_changes_cutter` |
| 档期边界相接（一班结束即另一班开始）被误判冲突 | 半开区间闭区间化导致同一刀无法在首尾相接的两班复用 | 统一复用 `half_open_overlaps` 严格不等式 `s1 < e2 and s2 < e1`，`end == start` 放行；触发器与仲裁器同一语义 | `src/tbm_cutter_index/spall_abort_tombstone/service.py` | `tests/test_cutter_transfer_reservation.py::TestArbitrationPolicy::test_half_open_boundary_touch_is_not_a_conflict`、`test_database_trigger_blocks_overlapping_reservation` |

## 4. 核心一致性与工程不变式
- **世代单调与传播一致性**：`epoch_meta.generation` 严格单调递增（每次切换或回滚加 1）；`config_hash` 由策略参数摘要计算得出，变更时同步写入 `module_cache_state` 并广播失效 `track_ring_inv_idx`、`cutter_window_match` 与 `tbm_index_journal` 缓存，防止跨世代混读。
- **幂等与确定性重放**：同一 `(cutter_id, event_seq, depot_code)` 若负载摘要一致则幂等跳过并计数；若负载摘要冲突则进入隔离区并标注 `DUPLICATE_KEY_CONFLICT`。所有排序均以确定性二次键 `cutter_id` 收敛。
- **故障安全隔离语义**：严重机械故障（`SEAL_OIL_LEAK`、`HUB_CRACK`、`BEARING_SEIZE`）标记为安全锁定墓碑，在世代回滚时仍保持阻断状态直至机务复检解除。
- **预占资格门限**：只有通过半开档期覆盖与检修墓碑过滤、且寿命校准结论为 `ACCEPT_FIT` 的滚刀可被预占；`REJECT_OOD`（判拒）与 `HOLD_FOR_INSPECTION`（待复检）一律排除并在响应中列出原因。
- **档期互斥与半开语义**：同一 `cutter_id` 的两条 `RESERVED` 预占，其档期区间若严格相交则禁止共存（服务层冲突跳过 + SQLite 重叠触发器双保险）；首尾相接（`[a,b)` 与 `[b,c)`）视为无交集，允许同一刀跨班复用。
- **仲裁确定性与稀缺优先**：批次内工单按 SPEC 4.3 的全序键排序，候选按融合分与 `cutter_id` 排序，所有平局均有 `order_id`/序号收敛；同一输入（含 `as_of` 与策略）在任意进程/批次重放得到相同分配，争议逐条写入 `contests` 并进入哈希链台账。
- **重试不改配**：`order_id` 是调拨工单幂等键；相同负载摘要的重试只重放既有预占行，不触发重新分配；不同负载摘要以 `409` 拒绝，保证调度员与现场持有的刀号稳定。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线自足运行，使用内置 SQLite WAL 与标准库 `ThreadingHTTPServer`，不依赖任何第三方 Python 包或外部网络权重服务。
- 调拨预占的仲裁为进程内确定性算法，并发安全不依赖分布式锁：同一批次的查重、仲裁与插入在单个 `BEGIN IMMEDIATE` 事务内完成，跨请求/跨进程的重叠档期互斥由 SQLite 单写锁串行化与库内重叠触发器共同保证；预占状态持久化于同一 WAL 库，重试以 `order_id + payload_digest` 幂等重放。
- 已知非目标范围：不包含跨机房分布式共识（如 Raft）或 GPU 张量并发推理；单机多进程并发写入通过 SQLite WAL `BEGIN IMMEDIATE` 锁串行化协调。
