# `tbm_cutter_index` 模块契约与数学规格说明

## 1. 数据输入契约与空值哨兵清单

### 1.1 滚刀磨损增量事件 (`CutterWearDelta`)
| 字段 | 类型 | 单位/约束 | 说明 |
|---|---|---|---|
| `cutter_id` | `str` | 非空字符串，保留前导零 | 滚刀编号（如 `"0042-C01"`），禁止转为整数 |
| `event_seq` | `int` | `>= 1` | 车间采集序号 |
| `depot_code` | `str` | 非空字符串 | 机务段/仓库编码（如 `"DEPOT-03"`） |
| `cutter_type` | `str` | `center_twin` / `face_single` / `gage_cutter` | 盘形滚刀安装位型 |
| `ring_diameter_mm` | `float` | `[380.0, 560.0]` | 刀圈外径（mm） |
| `blade_width_mm` | `float` | `[12.0, 32.0]` | 刀刃宽度（mm） |
| `track_radius_mm` | `float` | `[120.0, 4200.0]` | 刀盘安装轨距半径（mm） |
| `wear_mm` | `float` | `[0.0, 45.0]` | 累计径向磨损量（mm） |
| `ucs_mpa` | `float` | `[5.0, 320.0]` | 适配岩石单轴抗压强度（MPa） |
| `quartz_pct` | `float` | `[0.0, 1.0]` | 适配岩体石英含量比例 |
| `cai_abrasivity` | `float` | `[0.1, 6.5]` | 岩石 Cerchar 磨蚀指数 |
| `avail_start` | `int` | Unix 秒，`avail_start < avail_end` | 可调拨档期半开区间起点 `[avail_start, avail_end)` |
| `avail_end` | `int` | Unix 秒 | 可调拨档期半开区间终点 |

### 1.2 空值哨兵与异常隔离原因码
集中定义的空值哨兵集合（不区分大小写）：`{"", "-", "--", "n/a", "na", "null", "none", "未知", "待检", "tbd", "nan", "inf", "-inf"}`。
任何数值字段命中哨兵均不可强转为 `0.0`，必须写入隔离列表并附带对应原因码：
- `NULL_SENTINEL_VALUE`：数值字段命中空值哨兵
- `INVALID_NUMERIC_FORMAT`：非合法浮点数或非有限值（`NaN`/`Inf`）
- `PHYSICAL_RANGE_VIOLATION`：尺寸、磨损或抗压强度超出物理包络区间
- `INVALID_HALF_OPEN_WINDOW`：`avail_start >= avail_end`
- `DUPLICATE_IDEMPOTENT_SKIP`：幂等键与负载摘要均完全一致的重复事件
- `DUPLICATE_KEY_CONFLICT`：同一幂等键 `cutter_id@event_seq#depot_code` 但负载摘要不同

## 2. 检索、校准与评测数学定义

### 2.1 多路召回 RRF 与 IPS 加权
给定词项检索 BM25 得分序列与岩层特征向量余弦相似度序列，先分别按 `(-score, cutter_id)` 降序得到严格排名 $\text{rank}_{\text{bm25}}(d) \ge 1$ 与 $\text{rank}_{\text{vec}}(d) \ge 1$，倒数秩融合得分为：
$$\text{RRF}(d) = \frac{w_{\text{bm25}}}{k + \text{rank}_{\text{bm25}}(d)} + \frac{w_{\text{vec}}}{k + \text{rank}_{\text{vec}}(d)}$$
当启用曝光位置偏置纠偏时，对历史复用位次 $p_d \ge 1$ 施加逆倾向因子 $(p_d)^{\gamma}$，其中 $\gamma \in [0, 1]$，确保尾部高适配滚刀不被头部高频常用刀永久掩盖。

### 2.2 半开检修窗口与墓碑过滤
请求安装窗口 $[r_s, r_e)$ 与滚刀可调拨窗口 $[a_s, a_e)$、检修锁定窗口 $[l_s, l_e)$ 均遵循左闭右开语义：
- 档期覆盖条件：$a_s \le r_s$ 且 $r_e \le a_e$
- 检修冲突条件：$r_s < l_e \land l_s < r_e$；当 $r_s = l_e$ 或 $r_e = l_s$ 时判定为无交集放行。

### 2.3 平移 LogSumExp、批不变标准化与 OOD 自由能
对特征向量 $\mathbf{x} \in \mathbb{R}^6$ 使用预拟合参考统计量 $(\boldsymbol{\mu}_{\text{ref}}, \boldsymbol{\sigma}_{\text{ref}})$ 执行逐样本独立标准化：
$$z_j = \frac{x_j - \mu_{\text{ref},j}}{\sqrt{\sigma_{\text{ref},j}^2 + \varepsilon}}$$
在批处理推理中通过显式掩码 `mask[i] in {0, 1}` 隔离补齐位，绝对禁止跨样本计算批均值/方差，保证单条推理与拼批推理的最大绝对误差 `< 1e-9`。

对类别原始分数 $\mathbf{s} = (s_1, \dots, s_C)$ 与温度系数 $T > 0$，设 $m = \max_c (s_c / T)$：
$$\text{LogSumExp}(\mathbf{s} / T) = m + \ln \sum_{c=1}^{C} \exp\left(\frac{s_c}{T} - m\right), \quad p_c = \frac{\exp(s_c/T - m)}{\sum_{j=1}^{C} \exp(s_j/T - m)}$$
自由能得分 $E(\mathbf{s}) = -T \cdot \text{LogSumExp}(\mathbf{s}/T)$；若 $E(\mathbf{s}) > \tau_E$ 或标准差距离 $\max_j |z_j| > \tau_z$，判定为领域外工单（`REJECT_OOD`）。

### 2.4 空集安全检索评测指标
针对单条查询真值集合 $R$ 与检索返回序列 $H_K$：
- 若 $|R| = 0$ 且 $|H_K| = 0$：标记 `EMPTY_BOTH`，各项指标记 `0.0`，不计入有效均值分母；
- 若 $|R| = 0$ 且 $|H_K| > 0$：标记 `NO_RELEVANT_GT`，Recall/NDCG/MRR 记 `0.0` 并累加 `no_relevant_queries`；
- 若 $|R| > 0$ 且 $|H_K| = 0$：标记 `EMPTY_HITS`，Recall/NDCG/MRR 记 `0.0` 并累加 `empty_hit_queries`（计入可评测查询分母）。
- 有效查询的 $\text{NDCG}@K = \frac{\text{DCG}@K}{\text{IDCG}@K}$，其中 $\text{IDCG}@K > 0$ 由 $|R| > 0$ 保证。

## 3. 乐观锁与配置指纹传播契约
- SQLite WAL 事务使用 `BEGIN IMMEDIATE` 获取写锁，核验 `UPDATE epoch_meta SET active_epoch=?, generation=generation+1, config_hash=? WHERE id=1 AND generation=?`；影响行数为 `0` 时抛出 `StaleGenerationError`（HTTP `409`）。
- 策略配置指纹 `config_hash` 为政策关键参数规范 JSON 的 SHA-256 前 16 位十六进制串。切换/回滚或策略变更后，同步更新 `module_cache_state` 并失效下游模块内存缓存。

## 4. 调拨工单批量预占契约 (`cutter_transfer_reservation`)

### 4.1 调拨工单 `TransferOrder` 输入字段
| 字段 | 类型/约束 | 说明 |
|---|---|---|
| `order_id` | `str`，非空，批次内唯一 | 调拨工单号，同时是幂等键；数字入参按字符串保形 |
| `shift_code` | `str`，可空 | 班次编码（如 `EARLY_SHIFT`/`MID_SHIFT`），仅用于审计与争议记录 |
| `cutter_type` | 枚举 `center_twin`/`face_single`/`gage_cutter`（兼容中文/别名） | 目标安装位型，作为 BM25 词项而非硬过滤 |
| `slot_start` / `slot_end` | Unix 秒，`0 <= slot_start < slot_end` | 用刀档期半开区间 `[slot_start, slot_end)` |
| `required_qty` | `int`，`1..10000` | 需求数量（同一工单需多把不同刀） |
| `latest_pickup_at` | Unix 秒，`>= 0` | 最晚领刀时间，紧迫度仲裁维度 |
| `target_ucs_mpa` / `target_quartz_pct` / `target_cai` / `target_track_radius_mm` / `target_blade_width_mm` | 有限数；`quartz ∈ [0,1]`，其余 `> 0` | 目标地层与刀盘几何，透传检索与寿命评分；极端值不在此拦截，由 OOD 门限判拒 |
| `text` | `str`，可空 | 检索词；缺省时由位型与目标参数生成规范词串 |
| `priority` | `int`，默认 `0` | 人工调度优先级，越大越先仲裁 |
| `recall_top_k` | `int`，可空 | 单工单召回深度；预占默认取 `max(segment.doc_count, policy.reservation.recall_top_k)` 以看到完整可行集 |

输入同时接受别名键（`work_order_id`/`wo_id`、`req_start`/`req_end`、`qty`、`pickup_deadline`、`ucs_mpa` 等）；规范化后的规范 JSON（`sort_keys`、紧凑分隔）SHA-256 前 16 位为 `payload_digest`。

### 4.2 召回—寿命门限与可行集
每张工单复用既有链路：`CutterWindowMatchService.search`（RRF 融合 + 档期覆盖 + 墓碑检修窗过滤，`top_k` 取全段文档数）→ `RingLifeScorerService.score_batch`（批不变校准评分）。候选刀只有 `decision == ACCEPT_FIT` 进入预占可行集；以下结论一律不得预占，并在结果 `excluded_candidates` 中留痕：
- `REJECT_OOD`：寿命评分判拒（领域外地层/几何），标签“寿命评分判拒”；
- `HOLD_FOR_INSPECTION`：待复检（`INCOMPATIBLE` 或高磨损风险高置信），标签“待复检”。

每单输出 `reserved_cutter_ids`（按分配秩排序的刀号）、`reserved_qty`、`shortage_qty = max(0, required_qty - reserved_qty)` 与 `fulfillment_status ∈ {FULLY_RESERVED, PARTIALLY_RESERVED, NO_CUTTER_AVAILABLE}`。

### 4.3 档期相撞仲裁（稀缺性优先、紧迫度兜底）
设工单 $o$ 的门限后可行集大小为 $m_o$、需求数量为 $q_o$，当前裁决时刻为 `as_of`（默认 `time.time()`，样例/测试显式传入保证确定性）。默认策略 `SCARCITY_URGENCY` 的工单排序键（字典序升序，全部键均确定性收敛）：

$$
K(o)=\big(-p_o,\; m_o-q_o,\; m_o,\; t^{\text{pickup}}_o-a,\; t^{\text{pickup}}_o,\; s_o,\; \text{seq}_o,\; \text{order\_id}_o\big)
$$

其中 $p_o$ 为人工优先级，$m_o-q_o$ 为**稀缺余量**（可行刀数减去需求数，越小越不可替代；负值表示连需求都无法满足），$t^{\text{pickup}}_o-a$ 为距最晚领刀的剩余秒数（越小越紧迫），$s_o$  为档期起点，`seq` 为批次提交序号。仲裁按该顺序逐单、逐候选（候选按 `(-final_fusion_score, cutter_id)` 排序）分配；分配前用半开严格交集
$\text{overlap}([s_1,e_1),[s_2,e_2)) \iff s_1<e_2 \land s_2<e_1$
检查该刀在历史已提交预占与本批次已分配区间上的占用；相撞候选跳过并写入 `contests`（含 `cutter_id`、双方 `order_id`/班次/档期、持有方来源 `EXISTING_RESERVATION`/`BATCH_ALLOCATION`）。

对题述场景的裁决语义：早班的最优刀 $X$ 若同时是另一班**唯一**可行刀，则另一班 $m-q=0$ 且 $m=1$，排序先于早班（其 $m-q\ge 1$），$X$ 判给不可替代的班次（分配原因 `SCARCITY_SOLE_SOURCE_PROTECTED`）；早班改配次优可用刀（`NEXT_BEST_AVAILABLE`）。仅当两单稀缺等级相同（同为唯一来源或同等余量）时，紧迫度（早班临近开工/领刀时限）才决定归属。备选策略：`URGENCY_FIRST` 以紧迫度为第一排序键（早班可赢得争议刀）；`FIFO` 严格按批次顺序。策略由请求体 `strategy` 或 `configs/tbm_index_policy.json -> reservation.arbitration_strategy` 选择。

### 4.4 持久化、并发互斥与重试幂等
- 新表 `transfer_orders(order_id PK, batch_id, shift_code, cutter_type, payload_digest, payload_json, required_qty, slot_start, slot_end, latest_pickup_at, priority, created_at, first_seen_at)` 与 `cutter_reservations(reservation_id PK, order_id FK, cutter_id, batch_id, slot_start, slot_end, latest_pickup_at, life_decision, life_reason_code, fusion_score, allocation_rank, status, arbitration_reason, created_at, updated_at)`；`status ∈ {RESERVED, RELEASED}`，`reservation_id = RES-{order_id}-{cutter_id}`。
- 整批“查重/重放判定 → 装载全部活跃预占 → 仲裁 → 插入”在单个 `BEGIN IMMEDIATE` 事务内完成；并发批次在 SQLite WAL 单写锁上串行，后到事务可见先提交结果。库内触发器 `trg_cutter_reservation_overlap_insert/update` 对同 `cutter_id` 的两条 `RESERVED` 行强制执行半开重叠检查并 `RAISE(ABORT,'RESERVATION_SLOT_OVERLAP')`，作为防御性兜底（服务层将其转译为 `ReservationSlotConflictError` / HTTP `409 RESERVATION_SLOT_CONFLICT`）。
- **重试不变式**：同一 `order_id` 已存在且 `payload_digest` 一致时，直接重放该单已持久化的 `RESERVED` 行（`replayed=true`、`idempotency=IDEMPOTENT_REPLAY`），不重新仲裁、不新增/改配刀号；同一批次内重复 `order_id` 在入参校验阶段拒绝（`400 INVALID_REQUEST`）。同 `order_id` 但摘要不同抛 `OrderPayloadConflictError`（HTTP `409 ORDER_PAYLOAD_CONFLICT`），事务回滚。
- 每批成功后向哈希链台账追加 `TRANSFER_RESERVATION_BATCH` 事件（含 summary、每单刀号/缺额/重放标志与 contests），台账链校验不变。

### 4.5 HTTP 接口与错误码
| 方法/路径 | 说明 |
|---|---|
| `POST /api/transfer/reserve` | 批量预占主接口；请求体 `{batch_id?, as_of?, strategy?, orders:[TransferOrder...]}`；兼容别名路径 `/api/transfer/orders/reserve`、`/api/transfer/batch`、`/api/reservations/batch`、`/api/reservations` |
| `GET /api/transfer/orders?order_id=...` | 取工单规范化字段与其全部预占行；不存在 `404 ORDER_NOT_FOUND` |
| `GET /api/transfer/reservations` | 列出全部 `RESERVED` 预占行 |

响应 `TransferBatchResult`：`{batch_id, as_of, arbitration_strategy, epoch_id, config_hash, summary{order_count, fully_reserved_orders, partial_orders, no_cutter_orders, reserved_cutter_count, required_cutter_count, total_shortage_qty, contested_claims, replayed_orders}, contests[], results[OrderReservationResult]}`。

错误映射：输入契约错误（缺字段、半开窗非法、数量非法、枚举/数值非法、空批次）→ `400 INVALID_REQUEST`（`TransferOrderValidationError` 为 `ValueError` 子类）；JSON 解析失败 → `400 INVALID_JSON`；工单负载冲突 → `409 ORDER_PAYLOAD_CONFLICT`；档期重叠兜底触发 → `409 RESERVATION_SLOT_CONFLICT`；世代乐观锁失效沿用 `409 STALE_GENERATION_CONFLICT`。CLI 入口为 `python -m tbm_cutter_index.cli reserve --input <file.json>` 与 `transfer-demo --data-dir sample_data`。
