# 数据契约与接口规范

## 1. 配置文件契约

- `configs/dispatch_policy.json`：定义当前成熟窗版本（`window_version`）、历史特征截断时间（`cutoff_timestamp`）、路程油费参数（`route_cost`）、温度缩放与 OOD 门限（`noshow_calibration`）、三路融合与 IPS 参数（`ranking`）、机型多样性约束（`fleet_mix`）及县域台次/补贴预算（`county_balance`）。
- `configs/machinery_catalog.json`：定义合法机型目录（`combine_harvester`、`grain_dryer`、`grain_hauler`）的油耗、小时作业效率、指导单价以及县域下辖各乡镇坐标与抢收权重。

## 2. 候选派单输入契约

单条候选记录位于 `candidates` 数组中，必填字段如下：

| 字段名 | 类型 | 约束说明 |
|---|---|---|
| `order_id` | string | 批次内唯一，重复记录转入 `quarantined_orders`（`DUPLICATE_ORDER_ID`） |
| `crew_id` / `crew_name` | string | 非空跨区机队编号与名称 |
| `machine_type` | string | 必须存在于 `machinery_catalog.json` 允许机型列表 |
| `township_id` | string | 必须存在于县域乡镇目录 |
| `origin_lat` / `origin_lon` / `target_lat` / `target_lon` | float | 纬度 ∈ `[-90, 90]`，经度 ∈ `[-180, 180]` |
| `area_mu` / `yield_kg_per_mu` / `unit_fee_cny` | string / Decimal | 面积与亩产须严格大于 `0`，按 `0.01` 最小刻度 `ROUND_HALF_UP` 量化 |
| `window_start` / `window_end` | ISO-8601 string | 必须携带时区偏移，构成半开区间 `[window_start, window_end)` 且 `window_end > window_start` |
| `rain_probability` / `prior_cancel_rate` | float | 须位于 `[0.0, 1.0]` |
| `exposure_rank` | int | 历史曝光位置，须 `>= 1` |

## 3. 依赖拓扑与版本传播

7 个独立子包构成严格无环依赖图（DAG）：

`harvest_task_intake` → `route_cost_estimator` → `noshow_calibrator` → `crop_window_ranker` → `fleet_mix_reranker` → `county_balance_guard` → `tractor_dispatch_log`

M8 `subsidy_quota` 为编排层下游裁定模块：消费 M1 的时间窗/面积、M2 的转场时长与作业工时、M5 的重排分与派单顺序、M6 的乡镇配额目标，在 `pipeline.FarmMachineryDispatchPipeline.run_dispatch` 中于 M6 之后、M7 快照落库之前执行；其台账表与 M7 共用同一 SQLite WAL 数据库但表结构独立。

- 当调用 `POST /api/v1/policy/update` 或 CLI `update-policy` 更新 `window_version` / `calibration_version` / `temperature` 时，新版本立即写入 SQLite WAL `policy_versions` 表并停用旧版本。
- 后续派单读取最新版本号与哈希并透传至 `fleet_mix_reranker` 缓存键，确保参数变化后旧缓存自动失效并重新计算；进程重启后从 SQLite 恢复激活版本状态。

## 4. 状态码与故障退化约定

- `OK`：存在合法且通过 OOD 门限的候选单，完成精排、重排与配额守恒校验。
- `EMPTY_CANDIDATES`：输入候选为空或全部被脏单隔离；不抛异常，返回空派单列表与安全指标 `0.0`。
- `ALL_OOD_REJECTED`：所有合法候选均触发 OOD 拒识门限；保留 `ood_rejected_order_ids` 追溯列表。
- `NO_POSITIVE_LABELS`：离线排序评估中无正样本（全负桶），`ndcg_at_k`、`pr_auc`、`macro_f1` 显式置 `0.0` 且 `empty_query_count = 1`。

## 5. SQLite WAL 与原子导出规范

- 数据库初始化强制开启 `PRAGMA journal_mode = WAL` 与 `PRAGMA foreign_keys = ON`，核心表包括 `policy_versions`、`dispatch_batches`、`dispatch_items` 与 `township_allocations`。
- 快照导出先写入目标同目录隐藏临时文件，调用 `flush()` 与 `os.fsync()` 落盘后通过 `os.replace()` 原子替换，并返回含 `sha256` 与 `byte_size` 的回执。

## 6. 补贴亩数额度落实与跨乡借调契约（M8 `subsidy_quota`）

### 6.1 额度配置来源与优先级

- 策略配置 `configs/dispatch_policy.json` 的 `subsidy_quota` 段定义裁定参数：`default_scope_id`、`feasibility_buffer_minutes`（完工安全余量）、`borrow_max_distance_km`（借调距离上限，默认 60）、`allow_neighbor_borrow`、`allow_partial_grant`（默认 false，整单获批/驳回）、`reserve_lender_own_demand`（默认 true，借调前保留出借方本乡同窗可行需求）。
- 额度池（每作用域 `scope_id` 下每乡镇的 `quota_mu`）来源优先级：
  1. `POST /api/v1/dispatch/rank` 请求体中的 `subsidy_quota` 段（`{scope_id, townships:[{township_id, subsidy_mu, township_name?}]}`，也接受映射形式 `township_quota_mu`）；
  2. CLI `rank --quota` 配额文件中各乡镇的 `subsidy_mu` / `quota_mu` 显式字段（`scope_id` 可选）；
  3. 回退 M6 `county_balance_guard` 按权重最大余额法分摊出的 `allocated_subsidy_mu`。
- 未显式给出额度的乡镇一律用 M6 分摊目标补齐；所有亩数按 `0.01` 刻度 `ROUND_HALF_UP` 量化。

### 6.2 rank 回执 `subsidy_allocation` 段

`POST /api/v1/dispatch/rank` 与 CLI `rank` 的响应在既有 `fleet_mix`、`county_balance` 之外新增 `subsidy_allocation`：

| 字段 | 说明 |
|---|---|
| `batch_id` / `idempotency_key` / `scope_id` | 批次、幂等键（默认等于 `batch_id`）、额度作用域 |
| `status_code` | `SUBSIDY_ALL_APPROVED` / `SUBSIDY_QUOTA_CONSTRAINED` / `SUBSIDY_EMPTY_BATCH` / `SUBSIDY_DRY_RUN`（`persist=false`） |
| `idempotent_replay` | 同批重试命中幂等台账时为 `true`，并带 `original_allocated_at` |
| `decisions[]`（别名 `orders`） | 逐单结论：`order_id`、`township_id`、`requested_mu`、`approved_mu`、`decision`（`APPROVED`/`PARTIAL`/`REJECTED`）、`rerank_position`（额度约束重排名次）、`feasibility`（`feasible`、`required_hours`、`slack_minutes`、`deadline`、`reason_code`）、`quota_sources[]`、`reject_reason_code`、`lifecycle_stage` |
| `quota_sources[]` | 每条额度来源：`source_township_id`、`source_township_name`、`source_type`（`own_township` / `neighbor_borrow`）、`mu`、`distance_km` |
| `borrow_ranges[]`（别名 `borrow_adjudications`） | 借入乡→出借乡裁定：`lender_quota_mu`、`lender_occupied_mu`、`lender_own_feasible_demand_mu`、`reserved_for_lender_mu`、`lendable_mu`（=`max_borrowable_mu`，可借范围）、`requested_borrow_mu`、`adjudicated_borrow_mu`（=`granted_borrow_mu` 实际借调）、`within_distance_scope`、`borrow_allowed`、`reason` |
| `township_quota_balances[]`（别名 `balances`） | 每乡 `quota_mu` / `occupied_mu` / `available_mu` / `own_feasible_demand_mu` / `own_approved_mu` / `borrowed_in_mu` / `borrowed_out_mu` |
| `totals` | `requested_mu`、`approved_mu`、`own_source_mu`、`borrowed_mu`、`rejected_mu`、`quota_mu`、`occupied_mu`、`available_mu` |
| `approved_order_ids` / `rejected_order_ids` / `rerank_order` | 获批单、未足额获批单、额度约束下重排顺序 |
| `conservation_verified` | 来源行亩数合计 == 获批亩数合计且各乡占用 ≤ 额度 |

`fleet_mix.items[].subsidy_decision / subsidy_approved_mu / subsidy_quota_sources / subsidy_feasible / subsidy_reject_reason` 同时回注到既有精排条目，便于原接口消费方直接看到每张单的补贴结论与来源。

### 6.3 裁定算法

1. **可行性门**：`required_hours = estimated_transit_min/60 + estimated_work_hours`（转场时长复用 M2 含延误先验的估计，作业工时 = 面积 / 机型 `work_mu_per_hour`）；以批次 `dispatch_time` 为派单时刻，`slack_minutes = (window.end - (dispatch_time + required_hours 小时))` 减去 `feasibility_buffer_minutes`；`slack < 0` 判 `HARVEST_WINDOW_UNREACHABLE`，不占额度、不参与借调需求。
2. **额度约束重排键**：可行优先 → `slack_minutes` 升序（越临近期限越先）→ M5 `diversity_adjusted_score` 降序 → `order_id` 字典序。
3. **本乡优先**：每乡先在自身池余量内按重排顺序满足本乡可行单（量子化填充）；整单模式下若最终无法足额，回滚该单已取额度并判 `SUBSIDY_QUOTA_EXHAUSTED`。
4. **借调范围**：出借乡可借上限 = `max(0, 初始可用 − 本乡同窗可行需求)`（`reserve_lender_own_demand=true`），并要求借入/出借乡球面距离 ≤ `borrow_max_distance_km`；缺额单按重排顺序、按距离升序逐源填充，可跨多乡凑单，每条来源落账。

### 6.4 幂等、并发与撤单

- 新表：`subsidy_quota_pools`（`(scope_id, township_id)` 主键）、`subsidy_batch_allocations`（`idempotency_key` 主键，默认 `batch_id`，存完整回执 JSON）、`subsidy_order_grants`（`UNIQUE(idempotency_key, order_id)`，含生命周期阶段）、`subsidy_grant_sources`、`subsidy_cancellation_records`。
- 分配事务以 `BEGIN IMMEDIATE` 串行化写者，事务内完成读池 → 纯函数计划 → 写授予/来源 → Decimal 精确增量更新 `occupied_mu` → 超占断言；进程内 `threading.Lock` 覆盖同进程多线程，SQLite 写锁 + `busy_timeout` 覆盖多进程。任何提交点满足 `occupied_mu <= quota_mu`。
- 撤单端点 `POST /api/v1/dispatch/cancel`（CLI `cancel-order`）：依据授予 `lifecycle_stage` 与报文 `dispatched` / `departure_time` 裁定：
  - 已出车（`DISPATCHED` 或显式已出车）→ `QUOTA_RETAINED_AFTER_DEPARTURE`，登记撤单事件但**不释放**原额度，阶段置 `CANCELLED_RETAINED`；
  - 待发（`GRANTED`）→ `QUOTA_RELEASED_BEFORE_DEPARTURE`，按 `subsidy_grant_sources` 逐乡精确回补，阶段置 `CANCELLED_RELEASED`；
  - 重复撤单返回 `QUOTA_ALREADY_RELEASED` / 保留口径，不重复动账；找不到授予返回 `GRANT_NOT_FOUND` 仅登记。
- 出车登记 `POST /api/v1/dispatch/depart`（CLI `mark-departed`）将 `GRANTED → DISPATCHED`。
- 查询：`GET /api/v1/subsidy/quota`、`GET /api/v1/subsidy/allocation?batch_id=`、`GET /api/v1/subsidy/cancellations`；额度初始化 `POST /api/v1/subsidy/quota`。
