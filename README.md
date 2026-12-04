> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 农忙跨区农机作业重排引擎（`farm_machinery_rerank`）

面向县域农机合作社调度员的夏收跨区农机派单精排、机型多样性重排、乡镇配额守恒与**补贴亩数额度落实 / 跨乡借调裁定**后端服务。系统完全基于 **Python 3.11 纯标准库** 实现，零第三方依赖，内置 `argparse` CLI、`http.server.ThreadingHTTPServer` HTTP API 与 `sqlite3` WAL 版本台账。

## 适用场景与核心能力

在小麦抢收农忙季，县域合作社需要综合考虑地块成熟窗口、跨区转场油费/过路费、农机手爽约风险以及联合收割机/移动烘干车/田间运粮车的协同机型配比。本引擎完成以下八段式流水线：

1. **派单接入与脏单隔离（`harvest_task_intake`）**：解析半开成熟时间窗 `[start, end)`，使用 `Decimal` 精确累计作业亩数、预估总产与作业费用，隔离倒挂时间窗、负亩数、未知机型和重复单号。
2. **转场路程与油费估算（`route_cost_estimator`）**：基于 Haversine 球面距离与公路迂回系数估算油费与跨县过路费，并严格按历史时间窗与 Out-of-Fold 方式拟合路线延误先验，杜绝未来数据穿越。
3. **爽约风险温度缩放校准与 OOD 拒识（`noshow_calibrator`）**：按历史样本拟合最优温度参数降低 ECE，对极端跨省/超负荷离群单执行显式 OOD 拒识。
4. **多路异构融合精排与位置去偏（`crop_window_ranker`）**：对成熟紧迫度、转场经济性、履约可靠度三路异构信号做分位数/RRF 融合，并引入 IPS 逆倾向加权提升尾部高质农机手曝光机会；在空候选集或全负样本桶下返回约定状态码，不发生除零异常。
5. **机型多样性重排与版本缓存门禁（`fleet_mix_reranker`）**：平衡联合收割机、烘干车、运粮车配比下限并惩罚连续同机型；内置多阶段 DAG 环检测与基于「代码版本 + 策略哈希 + 成熟窗版本 + 校准哈希」的自动失效缓存。
6. **县域乡镇配额守恒校验（`county_balance_guard`）**：使用最大余额法分配各乡镇农机台次与补贴亩数配额，保证分摊总和精确等于总额，并输出缺口/超额调剂建议。
7. **版本台账持久化与原子导出（`tractor_dispatch_log`）**：在 SQLite WAL 中持久化激活的成熟窗版本、校准参数哈希、派单明细和乡镇配额记录，支持临时文件 + `fsync` + `os.replace` 原子 JSON 快照导出。
8. **补贴亩数落实与跨乡借调裁定（`subsidy_quota`）**：在精排回执上逐单落实补贴亩数，回执明示每张单是否获批、获批亩数与额度来源（本乡 / 邻乡借调）；同一 `batch_id` 重试幂等回放、不重复占额度；多批并发在 `BEGIN IMMEDIATE` 事务内完成读余量—裁定—落账，占用永不超过可用量；晚到撤单按出车状态裁定（已出车仍占原额度，出车前才释放）；对临近收割期限缺额度的单，依据「借入单与出借方本乡同窗待派单两边还能不能赶上作业」的时间可行性裁定可借范围，最终回执以额度约束下的重排结果为准。

## 快速运行

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 正常数据与脏数据演示

```bash
# 正常跨区收割派单全链路重排并导出原子快照
PYTHONPATH=src python3 -m farm_machinery_rerank \
  --db ./data/demo.sqlite3 \
  rank \
  --input sample_data/wheat_harvest_requests.json \
  --quota sample_data/county_township_quotas.json \
  --export-json ./data/exports/run_normal.json

# 脏数据与极端 OOD 样本隔离演示
PYTHONPATH=src python3 -m farm_machinery_rerank \
  --db ./data/demo.sqlite3 \
  rank \
  --input sample_data/dirty_dispatch_batch.json

# 跨乡借调补贴裁定演示：东关紧窗单本乡额度不足，向有余量且本乡同窗
# 待派单需求已被保留的柳林借调；500 亩无法在窗内完成的单被可行性门拒绝
PYTHONPATH=src python3 -m farm_machinery_rerank \
  --db ./data/borrow.sqlite3 \
  rank \
  --input sample_data/subsidy_borrow_batch.json \
  --quota sample_data/subsidy_borrow_quotas.json

# 查看补贴额度池占用 / 可用；登记出车；送达晚到撤单（已出车额度保留）
PYTHONPATH=src python3 -m farm_machinery_rerank --db ./data/borrow.sqlite3 quota-state --scope sample-borrow-2026w23
PYTHONPATH=src python3 -m farm_machinery_rerank --db ./data/borrow.sqlite3 mark-departed --order-id ORD-BORROW-LL-01
PYTHONPATH=src python3 -m farm_machinery_rerank --db ./data/borrow.sqlite3 cancel-order --order-id ORD-BORROW-LL-01 \
  --record-id CAN-LATE-001 --reason "晚到撤单（已出车，额度保留）"

# 更新成熟窗版本与校准参数（持久化写入 SQLite 并使下游缓存失效）
PYTHONPATH=src python3 -m farm_machinery_rerank \
  --db ./data/demo.sqlite3 \
  update-policy \
  --window-version wheat-maturation-2026-w24 \
  --temperature 2.15
```

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m farm_machinery_rerank serve --host 127.0.0.1 --port 8000
```

或使用 Docker Compose 映射宿主机 `18330` 端口：

```bash
docker compose up --build
```

可用端点：
- `GET /healthz`：健康检查与 SQLite WAL / 激活版本状态
- `GET /routes`：列出全部 HTTP 路由
- `POST /api/v1/intake`：候选派单接入与脏单隔离校验
- `POST /api/v1/dispatch/rank`：执行全链路精排重排、配额守恒、**补贴亩数落实与跨乡借调裁定**并写入台账；回执 `subsidy_allocation` 段逐单给出 `decision`（`APPROVED`/`PARTIAL`/`REJECTED`）、`approved_mu`、`quota_sources`（本乡 / 借调来源乡镇与亩数）、可行性余量、`borrow_ranges` 可借范围与乡镇额度账
- `POST /api/v1/dispatch/calibrate`：按历史数据重新拟合温度校准参数
- `POST /api/v1/policy/update`：更新成熟窗版本、校准参数或策略配置
- `GET /api/v1/dispatch/ledger`：查询最近派单台账与激活版本记录
- `POST /api/v1/dispatch/export`：原子导出指定批次的 JSON 快照
- `GET /api/v1/subsidy/quota?scope_id=...` / `POST /api/v1/subsidy/quota`：查询或初始化县域各乡镇补贴亩数额度池（占用 / 可用 / 是否超占）
- `GET /api/v1/subsidy/allocation?batch_id=...`：按批次回放补贴裁定回执（重试幂等结果）
- `POST /api/v1/dispatch/depart`：登记农机出车，出车后额度锁定
- `POST /api/v1/dispatch/cancel`：送达撤单记录；`dispatched=true` 或已登记出车时 `QUOTA_RETAINED_AFTER_DEPARTURE`（额度保留），出车前撤单 `QUOTA_RELEASED_BEFORE_DEPARTURE`（释放回池）
- `GET /api/v1/subsidy/cancellations?order_id=...`：查询撤单裁定流水

### 补贴亩数额度语义（M8）

- **额度来源**：rank 回执的 `subsidy_allocation.decisions[].quota_sources` 逐条记录 `own_township`（订单所属乡镇本乡配额）与 `neighbor_borrow`（邻乡借调配额，含距离）；`township_quota_balances` 给出每乡 `quota_mu / occupied_mu / available_mu / borrowed_in_mu / borrowed_out_mu`。
- **幂等重试**：补贴批次以 `batch_id` 为幂等键写入 `subsidy_batch_allocations`；同一批重试直接回放首次回执（`idempotent_replay=true`），`subsidy_order_grants` / `subsidy_grant_sources` 不重复落账、池占用不重复增加（派单台账 `dispatch_batches` 仍按调用记录运行历史）。
- **并发守恒**：分配在 `BEGIN IMMEDIATE` 事务内完成「读最新池账面 → 纯函数裁定 → 写授予/来源 → 增量更新占用 → 超占断言」，配合进程内锁与 `busy_timeout`，多线程 / 多进程同时提交时总占用恒不超过额度。
- **晚到撤单**：授予生命周期为 `GRANTED`（待发）→ `DISPATCHED`（已出车）→ 撤单终态。已出车（或撤单报文带 `dispatched=true` / `departure_time`）的单撤单只登记事件，原额度继续占用；待发单撤单按来源行精确回补各乡池余量。
- **可借范围裁定**：先按 `派单时刻 + 转场时长（含延误先验）+ 作业工时` 与成熟窗关闭端点计算每单 `slack_minutes`，不可达单直接 `HARVEST_WINDOW_UNREACHABLE` 拒绝且不占额度；额度约束重排以「可行优先、余量最紧优先、M5 精排分兜底」排序；本乡额度优先，邻乡可借上限 = 出借乡初始可用 − 其本乡同窗**可行**待派需求（可由 `subsidy_quota.reserve_lender_own_demand` 关闭），并受 `borrow_max_distance_km` 距离范围约束。`borrow_ranges` 输出每对借入/出借乡的裁定上限与实际借调亩数。

## 文档索引

- 模块架构与陷阱验证表：`docs/DEPTH.md`
- 接口契约与数据规范：`docs/SPEC.md`
