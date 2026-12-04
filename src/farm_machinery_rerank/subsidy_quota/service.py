"""补贴亩数额度台账服务（SQLite WAL，幂等 + 并发守恒 + 撤单生命周期）。

线程 / 多进程安全要点：

* 每次操作打开独立连接；分配事务使用 ``BEGIN IMMEDIATE`` 立即取得写锁，
  在同一事务内完成「读最新池账面 -> 纯函数裁定 -> 写授予与来源 -> 更新占用」，
  因此两个批次同时提交时，后到事务看到的是前一事务已提交的占用，
  任何提交点的 ``occupied_mu <= quota_mu``。
* 进程内另有一把 ``threading.Lock`` 串行化分配 / 撤单的读改写，配合 SQLite
  写锁覆盖同进程多线程与多进程两种争用。
* ``subsidy_batch_allocations.idempotency_key``（默认等于 ``batch_id``）唯一，
  同一批派单重试直接回放首次回执，不再写入任何授予 / 占用。
* 撤单按授予记录的生命周期裁定：``DISPATCHED``（已出车）晚到撤单只登记事件，
  额度原样保留；``GRANTED``（待发）撤单释放各来源占用。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

from farm_machinery_rerank.subsidy_quota.contracts import (
    AREA_QUANTUM,
    CANCEL_ACTION_ALREADY_RELEASED,
    CANCEL_ACTION_GRANT_NOT_FOUND,
    CANCEL_ACTION_RELEASED,
    CANCEL_ACTION_RETAINED,
    DECISION_APPROVED,
    DECISION_PARTIAL,
    RESULT_EMPTY,
    RESULT_DRY_RUN,
    RESULT_ALL_APPROVED,
    RESULT_QUOTA_CONSTRAINED,
    STAGE_CANCELLED_RELEASED,
    STAGE_CANCELLED_RETAINED,
    STAGE_DISPATCHED,
    STAGE_GRANTED,
    CancellationReceipt,
    DepartureReceipt,
    QuotaPoolState,
    QuotaSnapshot,
    SubsidyAllocationResult,
    SubsidyCandidate,
    SubsidyPlannerConfig,
    SubsidyQuotaSpec,
    qmu,
)
from farm_machinery_rerank.subsidy_quota.planner import plan_subsidy_allocation

SUBSIDY_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS subsidy_quota_pools (
    scope_id TEXT NOT NULL,
    township_id TEXT NOT NULL,
    township_name TEXT NOT NULL,
    quota_mu TEXT NOT NULL,
    occupied_mu TEXT NOT NULL DEFAULT '0.00',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope_id, township_id)
);

CREATE TABLE IF NOT EXISTS subsidy_batch_allocations (
    idempotency_key TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    run_id INTEGER,
    status_code TEXT NOT NULL,
    requested_mu TEXT NOT NULL,
    approved_mu TEXT NOT NULL,
    own_mu TEXT NOT NULL,
    borrowed_mu TEXT NOT NULL,
    idempotent_replay INTEGER NOT NULL DEFAULT 0,
    receipt_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subsidy_batch_batch ON subsidy_batch_allocations(batch_id);

CREATE TABLE IF NOT EXISTS subsidy_order_grants (
    grant_id INTEGER PRIMARY KEY AUTOINCREMENT,
    idempotency_key TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    home_township_id TEXT NOT NULL,
    rerank_position INTEGER NOT NULL,
    decision TEXT NOT NULL,
    requested_mu TEXT NOT NULL,
    approved_mu TEXT NOT NULL,
    feasible INTEGER NOT NULL,
    feasibility_slack_min REAL,
    reject_reason_code TEXT,
    lifecycle_stage TEXT NOT NULL DEFAULT 'GRANTED',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (idempotency_key, order_id)
);

CREATE INDEX IF NOT EXISTS idx_subsidy_grants_order ON subsidy_order_grants(order_id);
CREATE INDEX IF NOT EXISTS idx_subsidy_grants_batch ON subsidy_order_grants(batch_id);

CREATE TABLE IF NOT EXISTS subsidy_grant_sources (
    source_id INTEGER PRIMARY KEY AUTOINCREMENT,
    grant_id INTEGER NOT NULL,
    idempotency_key TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    source_township_id TEXT NOT NULL,
    source_township_name TEXT NOT NULL,
    source_type TEXT NOT NULL,
    mu TEXT NOT NULL,
    distance_km REAL,
    FOREIGN KEY (grant_id) REFERENCES subsidy_order_grants(grant_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_subsidy_sources_order ON subsidy_grant_sources(order_id);

CREATE TABLE IF NOT EXISTS subsidy_cancellation_records (
    cancellation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    record_id TEXT,
    batch_id TEXT,
    order_id TEXT NOT NULL,
    received_at TEXT NOT NULL,
    cancel_time TEXT,
    dispatched_at TEXT,
    was_dispatched INTEGER NOT NULL,
    quota_action TEXT NOT NULL,
    released_mu TEXT NOT NULL DEFAULT '0.00',
    retained_mu TEXT NOT NULL DEFAULT '0.00',
    detail TEXT NOT NULL,
    receipt_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subsidy_cancel_order ON subsidy_cancellation_records(order_id);
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _parse_dt(raw: Any) -> datetime | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        return raw
    text = str(raw).strip()
    normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


class SubsidyQuotaService:
    """补贴亩数额度分配、幂等重试、并发守恒与撤单裁定的台账服务。"""

    def __init__(
        self,
        db_path: Path | str,
        quantum: Decimal = AREA_QUANTUM,
        planner_config: SubsidyPlannerConfig | None = None,
        catalog_townships: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._quantum = qmu(quantum)
        self._config = planner_config or SubsidyPlannerConfig(quantum=self._quantum)
        self._catalog_townships = dict(catalog_townships or {})
        self._write_lock = threading.Lock()
        self._initialize_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    @property
    def config(self) -> SubsidyPlannerConfig:
        return self._config

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=15.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        return conn

    def _initialize_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SUBSIDY_SCHEMA_SQL)
        finally:
            conn.close()

    # ------------------------------------------------------------------ specs

    def build_spec_from_payload(
        self,
        payload: Mapping[str, Any] | None,
        fallback_quota: Mapping[str, Decimal] | None = None,
        fallback_names: Mapping[str, str] | None = None,
        scope_id: str | None = None,
    ) -> SubsidyQuotaSpec:
        """从 rank 请求体的 ``subsidy_quota`` / ``quota`` 段构造额度规格。

        也接受直接传入额度规格映射本身（含 ``scope_id`` / ``townships``）。
        """
        raw: Mapping[str, Any] | None = None
        if payload:
            for key in ("subsidy_quota", "subsidy_quota_spec", "quota_spec", "township_quota"):
                candidate = payload.get(key)
                if isinstance(candidate, Mapping):
                    raw = candidate
                    break
            if raw is None and isinstance(payload.get("quota"), Mapping):
                raw = payload["quota"]
            if raw is None and ("townships" in payload or "township_quota_mu" in payload):
                # 传入的本身就是额度规格映射
                raw = payload

        return self.build_spec_from_mapping(
            raw or {},
            fallback_quota=fallback_quota,
            fallback_names=fallback_names,
            scope_id=scope_id,
        )

    def build_spec_from_mapping(
        self,
        raw: Mapping[str, Any],
        *,
        fallback_quota: Mapping[str, Decimal] | None = None,
        fallback_names: Mapping[str, str] | None = None,
        scope_id: str | None = None,
    ) -> SubsidyQuotaSpec:
        """解析单个额度规格映射为 :class:`SubsidyQuotaSpec`。"""
        resolved_scope = str(raw.get("scope_id") or scope_id or "caonan_county_subsidy")
        county_name = raw.get("county_name") or raw.get("county")
        township_quota: dict[str, Decimal] = {}
        names: dict[str, str] = dict(fallback_names or {})
        coords: dict[str, tuple[float, float]] = {}

        for tid, entry in self._catalog_townships.items():
            names.setdefault(tid, str(entry.get("name", tid)))
            if entry.get("lat") is not None and entry.get("lon") is not None:
                coords[tid] = (float(entry["lat"]), float(entry["lon"]))

        raw_townships = raw.get("townships")
        if isinstance(raw_townships, Mapping):
            iterable = [
                {"township_id": tid, **(entry if isinstance(entry, Mapping) else {"subsidy_mu": entry})}
                for tid, entry in raw_townships.items()
            ]
        elif isinstance(raw_townships, Sequence) and not isinstance(raw_townships, (str, bytes)):
            iterable = list(raw_townships)
        elif isinstance(raw.get("township_quota_mu"), Mapping):
            iterable = [
                {"township_id": tid, "subsidy_mu": mu}
                for tid, mu in raw["township_quota_mu"].items()
            ]
        else:
            iterable = []

        for item in iterable:
            if not isinstance(item, Mapping):
                continue
            tid = str(item["township_id"])
            name = str(item.get("township_name") or names.get(tid) or tid)
            names[tid] = name
            if item.get("lat") is not None and item.get("lon") is not None:
                coords[tid] = (float(item["lat"]), float(item["lon"]))
            mu_raw = (
                item.get("subsidy_mu")
                if item.get("subsidy_mu") is not None
                else item.get("quota_mu")
                if item.get("quota_mu") is not None
                else item.get("allocated_subsidy_mu")
            )
            if mu_raw is not None:
                township_quota[tid] = qmu(mu_raw)

        if fallback_quota:
            for tid, mu in fallback_quota.items():
                township_quota.setdefault(tid, qmu(mu))
                names.setdefault(tid, (fallback_names or {}).get(tid, names.get(tid, tid)))

        return SubsidyQuotaSpec(
            scope_id=resolved_scope,
            township_quota_mu=township_quota,
            township_names=names,
            township_coords=coords,
            county_name=str(county_name) if county_name else None,
        )

    def ensure_scope(self, spec: SubsidyQuotaSpec) -> QuotaSnapshot:
        """幂等写入 / 刷新额度池定义（不改动已占用账面），返回最新快照。"""
        now_iso = utc_now_iso()
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                for tid, quota_mu in spec.township_quota_mu.items():
                    name = spec.township_names.get(tid, tid)
                    conn.execute(
                        """
                        INSERT INTO subsidy_quota_pools (scope_id, township_id, township_name, quota_mu, occupied_mu, updated_at)
                        VALUES (?, ?, ?, ?, '0.00', ?)
                        ON CONFLICT(scope_id, township_id) DO UPDATE SET
                            township_name = excluded.township_name,
                            quota_mu = excluded.quota_mu,
                            updated_at = excluded.updated_at
                        """,
                        (spec.scope_id, tid, name, mu_str(quota_mu), now_iso),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return self.get_snapshot(spec.scope_id)

    # ----------------------------------------------------------------- query

    def get_snapshot(self, scope_id: str = "caonan_county_subsidy") -> QuotaSnapshot:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT scope_id, township_id, township_name, quota_mu, occupied_mu "
                "FROM subsidy_quota_pools WHERE scope_id = ? ORDER BY township_id",
                (scope_id,),
            ).fetchall()
            batch_count_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM subsidy_batch_allocations WHERE scope_id = ?",
                (scope_id,),
            ).fetchone()
        finally:
            conn.close()

        states = tuple(
            QuotaPoolState(
                scope_id=str(row["scope_id"]),
                township_id=str(row["township_id"]),
                township_name=str(row["township_name"]),
                quota_mu=Decimal(str(row["quota_mu"])),
                occupied_mu=Decimal(str(row["occupied_mu"])),
            )
            for row in rows
        )
        total_quota = qmu(sum((s.quota_mu for s in states), Decimal("0")))
        total_occupied = qmu(sum((s.occupied_mu for s in states), Decimal("0")))
        return QuotaSnapshot(
            scope_id=scope_id,
            generated_at=utc_now_iso(),
            townships=states,
            total_quota_mu=total_quota,
            total_occupied_mu=total_occupied,
            total_available_mu=qmu(total_quota - total_occupied),
            active_batch_count=int(batch_count_row["cnt"]) if batch_count_row else 0,
        )

    def get_batch_allocation(self, batch_id: str) -> SubsidyAllocationResult | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT receipt_json FROM subsidy_batch_allocations WHERE batch_id = ? OR idempotency_key = ?",
                (batch_id, batch_id),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        result = SubsidyAllocationResult.from_dict(json.loads(str(row["receipt_json"])))
        # 历史回执回放标记由调用方 allocate 路径统一处理；直接查询返回原始快照
        return result

    # ------------------------------------------------------------- allocation

    def allocate_batch(
        self,
        batch_id: str,
        candidates: Sequence[SubsidyCandidate],
        quota_spec: SubsidyQuotaSpec | Mapping[str, Any] | None = None,
        *,
        idempotency_key: str | None = None,
        persist: bool = True,
        run_id: int | None = None,
    ) -> SubsidyAllocationResult:
        """为一批待发单裁定补贴并原子落账；同键重试回放首次回执。"""
        key = idempotency_key or batch_id
        if isinstance(quota_spec, SubsidyQuotaSpec):
            spec = quota_spec
        elif isinstance(quota_spec, Mapping):
            spec = self.build_spec_from_payload(quota_spec)
        else:
            spec = None

        if not candidates:
            return self._build_empty_result(batch_id=batch_id, key=key, spec=spec, persist=persist)

        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")

                existing = conn.execute(
                    "SELECT receipt_json, created_at FROM subsidy_batch_allocations WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
                if existing is not None:
                    conn.commit()
                    first = SubsidyAllocationResult.from_dict(json.loads(str(existing["receipt_json"])))
                    replay = _replace_replay(first, original_allocated_at=first.allocated_at)
                    conn.close()
                    return replay

                scope_id = spec.scope_id if spec is not None else "caonan_county_subsidy"
                now_iso = utc_now_iso()

                if spec is not None:
                    for tid, quota_mu in spec.township_quota_mu.items():
                        name = spec.township_names.get(tid, tid)
                        conn.execute(
                            """
                            INSERT INTO subsidy_quota_pools (scope_id, township_id, township_name, quota_mu, occupied_mu, updated_at)
                            VALUES (?, ?, ?, ?, '0.00', ?)
                            ON CONFLICT(scope_id, township_id) DO UPDATE SET
                                township_name = excluded.township_name,
                                quota_mu = excluded.quota_mu,
                                updated_at = excluded.updated_at
                            """,
                            (scope_id, tid, name, str(qmu(quota_mu)), now_iso),
                        )

                pool_rows = conn.execute(
                    "SELECT scope_id, township_id, township_name, quota_mu, occupied_mu "
                    "FROM subsidy_quota_pools WHERE scope_id = ? ORDER BY township_id",
                    (scope_id,),
                ).fetchall()
                pools = {
                    str(row["township_id"]): QuotaPoolState(
                        scope_id=str(row["scope_id"]),
                        township_id=str(row["township_id"]),
                        township_name=str(row["township_name"]),
                        quota_mu=Decimal(str(row["quota_mu"])),
                        occupied_mu=Decimal(str(row["occupied_mu"])),
                    )
                    for row in pool_rows
                }
                if not pools:
                    raise ValueError(
                        f"no subsidy quota pools for scope {scope_id!r}; provide a quota spec before allocation"
                    )

                coords = dict(spec.township_coords) if spec is not None else {}
                plan_decisions, borrow_ranges, balances, _meta = plan_subsidy_allocation(
                    candidates=candidates,
                    pools=pools,
                    config=self._config,
                    township_coords=coords,
                )

                # 先由计划结果构造完整回执（乡镇账已是本批提交后口径），
                # 再把回执 JSON 与授予 / 来源 / 占用放在同一事务内原子落账。
                result = self._build_result(
                    batch_id=batch_id,
                    key=key,
                    scope_id=scope_id,
                    decisions=plan_decisions,
                    borrow_ranges=borrow_ranges,
                    balances=balances,
                    now_iso=now_iso,
                    persist=persist,
                    run_id=run_id,
                )
                receipt_text = json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True)

                if persist:
                    self._persist_plan(
                        conn=conn,
                        key=key,
                        batch_id=batch_id,
                        scope_id=scope_id,
                        run_id=run_id,
                        decisions=plan_decisions,
                        receipt_json=receipt_text,
                        now_iso=now_iso,
                    )
                    conn.commit()
                else:
                    conn.rollback()
                conn.close()
                return result
            except Exception:
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
                conn.close()
                raise

    def _persist_plan(
        self,
        conn: sqlite3.Connection,
        *,
        key: str,
        batch_id: str,
        scope_id: str,
        run_id: int | None,
        decisions: Sequence[Any],
        receipt_json: str,
        now_iso: str,
    ) -> None:
        approved_total = qmu(sum((d.approved_mu for d in decisions), Decimal("0")))
        requested_total = qmu(sum((d.requested_mu for d in decisions), Decimal("0")))
        own_total = qmu(
            sum(
                (line.mu for d in decisions for line in d.quota_sources if line.source_type == "own_township"),
                Decimal("0"),
            )
        )
        borrowed_total = qmu(
            sum(
                (line.mu for d in decisions for line in d.quota_sources if line.source_type == "neighbor_borrow"),
                Decimal("0"),
            )
        )
        status_code = self._status_for(decisions)
        conn.execute(
            """
            INSERT INTO subsidy_batch_allocations (
                idempotency_key, batch_id, scope_id, run_id, status_code,
                requested_mu, approved_mu, own_mu, borrowed_mu, idempotent_replay,
                receipt_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
            """,
            (
                key,
                batch_id,
                scope_id,
                run_id,
                status_code,
                str(requested_total),
                str(approved_total),
                str(own_total),
                str(borrowed_total),
                receipt_json,
                now_iso,
            ),
        )

        for decision in decisions:
            cursor = conn.execute(
                """
                INSERT INTO subsidy_order_grants (
                    idempotency_key, batch_id, order_id, scope_id, home_township_id,
                    rerank_position, decision, requested_mu, approved_mu, feasible,
                    feasibility_slack_min, reject_reason_code, lifecycle_stage, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    batch_id,
                    decision.order_id,
                    scope_id,
                    decision.township_id,
                    decision.rerank_position,
                    decision.decision,
                    str(decision.requested_mu),
                    str(decision.approved_mu),
                    1 if decision.feasibility.feasible else 0,
                    decision.feasibility.slack_minutes,
                    decision.reject_reason_code,
                    decision.lifecycle_stage if decision.decision in (DECISION_APPROVED, DECISION_PARTIAL) else "REJECTED",
                    now_iso,
                    now_iso,
                ),
            )
            grant_id = int(cursor.lastrowid)
            for line in decision.quota_sources:
                conn.execute(
                    """
                    INSERT INTO subsidy_grant_sources (
                        grant_id, idempotency_key, batch_id, order_id,
                        source_township_id, source_township_name, source_type, mu, distance_km
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        grant_id,
                        key,
                        batch_id,
                        decision.order_id,
                        line.source_township_id,
                        line.source_township_name,
                        line.source_type,
                        str(line.mu),
                        line.distance_km,
                    ),
                )

        # 按来源行在 Python 侧汇总各池增量，再以精确 Decimal 读改写更新占用，
        # 避免 SQLite 浮点 printf 与任何覆盖式更新损伤历史占用。
        delta_by_tid: dict[str, Decimal] = {}
        for decision in decisions:
            for line in decision.quota_sources:
                delta_by_tid[line.source_township_id] = qmu(
                    delta_by_tid.get(line.source_township_id, Decimal("0.00")) + line.mu
                )
        for tid, delta in delta_by_tid.items():
            pool_row = conn.execute(
                "SELECT occupied_mu FROM subsidy_quota_pools WHERE scope_id = ? AND township_id = ?",
                (scope_id, tid),
            ).fetchone()
            current = Decimal(str(pool_row["occupied_mu"])) if pool_row else Decimal("0.00")
            new_occupied = qmu(current + delta)
            conn.execute(
                "UPDATE subsidy_quota_pools SET occupied_mu = ?, updated_at = ? "
                "WHERE scope_id = ? AND township_id = ?",
                (str(new_occupied), now_iso, scope_id, tid),
            )

        # 守恒断言：提交事务内可见的池占用不得超过额度
        over = conn.execute(
            "SELECT township_id, quota_mu, occupied_mu FROM subsidy_quota_pools "
            "WHERE scope_id = ? AND CAST(occupied_mu AS REAL) > CAST(quota_mu AS REAL) + 1e-9",
            (scope_id,),
        ).fetchall()
        if over:
            detail = "; ".join(f"{r['township_id']}={r['occupied_mu']}/{r['quota_mu']}" for r in over)
            raise RuntimeError(f"quota overcommit detected before commit: {detail}")

    def attach_run_id(self, batch_id: str, run_id: int) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE subsidy_batch_allocations SET run_id = ? WHERE batch_id = ? OR idempotency_key = ?",
                (run_id, batch_id, batch_id),
            )
            conn.commit()
        finally:
            conn.close()

    # ----------------------------------------------------------- lifecycle

    def mark_order_departed(
        self,
        order_id: str,
        *,
        departed_at: datetime | str | None = None,
        batch_id: str | None = None,
    ) -> DepartureReceipt:
        """登记农机出车：GRANTED -> DISPATCHED，此后撤单不再释放额度。"""
        departed_dt = _parse_dt(departed_at) or datetime.now(timezone.utc)
        departed_iso = departed_dt.isoformat()
        now_iso = utc_now_iso()
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                grant = self._find_grant_conn(conn, order_id, batch_id)
                if grant is None:
                    conn.rollback()
                    raise KeyError(f"subsidy grant not found for order {order_id}")
                stage = str(grant["lifecycle_stage"])
                locked_mu = Decimal(str(grant["approved_mu"]))
                if stage == STAGE_GRANTED:
                    conn.execute(
                        "UPDATE subsidy_order_grants SET lifecycle_stage = ?, updated_at = ? WHERE grant_id = ?",
                        (STAGE_DISPATCHED, now_iso, int(grant["grant_id"])),
                    )
                    stage = STAGE_DISPATCHED
                    detail = "农机已出车，补贴额度锁定，晚到撤单仍占原额度"
                elif stage == STAGE_DISPATCHED:
                    detail = "该单已登记出车，额度保持锁定"
                elif stage in (STAGE_CANCELLED_RELEASED, STAGE_CANCELLED_RETAINED):
                    detail = f"该单已处于撤单终态 {stage}，出车登记不改变额度"
                else:
                    detail = f"当前生命周期阶段 {stage}，出车登记已记录"
                conn.commit()
                return DepartureReceipt(
                    order_id=order_id,
                    batch_id=str(grant["batch_id"]),
                    lifecycle_stage=stage,
                    departed_at=departed_iso,
                    quota_locked_mu=qmu(locked_mu),
                    township_id=str(grant["home_township_id"]),
                    detail=detail,
                )
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def cancel_order(
        self,
        order_id: str,
        *,
        record_id: str | None = None,
        cancel_time: datetime | str | None = None,
        dispatched: bool | None = None,
        departure_time: datetime | str | None = None,
        reason: str | None = None,
        batch_id: str | None = None,
    ) -> CancellationReceipt:
        """处理晚到撤单记录：已出车单保留额度，待发单释放额度。"""
        received_at = utc_now_iso()
        cancel_dt = _parse_dt(cancel_time)
        cancel_iso = cancel_dt.isoformat() if cancel_dt else received_at
        depart_dt = _parse_dt(departure_time)
        depart_iso = depart_dt.isoformat() if depart_dt else None

        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                grant = self._find_grant_conn(conn, order_id, batch_id)

                if grant is None:
                    receipt = CancellationReceipt(
                        record_id=record_id,
                        order_id=order_id,
                        batch_id=batch_id,
                        cancellation_received=True,
                        lifecycle_stage="GRANT_NOT_FOUND",
                        was_dispatched=bool(dispatched),
                        quota_action=CANCEL_ACTION_GRANT_NOT_FOUND,
                        released_mu=Decimal("0.00"),
                        retained_mu=Decimal("0.00"),
                        township_id=None,
                        occupied_before_mu=None,
                        occupied_after_mu=None,
                        released_sources=(),
                        received_at=received_at,
                        detail=f"未找到订单 {order_id} 的补贴授予记录，撤单仅登记不落额度账",
                    )
                    self._insert_cancellation(conn, receipt, cancel_iso, depart_iso, reason)
                    conn.commit()
                    conn.close()
                    return receipt

                grant_id = int(grant["grant_id"])
                stage = str(grant["lifecycle_stage"])
                approved_mu = qmu(Decimal(str(grant["approved_mu"])))
                home_tid = str(grant["home_township_id"])
                grant_batch = str(grant["batch_id"])

                pool_before = conn.execute(
                    "SELECT occupied_mu FROM subsidy_quota_pools WHERE scope_id = ? AND township_id = ?",
                    (str(grant["scope_id"]), home_tid),
                ).fetchone()
                occupied_before = Decimal(str(pool_before["occupied_mu"])) if pool_before else None

                was_dispatched = bool(dispatched) or stage == STAGE_DISPATCHED or depart_dt is not None
                sources = tuple(
                    QuotaSourceLineLike(
                        tid=str(row["source_township_id"]),
                        name=str(row["source_township_name"]),
                        source_type=str(row["source_type"]),
                        mu=qmu(Decimal(str(row["mu"]))),
                        distance=row["distance_km"],
                    )
                    for row in conn.execute(
                        "SELECT source_township_id, source_township_name, source_type, mu, distance_km "
                        "FROM subsidy_grant_sources WHERE grant_id = ? ORDER BY source_id",
                        (grant_id,),
                    ).fetchall()
                )

                if stage == STAGE_CANCELLED_RELEASED:
                    action = CANCEL_ACTION_ALREADY_RELEASED
                    new_stage = STAGE_CANCELLED_RELEASED
                    released_mu = Decimal("0.00")
                    retained_mu = approved_mu
                    released_lines: tuple[Any, ...] = ()
                    detail = f"订单 {order_id} 撤单已处理过，额度此前已释放，本次不重复释放"
                elif stage == STAGE_CANCELLED_RETAINED:
                    action = CANCEL_ACTION_RETAINED
                    new_stage = STAGE_CANCELLED_RETAINED
                    released_mu = Decimal("0.00")
                    retained_mu = approved_mu
                    released_lines = ()
                    detail = f"订单 {order_id} 已出车后撤单，额度 {approved_mu} 亩继续保留（重复撤单不重复处理）"
                elif was_dispatched:
                    action = CANCEL_ACTION_RETAINED
                    new_stage = STAGE_CANCELLED_RETAINED
                    released_mu = Decimal("0.00")
                    retained_mu = approved_mu
                    released_lines = ()
                    detail = (
                        f"撤单记录晚到：订单 {order_id} 的农机已出车"
                        f"（stage={stage}），{approved_mu} 亩补贴额度仍占用原额度，不予释放"
                    )
                else:
                    action = CANCEL_ACTION_RELEASED
                    new_stage = STAGE_CANCELLED_RELEASED
                    released_mu = approved_mu
                    retained_mu = Decimal("0.00")
                    released_lines = sources
                    release_by_tid: dict[str, Decimal] = {}
                    for line in sources:
                        release_by_tid[line.tid] = qmu(release_by_tid.get(line.tid, Decimal("0.00")) + line.mu)
                    for tid, release_mu in release_by_tid.items():
                        pool_row = conn.execute(
                            "SELECT occupied_mu FROM subsidy_quota_pools WHERE scope_id = ? AND township_id = ?",
                            (str(grant["scope_id"]), tid),
                        ).fetchone()
                        current = Decimal(str(pool_row["occupied_mu"])) if pool_row else Decimal("0.00")
                        new_occupied = qmu(max(Decimal("0.00"), current - release_mu))
                        conn.execute(
                            "UPDATE subsidy_quota_pools SET occupied_mu = ?, updated_at = ? "
                            "WHERE scope_id = ? AND township_id = ?",
                            (str(new_occupied), utc_now_iso(), str(grant["scope_id"]), tid),
                        )
                    detail = f"订单 {order_id} 尚未出车，撤单释放补贴额度 {approved_mu} 亩并回补各来源乡镇余量"

                conn.execute(
                    "UPDATE subsidy_order_grants SET lifecycle_stage = ?, updated_at = ? WHERE grant_id = ?",
                    (new_stage, utc_now_iso(), grant_id),
                )

                pool_after = conn.execute(
                    "SELECT occupied_mu FROM subsidy_quota_pools WHERE scope_id = ? AND township_id = ?",
                    (str(grant["scope_id"]), home_tid),
                ).fetchone()
                occupied_after = Decimal(str(pool_after["occupied_mu"])) if pool_after else None

                from farm_machinery_rerank.subsidy_quota.contracts import QuotaSourceLine

                receipt = CancellationReceipt(
                    record_id=record_id,
                    order_id=order_id,
                    batch_id=grant_batch,
                    cancellation_received=True,
                    lifecycle_stage=new_stage,
                    was_dispatched=was_dispatched,
                    quota_action=action,
                    released_mu=qmu(released_mu),
                    retained_mu=qmu(retained_mu),
                    township_id=home_tid,
                    occupied_before_mu=qmu(occupied_before) if occupied_before is not None else None,
                    occupied_after_mu=qmu(occupied_after) if occupied_after is not None else None,
                    released_sources=tuple(
                        QuotaSourceLine(
                            source_township_id=line.tid,
                            source_township_name=line.name,
                            source_type=line.source_type,
                            mu=line.mu,
                            distance_km=(float(line.distance) if line.distance is not None else None),
                        )
                        for line in released_lines
                    ),
                    received_at=received_at,
                    detail=detail + (f"；原因：{reason}" if reason else ""),
                )
                self._insert_cancellation(conn, receipt, cancel_iso, depart_iso, reason)
                conn.commit()
                conn.close()
                return receipt
            except Exception:
                conn.rollback()
                conn.close()
                raise

    def list_cancellation_records(self, order_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if order_id:
                rows = conn.execute(
                    "SELECT * FROM subsidy_cancellation_records WHERE order_id = ? ORDER BY cancellation_id DESC LIMIT ?",
                    (order_id, max(1, min(500, limit))),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM subsidy_cancellation_records ORDER BY cancellation_id DESC LIMIT ?",
                    (max(1, min(500, limit)),),
                ).fetchall()
        finally:
            conn.close()
        return [json.loads(str(row["receipt_json"])) for row in rows]

    # -------------------------------------------------------------- helpers

    def _find_grant_conn(self, conn: sqlite3.Connection, order_id: str, batch_id: str | None) -> sqlite3.Row | None:
        if batch_id:
            return conn.execute(
                "SELECT * FROM subsidy_order_grants WHERE order_id = ? AND batch_id = ? "
                "ORDER BY grant_id DESC LIMIT 1",
                (order_id, batch_id),
            ).fetchone()
        return conn.execute(
            "SELECT * FROM subsidy_order_grants WHERE order_id = ? "
            "ORDER BY CASE lifecycle_stage WHEN 'GRANTED' THEN 0 WHEN 'DISPATCHED' THEN 1 ELSE 2 END, grant_id DESC "
            "LIMIT 1",
            (order_id,),
        ).fetchone()

    def _insert_cancellation(
        self,
        conn: sqlite3.Connection,
        receipt: CancellationReceipt,
        cancel_iso: str | None,
        depart_iso: str | None,
        reason: str | None,
    ) -> None:
        conn.execute(
            """
            INSERT INTO subsidy_cancellation_records (
                record_id, batch_id, order_id, received_at, cancel_time, dispatched_at,
                was_dispatched, quota_action, released_mu, retained_mu, detail, receipt_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                receipt.record_id,
                receipt.batch_id,
                receipt.order_id,
                receipt.received_at,
                cancel_iso,
                depart_iso,
                1 if receipt.was_dispatched else 0,
                receipt.quota_action,
                str(receipt.released_mu),
                str(receipt.retained_mu),
                receipt.detail,
                json.dumps(receipt.to_dict(), ensure_ascii=False, sort_keys=True),
            ),
        )

    @staticmethod
    def _status_for(decisions: Sequence[Any]) -> str:
        if not decisions:
            return RESULT_EMPTY
        if all(d.decision == DECISION_APPROVED for d in decisions):
            return RESULT_ALL_APPROVED
        return RESULT_QUOTA_CONSTRAINED

    def _build_empty_result(
        self,
        *,
        batch_id: str,
        key: str,
        spec: SubsidyQuotaSpec | None,
        persist: bool,
    ) -> SubsidyAllocationResult:
        scope_id = spec.scope_id if spec is not None else "caonan_county_subsidy"
        snapshot = self.get_snapshot(scope_id) if spec is not None else QuotaSnapshot(
            scope_id=scope_id,
            generated_at=utc_now_iso(),
            townships=(),
            total_quota_mu=Decimal("0.00"),
            total_occupied_mu=Decimal("0.00"),
            total_available_mu=Decimal("0.00"),
        )
        now_iso = utc_now_iso()
        balances = tuple(_balance_from_state(state) for state in snapshot.townships)
        return SubsidyAllocationResult(
            batch_id=batch_id,
            idempotency_key=key,
            scope_id=scope_id,
            status_code=RESULT_EMPTY,
            idempotent_replay=False,
            persisted=persist,
            allocated_at=now_iso,
            candidates_count=0,
            decisions=(),
            borrow_ranges=(),
            balances=balances,
            total_requested_mu=Decimal("0.00"),
            total_approved_mu=Decimal("0.00"),
            total_own_source_mu=Decimal("0.00"),
            total_borrowed_mu=Decimal("0.00"),
            total_rejected_mu=Decimal("0.00"),
            total_quota_mu=snapshot.total_quota_mu,
            total_occupied_mu=snapshot.total_occupied_mu,
            total_available_mu=snapshot.total_available_mu,
            approved_order_ids=(),
            rejected_order_ids=(),
            rerank_order=(),
            conservation_verified=True,
            message="批次无待分配候选单",
        )

    def _build_result(
        self,
        *,
        batch_id: str,
        key: str,
        scope_id: str,
        decisions: Sequence[Any],
        borrow_ranges: Sequence[Any],
        balances: Sequence[Any],
        now_iso: str,
        persist: bool,
        run_id: int | None,
    ) -> SubsidyAllocationResult:
        requested = qmu(sum((d.requested_mu for d in decisions), Decimal("0")))
        approved = qmu(sum((d.approved_mu for d in decisions), Decimal("0")))
        own = qmu(
            sum((line.mu for d in decisions for line in d.quota_sources if line.source_type == "own_township"), Decimal("0"))
        )
        borrowed = qmu(
            sum(
                (line.mu for d in decisions for line in d.quota_sources if line.source_type == "neighbor_borrow"),
                Decimal("0"),
            )
        )
        rejected_mu = qmu(requested - approved)
        total_quota = qmu(sum((b.quota_mu for b in balances), Decimal("0")))
        total_occupied = qmu(sum((b.occupied_mu for b in balances), Decimal("0")))
        total_available = qmu(sum((b.available_mu for b in balances), Decimal("0")))
        approved_ids = tuple(d.order_id for d in decisions if d.decision == DECISION_APPROVED)
        rejected_ids = tuple(
            d.order_id
            for d in decisions
            if d.decision != DECISION_APPROVED
        )
        rerank_order = tuple(d.order_id for d in sorted(decisions, key=lambda d: d.rerank_position))
        status = self._status_for(decisions)
        if not persist:
            status = RESULT_DRY_RUN
        conservation = (
            qmu(approved) == qmu(own + borrowed)
            and total_occupied <= total_quota
            and all(b.occupied_mu <= b.quota_mu for b in balances)
        )
        message = self._build_message(decisions, own, borrowed)
        return SubsidyAllocationResult(
            batch_id=batch_id,
            idempotency_key=key,
            scope_id=scope_id,
            status_code=status,
            idempotent_replay=False,
            persisted=persist,
            allocated_at=now_iso,
            candidates_count=len(decisions),
            decisions=tuple(decisions),
            borrow_ranges=tuple(borrow_ranges),
            balances=tuple(balances),
            total_requested_mu=requested,
            total_approved_mu=approved,
            total_own_source_mu=own,
            total_borrowed_mu=borrowed,
            total_rejected_mu=rejected_mu,
            total_quota_mu=total_quota,
            total_occupied_mu=total_occupied,
            total_available_mu=total_available,
            approved_order_ids=approved_ids,
            rejected_order_ids=rejected_ids,
            rerank_order=rerank_order,
            conservation_verified=bool(conservation),
            run_id=run_id,
            message=message,
        )

    @staticmethod
    def _build_message(decisions: Sequence[Any], own: Decimal, borrowed: Decimal) -> str:
        approved = [d for d in decisions if d.decision == DECISION_APPROVED]
        infeasible = [d for d in decisions if not d.feasibility.feasible]
        quota_rejected = [d for d in decisions if d.decision == "REJECTED" and d.reject_reason_code == "SUBSIDY_QUOTA_EXHAUSTED"]
        parts = [f"共裁定 {len(decisions)} 单，足额获批 {len(approved)} 单"]
        if borrowed > 0:
            parts.append(f"跨乡借调额度 {borrowed} 亩")
        if own > 0:
            parts.append(f"本乡额度落实 {own} 亩")
        if infeasible:
            parts.append(f"{len(infeasible)} 单因成熟窗内无法完成被拒")
        if quota_rejected:
            parts.append(f"{len(quota_rejected)} 单因额度不足未获批")
        return "；".join(parts) + "。回执以额度约束下的重排结果为准。"


class QuotaSourceLineLike:
    """撤单内部使用的来源行轻量结构。"""

    __slots__ = ("tid", "name", "source_type", "mu", "distance")

    def __init__(self, *, tid: str, name: str, source_type: str, mu: Decimal, distance: Any) -> None:
        self.tid = tid
        self.name = name
        self.source_type = source_type
        self.mu = mu
        self.distance = distance


def _balance_from_state(state: QuotaPoolState) -> Any:
    from farm_machinery_rerank.subsidy_quota.contracts import TownshipQuotaBalance

    return TownshipQuotaBalance(
        township_id=state.township_id,
        township_name=state.township_name,
        quota_mu=state.quota_mu,
        occupied_mu=state.occupied_mu,
        available_mu=state.available_mu,
        own_feasible_demand_mu=Decimal("0.00"),
        own_approved_mu=Decimal("0.00"),
        borrowed_in_mu=Decimal("0.00"),
        borrowed_out_mu=Decimal("0.00"),
    )


def _replace_replay(result: SubsidyAllocationResult, *, original_allocated_at: str) -> SubsidyAllocationResult:
    from dataclasses import replace

    return replace(
        result,
        idempotent_replay=True,
        allocated_at=utc_now_iso(),
        original_allocated_at=original_allocated_at,
        message="同一批次重试：回放首次额度裁定回执，未重复占用额度。",
    )


def mu_str(value: Decimal) -> str:
    return str(qmu(value))
