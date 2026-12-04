"""补贴亩数额度落实与跨乡借调契约（M8）。

本模块在既有批次精排（M1..M5）与县域配额守恒（M6）之上，为待发农机单
落实补贴亩数：

* 每张回执逐单给出获批结论、获批亩数与额度来源（本乡 / 邻乡借调）；
* 同一 ``batch_id`` 重试走幂等台账，不重复占用额度；
* 多批并发在 SQLite ``BEGIN IMMEDIATE`` 事务内完成「读余量 -> 裁定 -> 落账」，
  占用额在任何提交点都不超过额度；
* 晚到撤单按农机生命周期裁定：已出车的单仍占原额度，出车前撤单才释放；
* 邻乡借调范围由双方「还能不能赶上作业」的时间可行性裁定，最终回执以
  额度约束下的重排结果为准。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Mapping, Sequence

from farm_machinery_rerank.harvest_task_intake.contracts import AREA_QUANTUM

# ---- 决策 / 来源 / 生命周期常量 -------------------------------------------------

DECISION_APPROVED = "APPROVED"
"""整单足额获批。"""

DECISION_PARTIAL = "PARTIAL"
"""仅获批部分亩数（开启部分授予或额度跨源凑不足整单时）。"""

DECISION_REJECTED = "REJECTED"
"""未获批（窗口不可达或额度耗尽）。"""

SOURCE_OWN_TOWNSHIP = "own_township"
"""额度来自订单所属乡镇本乡配额。"""

SOURCE_NEIGHBOR_BORROW = "neighbor_borrow"
"""额度来自邻乡富余配额借调。"""

STAGE_GRANTED = "GRANTED"
"""补贴已获批、农机尚未出车（待发）。"""

STAGE_DISPATCHED = "DISPATCHED"
"""农机已经出车，补贴额度锁定。"""

STAGE_CANCELLED_RELEASED = "CANCELLED_RELEASED"
"""出车前收到撤单，额度已释放回池。"""

STAGE_CANCELLED_RETAINED = "CANCELLED_RETAINED"
"""出车后晚到撤单，作业已发生 / 车队已出发，原额度继续占用。"""

# 拒绝原因码
REJECT_WINDOW_INFEASIBLE = "HARVEST_WINDOW_UNREACHABLE"
"""按转场 + 作业工时测算，无法在成熟窗关闭前完成。"""

REJECT_QUOTA_EXHAUSTED = "SUBSIDY_QUOTA_EXHAUSTED"
"""本乡与可借邻乡余量均不足以覆盖该单。"""

# 撤单额度动作
CANCEL_ACTION_RELEASED = "QUOTA_RELEASED_BEFORE_DEPARTURE"
CANCEL_ACTION_RETAINED = "QUOTA_RETAINED_AFTER_DEPARTURE"
CANCEL_ACTION_ALREADY_RELEASED = "QUOTA_ALREADY_RELEASED"
CANCEL_ACTION_GRANT_NOT_FOUND = "GRANT_NOT_FOUND"

# 批次补贴回执状态
RESULT_ALL_APPROVED = "SUBSIDY_ALL_APPROVED"
RESULT_QUOTA_CONSTRAINED = "SUBSIDY_QUOTA_CONSTRAINED"
RESULT_EMPTY = "SUBSIDY_EMPTY_BATCH"
RESULT_DRY_RUN = "SUBSIDY_DRY_RUN"


class SubsidyQuotaError(RuntimeError):
    """补贴额度子系统通用错误。"""


class QuotaOvercommitError(SubsidyQuotaError):
    """提交后占用额超过额度上限（守恒 invariant 被破坏）。"""


class SubsidyGrantNotFound(SubsidyQuotaError, KeyError):
    """按 order_id / batch_id 找不到补贴授予记录。"""


def qmu(value: Decimal | str | int | float, quantum: Decimal = AREA_QUANTUM) -> Decimal:
    """量化补贴亩数到 ``quantum`` 刻度（ROUND_HALF_UP）。"""
    if isinstance(value, Decimal):
        parsed = value
    else:
        parsed = Decimal(str(value))
    if not parsed.is_finite():
        raise ValueError(f"non-finite subsidy mu: {value!r}")
    return parsed.quantize(quantum, rounding=ROUND_HALF_UP)


def mu_str(value: Decimal) -> str:
    return str(qmu(value))


@dataclass(frozen=True)
class SubsidyPlannerConfig:
    """额度裁定与可借范围判定参数。"""

    quantum: Decimal = AREA_QUANTUM
    feasibility_buffer_minutes: float = 0.0
    """要求的完工安全余量（分钟）；``slack < buffer`` 即判定赶不上。"""
    borrow_max_distance_km: float = 60.0
    """允许借调的乡镇间最大球面距离；超过则不在可借范围内。"""
    allow_neighbor_borrow: bool = True
    """是否允许跨乡借调；False 时只在本乡额度内分配。"""
    allow_partial_grant: bool = False
    """额度不足以整单覆盖时是否允许部分授予。默认整单获批 / 驳回。"""
    reserve_lender_own_demand: bool = True
    """借调前是否为先保留出借方本乡同成熟窗内仍可赶上的待派单需求。"""
    urgency_slack_weight: float = 1.0
    """额度约束重排中「剩余可赶时间」优先级权重（仅用于排序键说明）。"""

    def to_dict(self) -> dict[str, Any]:
        return {
            "quantum": str(self.quantum),
            "feasibility_buffer_minutes": self.feasibility_buffer_minutes,
            "borrow_max_distance_km": self.borrow_max_distance_km,
            "allow_neighbor_borrow": self.allow_neighbor_borrow,
            "allow_partial_grant": self.allow_partial_grant,
            "reserve_lender_own_demand": self.reserve_lender_own_demand,
        }


@dataclass(frozen=True)
class SubsidyQuotaSpec:
    """一次额度台账作用域的乡镇额度定义（额度从哪来的权威配置）。"""

    scope_id: str
    township_quota_mu: Mapping[str, Decimal]
    township_names: Mapping[str, str] = field(default_factory=dict)
    township_coords: Mapping[str, tuple[float, float]] = field(default_factory=dict)
    county_name: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope_id": self.scope_id,
            "county_name": self.county_name,
            "township_quota_mu": {tid: mu_str(mu) for tid, mu in self.township_quota_mu.items()},
            "township_names": dict(self.township_names),
        }


@dataclass(frozen=True)
class QuotaPoolState:
    """某作用域下一个乡镇的额度池账面状态。"""

    scope_id: str
    township_id: str
    township_name: str
    quota_mu: Decimal
    occupied_mu: Decimal

    @property
    def available_mu(self) -> Decimal:
        return qmu(self.quota_mu - self.occupied_mu)

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope_id": self.scope_id,
            "township_id": self.township_id,
            "township_name": self.township_name,
            "quota_mu": mu_str(self.quota_mu),
            "occupied_mu": mu_str(self.occupied_mu),
            "available_mu": mu_str(self.available_mu),
        }


@dataclass(frozen=True)
class SubsidyCandidate:
    """参与补贴落实的一张待发单（由精排结果 + 接入/路线信号 enrichment 而成）。"""

    order_id: str
    batch_id: str
    township_id: str
    area_mu: Decimal
    machine_type: str
    decision_time: datetime
    window_start: datetime
    window_end: datetime
    transit_minutes: float
    work_hours: float
    rank_score: float = 0.0
    dispatch_position: int | None = None
    township_name: str | None = None
    distance_km: float | None = None
    crew_id: str = ""
    crew_name: str = ""

    def __post_init__(self) -> None:
        if self.window_end <= self.window_start:
            raise ValueError(f"invalid maturation window for order {self.order_id}")
        if self.decision_time.tzinfo is None or self.window_start.tzinfo is None or self.window_end.tzinfo is None:
            raise ValueError(f"timestamps for order {self.order_id} must carry timezone offset")
        if self.area_mu <= 0:
            raise ValueError(f"area_mu must be positive for order {self.order_id}")


@dataclass(frozen=True)
class FeasibilityAssessment:
    """「这张单两边还能不能赶上作业」的时间可行性裁定。"""

    feasible: bool
    required_hours: float
    transit_hours: float
    work_hours: float
    earliest_completion: datetime
    deadline: datetime
    slack_minutes: float
    buffer_minutes: float
    reason_code: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "feasible": self.feasible,
            "required_hours": round(self.required_hours, 4),
            "transit_hours": round(self.transit_hours, 4),
            "work_hours": round(self.work_hours, 4),
            "earliest_completion": self.earliest_completion.isoformat(),
            "deadline": self.deadline.isoformat(),
            "slack_minutes": round(self.slack_minutes, 2),
            "buffer_minutes": self.buffer_minutes,
            "reason_code": self.reason_code,
        }


@dataclass(frozen=True)
class QuotaSourceLine:
    """一张获批单的某一条额度来源（本乡或某邻乡）。"""

    source_township_id: str
    source_township_name: str
    source_type: str
    mu: Decimal
    distance_km: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_township_id": self.source_township_id,
            "source_township_name": self.source_township_name,
            "source_type": self.source_type,
            "source_kind": "OWN" if self.source_type == SOURCE_OWN_TOWNSHIP else "BORROW",
            "mu": mu_str(self.mu),
            "distance_km": round(self.distance_km, 3) if self.distance_km is not None else None,
        }


@dataclass(frozen=True)
class OrderSubsidyDecision:
    """回执中逐单补贴结论。"""

    order_id: str
    batch_id: str
    township_id: str
    township_name: str
    machine_type: str
    requested_mu: Decimal
    approved_mu: Decimal
    decision: str
    rerank_position: int
    feasibility: FeasibilityAssessment
    quota_sources: tuple[QuotaSourceLine, ...]
    reject_reason_code: str | None
    lifecycle_stage: str
    priority_key: tuple[Any, ...] = field(default=(), compare=False)

    @property
    def approved(self) -> bool:
        return self.decision == DECISION_APPROVED

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "batch_id": self.batch_id,
            "township_id": self.township_id,
            "township_name": self.township_name,
            "machine_type": self.machine_type,
            "requested_mu": mu_str(self.requested_mu),
            "approved_mu": mu_str(self.approved_mu),
            "decision": self.decision,
            "approved": self.decision == DECISION_APPROVED,
            "rerank_position": self.rerank_position,
            "allocation_rank": self.rerank_position,
            "feasible": self.feasibility.feasible,
            "feasibility": self.feasibility.to_dict(),
            "quota_sources": [line.to_dict() for line in self.quota_sources],
            "quota_source_summary": {
                "own_township_mu": mu_str(
                    sum((line.mu for line in self.quota_sources if line.source_type == SOURCE_OWN_TOWNSHIP), Decimal("0"))
                ),
                "neighbor_borrow_mu": mu_str(
                    sum(
                        (line.mu for line in self.quota_sources if line.source_type == SOURCE_NEIGHBOR_BORROW),
                        Decimal("0"),
                    )
                ),
                "source_township_ids": [line.source_township_id for line in self.quota_sources],
            },
            "reject_reason_code": self.reject_reason_code,
            "lifecycle_stage": self.lifecycle_stage,
        }


@dataclass(frozen=True)
class BorrowRange:
    """一对「借入乡 -> 出借乡」的可借范围裁定。"""

    borrower_township_id: str
    borrower_township_name: str
    lender_township_id: str
    lender_township_name: str
    distance_km: float
    lender_quota_mu: Decimal
    lender_occupied_mu: Decimal
    lender_own_feasible_demand_mu: Decimal
    reserved_for_lender_mu: Decimal
    lendable_mu: Decimal
    requested_borrow_mu: Decimal
    adjudicated_borrow_mu: Decimal
    within_distance_scope: bool
    borrow_allowed: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "borrower_township_id": self.borrower_township_id,
            "borrower_township_name": self.borrower_township_name,
            "lender_township_id": self.lender_township_id,
            "lender_township_name": self.lender_township_name,
            "distance_km": round(self.distance_km, 3),
            "lender_quota_mu": mu_str(self.lender_quota_mu),
            "lender_occupied_mu": mu_str(self.lender_occupied_mu),
            "lender_own_feasible_demand_mu": mu_str(self.lender_own_feasible_demand_mu),
            "reserved_for_lender_mu": mu_str(self.reserved_for_lender_mu),
            "lendable_mu": mu_str(self.lendable_mu),
            "max_borrowable_mu": mu_str(self.lendable_mu),
            "requested_borrow_mu": mu_str(self.requested_borrow_mu),
            "adjudicated_borrow_mu": mu_str(self.adjudicated_borrow_mu),
            "granted_borrow_mu": mu_str(self.adjudicated_borrow_mu),
            "within_distance_scope": self.within_distance_scope,
            "borrow_allowed": self.borrow_allowed,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class TownshipQuotaBalance:
    """回执中的乡镇额度账（本乡 / 占用 / 余量 / 借调出入）。"""

    township_id: str
    township_name: str
    quota_mu: Decimal
    occupied_mu: Decimal
    available_mu: Decimal
    own_feasible_demand_mu: Decimal
    own_approved_mu: Decimal
    borrowed_in_mu: Decimal
    borrowed_out_mu: Decimal

    def to_dict(self) -> dict[str, Any]:
        return {
            "township_id": self.township_id,
            "township_name": self.township_name,
            "quota_mu": mu_str(self.quota_mu),
            "occupied_mu": mu_str(self.occupied_mu),
            "available_mu": mu_str(self.available_mu),
            "own_feasible_demand_mu": mu_str(self.own_feasible_demand_mu),
            "own_approved_mu": mu_str(self.own_approved_mu),
            "borrowed_in_mu": mu_str(self.borrowed_in_mu),
            "borrowed_out_mu": mu_str(self.borrowed_out_mu),
        }


@dataclass(frozen=True)
class SubsidyAllocationResult:
    """批次补贴落实回执（rank 接口 ``subsidy_allocation`` 段的权威结构）。"""

    batch_id: str
    idempotency_key: str
    scope_id: str
    status_code: str
    idempotent_replay: bool
    persisted: bool
    allocated_at: str
    candidates_count: int
    decisions: tuple[OrderSubsidyDecision, ...]
    borrow_ranges: tuple[BorrowRange, ...]
    balances: tuple[TownshipQuotaBalance, ...]
    total_requested_mu: Decimal
    total_approved_mu: Decimal
    total_own_source_mu: Decimal
    total_borrowed_mu: Decimal
    total_rejected_mu: Decimal
    total_quota_mu: Decimal
    total_occupied_mu: Decimal
    total_available_mu: Decimal
    approved_order_ids: tuple[str, ...]
    rejected_order_ids: tuple[str, ...]
    rerank_order: tuple[str, ...]
    conservation_verified: bool
    run_id: int | None = None
    original_allocated_at: str | None = None
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "idempotency_key": self.idempotency_key,
            "scope_id": self.scope_id,
            "status_code": self.status_code,
            "idempotent_replay": self.idempotent_replay,
            "replay": self.idempotent_replay,
            "persisted": self.persisted,
            "allocated_at": self.allocated_at,
            "original_allocated_at": self.original_allocated_at,
            "candidates_count": self.candidates_count,
            "decisions": [item.to_dict() for item in self.decisions],
            "orders": [item.to_dict() for item in self.decisions],
            "approved_orders": [item.to_dict() for item in self.decisions if item.decision == DECISION_APPROVED],
            "approved_order_ids": list(self.approved_order_ids),
            "rejected_order_ids": list(self.rejected_order_ids),
            "rerank_order": list(self.rerank_order),
            "quota_rerank_order": list(self.rerank_order),
            "borrow_ranges": [item.to_dict() for item in self.borrow_ranges],
            "borrow_adjudications": [item.to_dict() for item in self.borrow_ranges],
            "township_quota_balances": [item.to_dict() for item in self.balances],
            "balances": [item.to_dict() for item in self.balances],
            "totals": {
                "requested_mu": mu_str(self.total_requested_mu),
                "approved_mu": mu_str(self.total_approved_mu),
                "own_source_mu": mu_str(self.total_own_source_mu),
                "borrowed_mu": mu_str(self.total_borrowed_mu),
                "rejected_mu": mu_str(self.total_rejected_mu),
                "quota_mu": mu_str(self.total_quota_mu),
                "occupied_mu": mu_str(self.total_occupied_mu),
                "available_mu": mu_str(self.total_available_mu),
            },
            "total_requested_mu": mu_str(self.total_requested_mu),
            "total_approved_mu": mu_str(self.total_approved_mu),
            "total_own_source_mu": mu_str(self.total_own_source_mu),
            "total_borrowed_mu": mu_str(self.total_borrowed_mu),
            "total_rejected_mu": mu_str(self.total_rejected_mu),
            "total_quota_mu": mu_str(self.total_quota_mu),
            "total_occupied_mu": mu_str(self.total_occupied_mu),
            "total_available_mu": mu_str(self.total_available_mu),
            "conservation_verified": self.conservation_verified,
            "run_id": self.run_id,
            "message": self.message,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "SubsidyAllocationResult":
        def _dt(raw: Any) -> datetime:
            return datetime.fromisoformat(str(raw))

        decisions: list[OrderSubsidyDecision] = []
        for raw_decision in data.get("decisions", data.get("orders", [])):
            raw_feas = raw_decision["feasibility"]
            feasibility = FeasibilityAssessment(
                feasible=bool(raw_feas["feasible"]),
                required_hours=float(raw_feas["required_hours"]),
                transit_hours=float(raw_feas["transit_hours"]),
                work_hours=float(raw_feas["work_hours"]),
                earliest_completion=_dt(raw_feas["earliest_completion"]),
                deadline=_dt(raw_feas["deadline"]),
                slack_minutes=float(raw_feas["slack_minutes"]),
                buffer_minutes=float(raw_feas.get("buffer_minutes", 0.0)),
                reason_code=raw_feas.get("reason_code"),
            )
            sources = tuple(
                QuotaSourceLine(
                    source_township_id=str(line["source_township_id"]),
                    source_township_name=str(line.get("source_township_name", line["source_township_id"])),
                    source_type=str(line["source_type"]),
                    mu=Decimal(str(line["mu"])),
                    distance_km=(float(line["distance_km"]) if line.get("distance_km") is not None else None),
                )
                for line in raw_decision.get("quota_sources", [])
            )
            decisions.append(
                OrderSubsidyDecision(
                    order_id=str(raw_decision["order_id"]),
                    batch_id=str(raw_decision["batch_id"]),
                    township_id=str(raw_decision["township_id"]),
                    township_name=str(raw_decision.get("township_name", raw_decision["township_id"])),
                    machine_type=str(raw_decision.get("machine_type", "")),
                    requested_mu=Decimal(str(raw_decision["requested_mu"])),
                    approved_mu=Decimal(str(raw_decision["approved_mu"])),
                    decision=str(raw_decision["decision"]),
                    rerank_position=int(raw_decision.get("rerank_position", raw_decision.get("allocation_rank", 0))),
                    feasibility=feasibility,
                    quota_sources=sources,
                    reject_reason_code=raw_decision.get("reject_reason_code"),
                    lifecycle_stage=str(raw_decision.get("lifecycle_stage", STAGE_GRANTED)),
                )
            )

        borrow_ranges = tuple(
            BorrowRange(
                borrower_township_id=str(item["borrower_township_id"]),
                borrower_township_name=str(item.get("borrower_township_name", item["borrower_township_id"])),
                lender_township_id=str(item["lender_township_id"]),
                lender_township_name=str(item.get("lender_township_name", item["lender_township_id"])),
                distance_km=float(item.get("distance_km", 0.0)),
                lender_quota_mu=Decimal(str(item["lender_quota_mu"])),
                lender_occupied_mu=Decimal(str(item["lender_occupied_mu"])),
                lender_own_feasible_demand_mu=Decimal(str(item["lender_own_feasible_demand_mu"])),
                reserved_for_lender_mu=Decimal(str(item["reserved_for_lender_mu"])),
                lendable_mu=Decimal(str(item["lendable_mu"])),
                requested_borrow_mu=Decimal(str(item.get("requested_borrow_mu", "0"))),
                adjudicated_borrow_mu=Decimal(str(item.get("adjudicated_borrow_mu", item.get("granted_borrow_mu", "0")))),
                within_distance_scope=bool(item.get("within_distance_scope", True)),
                borrow_allowed=bool(item.get("borrow_allowed", True)),
                reason=str(item.get("reason", "")),
            )
            for item in data.get("borrow_ranges", data.get("borrow_adjudications", []))
        )

        balances = tuple(
            TownshipQuotaBalance(
                township_id=str(item["township_id"]),
                township_name=str(item.get("township_name", item["township_id"])),
                quota_mu=Decimal(str(item["quota_mu"])),
                occupied_mu=Decimal(str(item["occupied_mu"])),
                available_mu=Decimal(str(item["available_mu"])),
                own_feasible_demand_mu=Decimal(str(item.get("own_feasible_demand_mu", "0"))),
                own_approved_mu=Decimal(str(item.get("own_approved_mu", "0"))),
                borrowed_in_mu=Decimal(str(item.get("borrowed_in_mu", "0"))),
                borrowed_out_mu=Decimal(str(item.get("borrowed_out_mu", "0"))),
            )
            for item in data.get("township_quota_balances", data.get("balances", []))
        )

        totals = data.get("totals", {})
        return cls(
            batch_id=str(data["batch_id"]),
            idempotency_key=str(data.get("idempotency_key", data["batch_id"])),
            scope_id=str(data["scope_id"]),
            status_code=str(data["status_code"]),
            idempotent_replay=bool(data.get("idempotent_replay", data.get("replay", False))),
            persisted=bool(data.get("persisted", True)),
            allocated_at=str(data["allocated_at"]),
            candidates_count=int(data.get("candidates_count", len(decisions))),
            decisions=tuple(decisions),
            borrow_ranges=borrow_ranges,
            balances=balances,
            total_requested_mu=Decimal(str(totals.get("requested_mu", data.get("total_requested_mu", "0")))),
            total_approved_mu=Decimal(str(totals.get("approved_mu", data.get("total_approved_mu", "0")))),
            total_own_source_mu=Decimal(str(totals.get("own_source_mu", data.get("total_own_source_mu", "0")))),
            total_borrowed_mu=Decimal(str(totals.get("borrowed_mu", data.get("total_borrowed_mu", "0")))),
            total_rejected_mu=Decimal(str(totals.get("rejected_mu", data.get("total_rejected_mu", "0")))),
            total_quota_mu=Decimal(str(totals.get("quota_mu", data.get("total_quota_mu", "0")))),
            total_occupied_mu=Decimal(str(totals.get("occupied_mu", data.get("total_occupied_mu", "0")))),
            total_available_mu=Decimal(str(totals.get("available_mu", data.get("total_available_mu", "0")))),
            approved_order_ids=tuple(data.get("approved_order_ids", [])),
            rejected_order_ids=tuple(data.get("rejected_order_ids", [])),
            rerank_order=tuple(data.get("rerank_order", data.get("quota_rerank_order", []))),
            conservation_verified=bool(data.get("conservation_verified", True)),
            run_id=(int(data["run_id"]) if data.get("run_id") is not None else None),
            original_allocated_at=data.get("original_allocated_at"),
            message=str(data.get("message", "")),
        )


@dataclass(frozen=True)
class QuotaSnapshot:
    """额度池当前账面快照（查询端点 / 测试断言用）。"""

    scope_id: str
    generated_at: str
    townships: tuple[QuotaPoolState, ...]
    total_quota_mu: Decimal
    total_occupied_mu: Decimal
    total_available_mu: Decimal
    active_batch_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope_id": self.scope_id,
            "generated_at": self.generated_at,
            "townships": [item.to_dict() for item in self.townships],
            "total_quota_mu": mu_str(self.total_quota_mu),
            "total_occupied_mu": mu_str(self.total_occupied_mu),
            "total_available_mu": mu_str(self.total_available_mu),
            "occupied_within_quota": self.total_occupied_mu <= self.total_quota_mu,
            "active_batch_count": self.active_batch_count,
        }


@dataclass(frozen=True)
class DepartureReceipt:
    """农机出车登记回执。"""

    order_id: str
    batch_id: str | None
    lifecycle_stage: str
    departed_at: str
    quota_locked_mu: Decimal
    township_id: str | None
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "batch_id": self.batch_id,
            "lifecycle_stage": self.lifecycle_stage,
            "departed_at": self.departed_at,
            "quota_locked_mu": mu_str(self.quota_locked_mu),
            "township_id": self.township_id,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class CancellationReceipt:
    """晚到撤单记录的处理回执（关键：已出车单额度保留）。"""

    record_id: str | None
    order_id: str
    batch_id: str | None
    cancellation_received: bool
    lifecycle_stage: str
    was_dispatched: bool
    quota_action: str
    released_mu: Decimal
    retained_mu: Decimal
    township_id: str | None
    occupied_before_mu: Decimal | None
    occupied_after_mu: Decimal | None
    released_sources: tuple[QuotaSourceLine, ...]
    received_at: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "order_id": self.order_id,
            "batch_id": self.batch_id,
            "cancellation_received": self.cancellation_received,
            "lifecycle_stage": self.lifecycle_stage,
            "was_dispatched": self.was_dispatched,
            "quota_action": self.quota_action,
            "action": self.quota_action,
            "released_mu": mu_str(self.released_mu),
            "retained_mu": mu_str(self.retained_mu),
            "quota_still_occupied": mu_str(self.retained_mu),
            "township_id": self.township_id,
            "occupied_before_mu": mu_str(self.occupied_before_mu) if self.occupied_before_mu is not None else None,
            "occupied_after_mu": mu_str(self.occupied_after_mu) if self.occupied_after_mu is not None else None,
            "released_sources": [line.to_dict() for line in self.released_sources],
            "received_at": self.received_at,
            "detail": self.detail,
        }
