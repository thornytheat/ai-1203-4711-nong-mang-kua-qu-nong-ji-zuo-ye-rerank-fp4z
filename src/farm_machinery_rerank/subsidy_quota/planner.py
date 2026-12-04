"""补贴额度约束下的可行性裁定、跨乡借调范围与重排（纯函数，无 DB）。

裁定流程（与业务叙事逐条对应）：

1. ``assess_order_feasibility``：用 M2 的转场时长（含历史延误先验）与
   按机型效率估算的作业工时，从批次派单时刻起推算最早完工时刻，与成熟窗
   关闭端点比较，判定这张单「还能不能赶上」。不可达单不占额度、不参与
   借调需求。
2. 额度约束重排优先级：时效余量越紧（越临近收割期限）越靠前，其次沿用 M5
   多样性精排分，最后以 order_id 确定性兜底。
3. 本乡额度优先：每个乡镇先在自己的额度池内按重排顺序满足本乡可行单；
   整单填不满时进入跨乡借调队列。
4. 可借范围裁定：出借乡在覆盖本乡全部同窗可行待派需求后的净余量，才是
   可借上限（``BorrowRange.lendable_mu``）；再叠加乡镇球面距离 scope。
5. 借调分配按重排顺序为缺额单逐源填充（本乡残量 -> 最近邻乡余量），
   每条额度来源都落 ``QuotaSourceLine``，回执可看出「哪些单获批、额度从哪来」。

所有亩数均按 ``0.01`` 最小刻度 ``ROUND_HALF_UP`` 量化，且任何计划结果都
满足「分乡占用增量之和 == 获批亩数之和」与「占用 <= 额度」。
"""

from __future__ import annotations

import math
from datetime import timedelta
from decimal import Decimal
from typing import Any, Mapping, Sequence

from farm_machinery_rerank.subsidy_quota.contracts import (
    DECISION_APPROVED,
    DECISION_PARTIAL,
    DECISION_REJECTED,
    REJECT_QUOTA_EXHAUSTED,
    REJECT_WINDOW_INFEASIBLE,
    SOURCE_NEIGHBOR_BORROW,
    SOURCE_OWN_TOWNSHIP,
    STAGE_GRANTED,
    BorrowRange,
    FeasibilityAssessment,
    OrderSubsidyDecision,
    QuotaPoolState,
    QuotaSourceLine,
    SubsidyCandidate,
    SubsidyPlannerConfig,
    TownshipQuotaBalance,
    qmu,
)

EARTH_RADIUS_KM = 6371.0088


def haversine_distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1_rad = math.radians(lat1)
    lat2_rad = math.radians(lat2)
    delta_lat = math.radians(lat2 - lat1)
    delta_lon = math.radians(lon2 - lon1)
    chord = (
        math.sin(delta_lat / 2.0) ** 2
        + math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2.0) ** 2
    )
    central_angle = 2.0 * math.atan2(math.sqrt(chord), math.sqrt(max(0.0, 1.0 - chord)))
    return EARTH_RADIUS_KM * central_angle


def assess_order_feasibility(
    candidate: SubsidyCandidate,
    config: SubsidyPlannerConfig | None = None,
) -> FeasibilityAssessment:
    """判定一张单从派单时刻出发能否在成熟窗关闭前完成转场 + 作业。"""
    cfg = config or SubsidyPlannerConfig()
    transit_hours = max(0.0, float(candidate.transit_minutes)) / 60.0
    work_hours = max(0.0, float(candidate.work_hours))
    required_hours = transit_hours + work_hours
    earliest_completion = candidate.decision_time + timedelta(hours=required_hours)
    raw_slack_minutes = (candidate.window_end - earliest_completion).total_seconds() / 3600.0 * 60.0
    slack_minutes = raw_slack_minutes - float(cfg.feasibility_buffer_minutes)
    feasible = slack_minutes >= 0.0
    reason_code = None if feasible else REJECT_WINDOW_INFEASIBLE
    return FeasibilityAssessment(
        feasible=feasible,
        required_hours=round(required_hours, 4),
        transit_hours=round(transit_hours, 4),
        work_hours=round(work_hours, 4),
        earliest_completion=earliest_completion,
        deadline=candidate.window_end,
        slack_minutes=round(slack_minutes, 2),
        buffer_minutes=float(cfg.feasibility_buffer_minutes),
        reason_code=reason_code,
    )


def quota_rerank_key(
    candidate: SubsidyCandidate,
    feasibility: FeasibilityAssessment,
) -> tuple[float, float, float, str]:
    """额度约束下的确定性重排键（升序）。

    可行单优先；其次剩余可赶时间越紧越优先（临近收割期限）；再沿用 M5
    多样性精排分（分数越高越优先，故取负）；最后 order_id 兜底。
    """
    feasible_flag = 0 if feasibility.feasible else 1
    return (
        feasible_flag,
        float(feasibility.slack_minutes),
        -float(candidate.rank_score),
        candidate.order_id,
    )


def _township_distance(
    borrower_tid: str,
    lender_tid: str,
    coords: Mapping[str, tuple[float, float]] | None,
    candidate_distance: float | None = None,
) -> float:
    if coords and borrower_tid in coords and lender_tid in coords:
        b_lat, b_lon = coords[borrower_tid]
        l_lat, l_lon = coords[lender_tid]
        return haversine_distance_km(b_lat, b_lon, l_lat, l_lon)
    if candidate_distance is not None and borrower_tid == lender_tid:
        return 0.0
    return float(candidate_distance or 0.0)


class _OrderPlan:
    """规划过程中的可变单状态。"""

    __slots__ = (
        "candidate",
        "feasibility",
        "position",
        "unmet_mu",
        "sources",
        "decision",
        "reject_reason",
    )

    def __init__(
        self,
        candidate: SubsidyCandidate,
        feasibility: FeasibilityAssessment,
        position: int,
    ) -> None:
        self.candidate = candidate
        self.feasibility = feasibility
        self.position = position
        self.unmet_mu = qmu(candidate.area_mu)
        self.sources: list[QuotaSourceLine] = []
        self.decision: str = DECISION_REJECTED
        self.reject_reason: str | None = None

    def add_source(self, tid: str, name: str, source_type: str, mu: Decimal, distance: float | None) -> None:
        mu_q = qmu(mu)
        if mu_q <= 0:
            return
        self.sources.append(
            QuotaSourceLine(
                source_township_id=tid,
                source_township_name=name,
                source_type=source_type,
                mu=mu_q,
                distance_km=(round(distance, 3) if distance is not None else None),
            )
        )
        self.unmet_mu = qmu(self.unmet_mu - mu_q)


def plan_subsidy_allocation(
    candidates: Sequence[SubsidyCandidate],
    pools: Mapping[str, QuotaPoolState],
    config: SubsidyPlannerConfig | None = None,
    township_coords: Mapping[str, tuple[float, float]] | None = None,
) -> tuple[tuple[OrderSubsidyDecision, ...], tuple[BorrowRange, ...], tuple[TownshipQuotaBalance, ...], dict[str, Any]]:
    """执行完整额度裁定与重排，返回（逐单决策, 借调范围, 乡镇账, 汇总元数据）。

    ``pools`` 必须是事务内读取到的最新账面状态；本函数纯计算、不落库。
    """
    cfg = config or SubsidyPlannerConfig()
    quantum = cfg.quantum

    # 1) 可行性 + 额度约束重排
    assessed: list[tuple[SubsidyCandidate, FeasibilityAssessment]] = [
        (cand, assess_order_feasibility(cand, cfg)) for cand in candidates
    ]
    assessed.sort(key=lambda pair: quota_rerank_key(pair[0], pair[1]))

    plans: dict[str, _OrderPlan] = {}
    ordered_plans: list[_OrderPlan] = []
    for position, (cand, feas) in enumerate(assessed, start=1):
        plan = _OrderPlan(candidate=cand, feasibility=feas, position=position)
        plans[cand.order_id] = plan
        ordered_plans.append(plan)
        if not feas.feasible:
            plan.decision = DECISION_REJECTED
            plan.reject_reason = REJECT_WINDOW_INFEASIBLE
            plan.unmet_mu = Decimal("0.00")

    # 乡镇名解析（候选自带名优先，其次池账面名）
    def township_name(tid: str) -> str:
        for cand in candidates:
            if cand.township_id == tid and cand.township_name:
                return cand.township_name
        state = pools.get(tid)
        return state.township_name if state else tid

    all_tids = sorted(set(pools.keys()) | {cand.township_id for cand in candidates})

    # 池内可用余量（本事务快照），随分配扣减
    remaining: dict[str, Decimal] = {
        tid: qmu(pools[tid].available_mu if tid in pools else Decimal("0")) for tid in all_tids
    }
    quota_mu: dict[str, Decimal] = {
        tid: qmu(pools[tid].quota_mu) if tid in pools else Decimal("0.00") for tid in all_tids
    }
    occupied_initial: dict[str, Decimal] = {
        tid: qmu(pools[tid].occupied_mu) if tid in pools else Decimal("0.00") for tid in all_tids
    }

    own_feasible_demand: dict[str, Decimal] = {tid: Decimal("0.00") for tid in all_tids}
    for plan in ordered_plans:
        if plan.feasibility.feasible:
            tid = plan.candidate.township_id
            own_feasible_demand[tid] = qmu(own_feasible_demand.get(tid, Decimal("0")) + plan.candidate.area_mu)

    own_approved: dict[str, Decimal] = {tid: Decimal("0.00") for tid in all_tids}
    borrowed_in: dict[str, Decimal] = {tid: Decimal("0.00") for tid in all_tids}
    borrowed_out: dict[str, Decimal] = {tid: Decimal("0.00") for tid in all_tids}

    def take_from_pool(tid: str, amount: Decimal) -> Decimal:
        """从 tid 池取 ``min(余量, amount)``（量子化），返回实际取出亩数。"""
        want = qmu(amount)
        avail = remaining.get(tid, Decimal("0.00"))
        taken = qmu(min(want, avail))
        remaining[tid] = qmu(avail - taken)
        return taken

    # 2) 本乡额度优先：按乡镇分组，组内按额度重排名次处理本乡可行单
    for tid in all_tids:
        township_plans = [
            plan
            for plan in ordered_plans
            if plan.candidate.township_id == tid and plan.feasibility.feasible
        ]
        township_plans.sort(key=lambda p: p.position)
        for plan in township_plans:
            if plan.unmet_mu <= 0:
                continue
            taken = take_from_pool(tid, plan.unmet_mu)
            if taken > 0:
                plan.add_source(
                    tid=tid,
                    name=township_name(tid),
                    source_type=SOURCE_OWN_TOWNSHIP,
                    mu=taken,
                    distance=0.0,
                )
                own_approved[tid] = qmu(own_approved[tid] + taken)

    # 3) 裁定可借范围：出借乡覆盖本乡同窗可行需求后的净余量
    #    lendable[L] 同时受「配置是否保留本乡需求」与池内实际剩余约束。
    lendable: dict[str, Decimal] = {}
    reserve: dict[str, Decimal] = {}
    for tid in all_tids:
        avail = remaining.get(tid, Decimal("0.00"))  # 本乡分配后的净余量
        demand = own_feasible_demand.get(tid, Decimal("0.00"))
        if cfg.reserve_lender_own_demand:
            reserved = qmu(min(demand, quota_mu.get(tid, Decimal("0")) - occupied_initial.get(tid, Decimal("0"))))
            # 本乡分配已经把需求吃掉；保留口径以需求与初始可用的较小值登记
            lendable[tid] = qmu(max(Decimal("0"), avail))
            reserve[tid] = reserved
        else:
            reserve[tid] = Decimal("0.00")
            lendable[tid] = avail

    # 4) 跨乡借调：缺额单按重排顺序，逐源填充（本乡残量已在阶段 2 尝试过；
    #    这里按距离升序、乡镇 id 兜底选择邻乡净余量）。
    borrow_usage: dict[tuple[str, str], Decimal] = {}  # (borrower_tid, lender_tid) -> granted
    borrow_ranges: list[BorrowRange] = []

    shortfall_plans = [
        plan for plan in ordered_plans if plan.feasibility.feasible and plan.unmet_mu > 0
    ]
    for plan in shortfall_plans:
        borrower_tid = plan.candidate.township_id
        request_unmet = plan.unmet_mu
        eligible_lenders: list[tuple[float, str, float]] = []
        for lender_tid in all_tids:
            if lender_tid == borrower_tid:
                continue
            cap = lendable.get(lender_tid, Decimal("0.00"))
            if cap <= 0:
                continue
            distance = _township_distance(
                borrower_tid, lender_tid, township_coords, plan.candidate.distance_km
            )
            within_scope = distance <= float(cfg.borrow_max_distance_km)
            if not cfg.allow_neighbor_borrow or not within_scope:
                continue
            eligible_lenders.append((distance, lender_tid, float(cap)))
        eligible_lenders.sort(key=lambda item: (item[0], item[1]))

        for distance, lender_tid, _cap_float in eligible_lenders:
            if plan.unmet_mu <= 0:
                break
            taken = take_from_pool(lender_tid, plan.unmet_mu)
            if taken <= 0:
                continue
            plan.add_source(
                tid=lender_tid,
                name=township_name(lender_tid),
                source_type=SOURCE_NEIGHBOR_BORROW,
                mu=taken,
                distance=distance,
            )
            borrowed_in[borrower_tid] = qmu(borrowed_in[borrower_tid] + taken)
            borrowed_out[lender_tid] = qmu(borrowed_out[lender_tid] + taken)
            key = (borrower_tid, lender_tid)
            borrow_usage[key] = qmu(borrow_usage.get(key, Decimal("0")) + taken)

        # 结单判定
        approved_total = qmu(plan.candidate.area_mu - plan.unmet_mu)
        if plan.unmet_mu <= 0:
            plan.decision = DECISION_APPROVED
        elif cfg.allow_partial_grant and approved_total >= quantum:
            plan.decision = DECISION_PARTIAL
            plan.reject_reason = REJECT_QUOTA_EXHAUSTED
        else:
            plan.decision = DECISION_REJECTED
            plan.reject_reason = REJECT_QUOTA_EXHAUSTED
            # 整单模式下不应留下部分来源；回滚本单已取额度到池中，保持「整单获批」语义
            if not cfg.allow_partial_grant:
                for line in plan.sources:
                    remaining[line.source_township_id] = qmu(
                        remaining.get(line.source_township_id, Decimal("0")) + line.mu
                    )
                    if line.source_type == SOURCE_OWN_TOWNSHIP:
                        own_approved[line.source_township_id] = qmu(
                            own_approved[line.source_township_id] - line.mu
                        )
                    else:
                        borrowed_out[line.source_township_id] = qmu(
                            borrowed_out[line.source_township_id] - line.mu
                        )
                        bkey = (borrower_tid, line.source_township_id)
                        borrow_usage[bkey] = qmu(borrow_usage.get(bkey, Decimal("0")) - line.mu)
                        borrowed_in[borrower_tid] = qmu(borrowed_in[borrower_tid] - line.mu)
                plan.sources = []
                approved_total = Decimal("0.00")

    # 5) 汇总借调范围裁定行（每个存在缺额的借入乡 × 有净余量的出借乡）
    borrower_shortfall: dict[str, Decimal] = {}
    for plan in shortfall_plans:
        # 借调需求按原始请求中未由本乡满足的口径登记（含最终被驳回的单）
        own_line_mu = sum(
            (line.mu for line in plan.sources if line.source_type == SOURCE_OWN_TOWNSHIP),
            Decimal("0"),
        )
        short = qmu(plan.candidate.area_mu - own_line_mu)
        borrower_shortfall[plan.candidate.township_id] = qmu(
            borrower_shortfall.get(plan.candidate.township_id, Decimal("0")) + short
        )

    for borrower_tid in sorted(borrower_shortfall):
        for lender_tid in all_tids:
            if lender_tid == borrower_tid:
                continue
            demand_l = own_feasible_demand.get(lender_tid, Decimal("0"))
            initial_avail = qmu(quota_mu.get(lender_tid, Decimal("0")) - occupied_initial.get(lender_tid, Decimal("0")))
            distance = _township_distance(borrower_tid, lender_tid, township_coords)
            within_scope = distance <= float(cfg.borrow_max_distance_km)
            granted = borrow_usage.get((borrower_tid, lender_tid), Decimal("0"))
            # 可借范围 = 出借乡初始可用 - 其本乡同窗可行需求保留（不为负），
            # 且不超过本乡分配后的实际净余量口径。
            adjudicated_cap = qmu(max(Decimal("0"), initial_avail - demand_l)) if cfg.reserve_lender_own_demand else initial_avail
            if adjudicated_cap <= 0 and granted <= 0:
                continue
            if not cfg.allow_neighbor_borrow:
                allowed = False
                reason = "policy_disallows_neighbor_borrow"
            elif not within_scope:
                allowed = False
                reason = f"distance_{distance:.1f}km_exceeds_scope_{cfg.borrow_max_distance_km:.1f}km"
            elif demand_l > initial_avail:
                allowed = False
                reason = "lender_own_window_demand_exceeds_quota_reserved"
            else:
                allowed = True
                reason = "within_feasible_borrow_scope" if granted > 0 else "scope_open_but_no_allocation_needed"
            borrow_ranges.append(
                BorrowRange(
                    borrower_township_id=borrower_tid,
                    borrower_township_name=township_name(borrower_tid),
                    lender_township_id=lender_tid,
                    lender_township_name=township_name(lender_tid),
                    distance_km=round(distance, 3),
                    lender_quota_mu=quota_mu.get(lender_tid, Decimal("0")),
                    lender_occupied_mu=occupied_initial.get(lender_tid, Decimal("0")),
                    lender_own_feasible_demand_mu=demand_l,
                    reserved_for_lender_mu=qmu(min(demand_l, initial_avail)),
                    lendable_mu=adjudicated_cap,
                    requested_borrow_mu=borrower_shortfall[borrower_tid],
                    adjudicated_borrow_mu=granted,
                    within_distance_scope=within_scope,
                    borrow_allowed=allowed,
                    reason=reason,
                )
            )
    borrow_ranges.sort(key=lambda r: (r.borrower_township_id, r.distance_km, r.lender_township_id))

    # 6) 组装逐单决策（按重排名次）
    decisions: list[OrderSubsidyDecision] = []
    for plan in ordered_plans:
        # 阶段 A 已被本乡额度整单满足的单不会进入借调队列，在此定稿
        if (
            plan.feasibility.feasible
            and plan.decision == DECISION_REJECTED
            and plan.reject_reason is None
            and plan.unmet_mu <= 0
        ):
            plan.decision = DECISION_APPROVED
        if plan.decision == DECISION_APPROVED:
            approved_mu = qmu(plan.candidate.area_mu)
        elif plan.decision == DECISION_PARTIAL:
            approved_mu = qmu(plan.candidate.area_mu - plan.unmet_mu)
        else:
            approved_mu = Decimal("0.00")
        decisions.append(
            OrderSubsidyDecision(
                order_id=plan.candidate.order_id,
                batch_id=plan.candidate.batch_id,
                township_id=plan.candidate.township_id,
                township_name=plan.candidate.township_name or township_name(plan.candidate.township_id),
                machine_type=plan.candidate.machine_type,
                requested_mu=qmu(plan.candidate.area_mu),
                approved_mu=approved_mu,
                decision=plan.decision,
                rerank_position=plan.position,
                feasibility=plan.feasibility,
                quota_sources=tuple(plan.sources),
                reject_reason_code=plan.reject_reason,
                lifecycle_stage=STAGE_GRANTED if plan.decision in (DECISION_APPROVED, DECISION_PARTIAL) else "REJECTED",
                priority_key=quota_rerank_key(plan.candidate, plan.feasibility),
            )
        )

    # 7) 乡镇账（计划提交后口径：occupied = 初始占用 + 本批各来源占用）
    balances: list[TownshipQuotaBalance] = []
    for tid in sorted(all_tids):
        delta = qmu(own_approved[tid] + borrowed_out[tid])
        occupied_after = qmu(occupied_initial[tid] + delta)
        balances.append(
            TownshipQuotaBalance(
                township_id=tid,
                township_name=township_name(tid),
                quota_mu=quota_mu[tid],
                occupied_mu=occupied_after,
                available_mu=qmu(quota_mu[tid] - occupied_after),
                own_feasible_demand_mu=own_feasible_demand[tid],
                own_approved_mu=own_approved[tid],
                borrowed_in_mu=borrowed_in[tid],
                borrowed_out_mu=borrowed_out[tid],
            )
        )

    # 8) 守恒校验
    source_sum = qmu(sum((line.mu for d in decisions for line in d.quota_sources), Decimal("0")))
    approved_sum = qmu(sum((d.approved_mu for d in decisions), Decimal("0")))
    assert source_sum == approved_sum, f"source lines {source_sum} != approved {approved_sum}"
    for balance in balances:
        if balance.occupied_mu > balance.quota_mu:
            raise AssertionError(
                f"quota overcommit in plan for {balance.township_id}: "
                f"occupied={balance.occupied_mu} quota={balance.quota_mu}"
            )

    metadata = {
        "remaining": remaining,
        "own_approved": own_approved,
        "borrowed_in": borrowed_in,
        "borrowed_out": borrowed_out,
        "lendable": lendable,
        "borrow_usage": borrow_usage,
        "own_feasible_demand": own_feasible_demand,
    }
    return tuple(decisions), tuple(borrow_ranges), tuple(balances), metadata
