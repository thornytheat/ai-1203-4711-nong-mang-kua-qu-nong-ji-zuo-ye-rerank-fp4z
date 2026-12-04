"""M8 补贴亩数额度落实与跨乡借调裁定子包。"""

from farm_machinery_rerank.subsidy_quota.contracts import (
    AREA_QUANTUM,
    CANCEL_ACTION_ALREADY_RELEASED,
    CANCEL_ACTION_GRANT_NOT_FOUND,
    CANCEL_ACTION_RELEASED,
    CANCEL_ACTION_RETAINED,
    DECISION_APPROVED,
    DECISION_PARTIAL,
    DECISION_REJECTED,
    REJECT_QUOTA_EXHAUSTED,
    REJECT_WINDOW_INFEASIBLE,
    RESULT_ALL_APPROVED,
    RESULT_DRY_RUN,
    RESULT_EMPTY,
    RESULT_QUOTA_CONSTRAINED,
    SOURCE_NEIGHBOR_BORROW,
    SOURCE_OWN_TOWNSHIP,
    STAGE_CANCELLED_RELEASED,
    STAGE_CANCELLED_RETAINED,
    STAGE_DISPATCHED,
    STAGE_GRANTED,
    BorrowRange,
    CancellationReceipt,
    DepartureReceipt,
    FeasibilityAssessment,
    OrderSubsidyDecision,
    QuotaPoolState,
    QuotaSnapshot,
    QuotaSourceLine,
    SubsidyAllocationResult,
    SubsidyCandidate,
    SubsidyPlannerConfig,
    SubsidyQuotaError,
    SubsidyQuotaSpec,
    QuotaOvercommitError,
    SubsidyGrantNotFound,
    qmu,
)
from farm_machinery_rerank.subsidy_quota.planner import (
    assess_order_feasibility,
    haversine_distance_km,
    plan_subsidy_allocation,
    quota_rerank_key,
)
from farm_machinery_rerank.subsidy_quota.service import SubsidyQuotaService

# 命名别名：与仓库既有 ``<domain>_<role>`` 模块风格（如 county_balance_guard）对齐，
# 便于不同调用方以 Guard / Ledger / Allocator 语义引用同一台账服务。
SubsidyQuotaGuardService = SubsidyQuotaService
SubsidyQuotaLedgerService = SubsidyQuotaService
SubsidyAllocationService = SubsidyQuotaService
SubsidyQuotaAllocator = SubsidyQuotaService

__all__ = [
    # service
    "SubsidyQuotaService",
    "SubsidyQuotaGuardService",
    "SubsidyQuotaLedgerService",
    "SubsidyAllocationService",
    "SubsidyQuotaAllocator",
    # planner
    "plan_subsidy_allocation",
    "assess_order_feasibility",
    "quota_rerank_key",
    "haversine_distance_km",
    # contracts / config
    "SubsidyPlannerConfig",
    "SubsidyQuotaSpec",
    "SubsidyCandidate",
    "SubsidyAllocationResult",
    "OrderSubsidyDecision",
    "QuotaSourceLine",
    "FeasibilityAssessment",
    "BorrowRange",
    "QuotaPoolState",
    "QuotaSnapshot",
    "CancellationReceipt",
    "DepartureReceipt",
    # constants
    "AREA_QUANTUM",
    "DECISION_APPROVED",
    "DECISION_PARTIAL",
    "DECISION_REJECTED",
    "SOURCE_OWN_TOWNSHIP",
    "SOURCE_NEIGHBOR_BORROW",
    "STAGE_GRANTED",
    "STAGE_DISPATCHED",
    "STAGE_CANCELLED_RELEASED",
    "STAGE_CANCELLED_RETAINED",
    "REJECT_WINDOW_INFEASIBLE",
    "REJECT_QUOTA_EXHAUSTED",
    "CANCEL_ACTION_RELEASED",
    "CANCEL_ACTION_RETAINED",
    "CANCEL_ACTION_ALREADY_RELEASED",
    "CANCEL_ACTION_GRANT_NOT_FOUND",
    "RESULT_ALL_APPROVED",
    "RESULT_QUOTA_CONSTRAINED",
    "RESULT_EMPTY",
    "RESULT_DRY_RUN",
    "SubsidyQuotaError",
    "QuotaOvercommitError",
    "SubsidyGrantNotFound",
    "qmu",
]
