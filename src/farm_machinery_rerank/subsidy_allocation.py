"""兼容性 shim：补贴亩数分配 / 回执能力的规范实现位于 ``farm_machinery_rerank.subsidy_quota``。"""

from __future__ import annotations

from farm_machinery_rerank.subsidy_quota import *  # noqa: F401,F403
from farm_machinery_rerank.subsidy_quota import (  # noqa: F401
    BorrowRange,
    CancellationReceipt,
    OrderSubsidyDecision,
    QuotaSourceLine,
    SubsidyAllocationResult,
    SubsidyCandidate,
    SubsidyPlannerConfig,
    SubsidyQuotaService,
    SubsidyQuotaSpec,
    plan_subsidy_allocation,
)

SubsidyAllocationService = SubsidyQuotaService
SubsidyQuotaAllocator = SubsidyQuotaService
SubsidyQuotaGuardService = SubsidyQuotaService

__all__ = [
    "SubsidyQuotaService",
    "SubsidyAllocationService",
    "SubsidyQuotaAllocator",
    "SubsidyQuotaGuardService",
    "SubsidyQuotaSpec",
    "SubsidyPlannerConfig",
    "SubsidyCandidate",
    "SubsidyAllocationResult",
    "OrderSubsidyDecision",
    "QuotaSourceLine",
    "BorrowRange",
    "CancellationReceipt",
    "plan_subsidy_allocation",
]
