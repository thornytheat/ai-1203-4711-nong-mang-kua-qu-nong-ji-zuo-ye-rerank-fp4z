"""兼容性 shim：补贴额度守卫（M8）的规范实现位于 ``farm_machinery_rerank.subsidy_quota``。

保留与 ``county_balance_guard`` 同风格的模块名，便于按
``from farm_machinery_rerank.subsidy_quota_guard import SubsidyQuotaGuardService``
方式引用。
"""

from __future__ import annotations

from farm_machinery_rerank.subsidy_quota import *  # noqa: F401,F403
from farm_machinery_rerank.subsidy_quota import (  # noqa: F401
    SubsidyAllocationResult,
    SubsidyCandidate,
    SubsidyPlannerConfig,
    SubsidyQuotaService,
    SubsidyQuotaSpec,
    plan_subsidy_allocation,
)

SubsidyQuotaGuardService = SubsidyQuotaService
SubsidyQuotaLedgerService = SubsidyQuotaService
SubsidyAllocationService = SubsidyQuotaService
SubsidyQuotaAllocator = SubsidyQuotaService

__all__ = [
    "SubsidyQuotaService",
    "SubsidyQuotaGuardService",
    "SubsidyQuotaLedgerService",
    "SubsidyAllocationService",
    "SubsidyQuotaAllocator",
    "SubsidyQuotaSpec",
    "SubsidyPlannerConfig",
    "SubsidyCandidate",
    "SubsidyAllocationResult",
    "plan_subsidy_allocation",
]
