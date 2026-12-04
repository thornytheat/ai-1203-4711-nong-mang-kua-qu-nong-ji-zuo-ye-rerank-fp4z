from __future__ import annotations

import copy
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

from farm_machinery_rerank.config_loader import (
    DispatchRuntimeSettings,
    load_runtime_settings,
)
from farm_machinery_rerank.county_balance_guard import (
    CountyBalanceGuardService,
    TownshipQuotaDemand,
)
from farm_machinery_rerank.crop_window_ranker import (
    CropWindowRankerService,
    RankerConfig,
)
from farm_machinery_rerank.fleet_mix_reranker import (
    DEFAULT_PIPELINE_DAG,
    FleetMixConfig,
    FleetMixRerankerService,
    RerankCacheContext,
)
from farm_machinery_rerank.harvest_task_intake import HarvestTaskIntakeService
from farm_machinery_rerank.noshow_calibrator import (
    CalibrationArtifacts,
    CalibrationConfig,
    NoShowCalibratorService,
)
from farm_machinery_rerank.route_cost_estimator import (
    HistoricalRouteSample,
    RouteCostEstimatorService,
    RouteEstimatorConfig,
    load_historical_route_samples,
)
from farm_machinery_rerank.subsidy_quota import (
    SubsidyCandidate,
    SubsidyPlannerConfig,
    SubsidyQuotaService,
    SubsidyQuotaSpec,
)
from farm_machinery_rerank.tractor_dispatch_log import TractorDispatchLogService


class FarmMachineryDispatchPipeline:
    """End-to-end county harvest machinery dispatch orchestration across all 7 domain modules."""

    def __init__(self, settings: DispatchRuntimeSettings | None = None) -> None:
        self._settings = settings or load_runtime_settings()
        self._ledger = TractorDispatchLogService(self._settings.db_path)
        self._historical_samples: list[HistoricalRouteSample] = []
        if self._settings.history_csv_path.is_file():
            self._historical_samples = load_historical_route_samples(
                self._settings.history_csv_path
            )
        self._intake = self._build_intake_service()
        self._route_estimator = self._build_route_estimator()
        self._calibrator = self._build_calibrator()
        self._ranker = self._build_ranker()
        self._fleet_reranker = self._build_fleet_reranker()
        self._balance_guard = CountyBalanceGuardService(
            subsidy_quantum=self._settings.subsidy_quantum
        )
        self._subsidy_quota = self._build_subsidy_quota_service()
        self._calibration_artifacts: CalibrationArtifacts = self._bootstrap_calibration()

    @property
    def settings(self) -> DispatchRuntimeSettings:
        return self._settings

    @property
    def ledger(self) -> TractorDispatchLogService:
        return self._ledger

    @property
    def subsidy_quota(self) -> SubsidyQuotaService:
        """M8 补贴亩数额度台账（幂等分配 / 并发守恒 / 撤单裁定）。"""
        return self._subsidy_quota

    def _build_subsidy_quota_service(self) -> SubsidyQuotaService:
        sq_cfg = self._settings.policy_data.get("subsidy_quota", {}) or {}
        planner_config = SubsidyPlannerConfig(
            quantum=self._settings.subsidy_quantum,
            feasibility_buffer_minutes=float(sq_cfg.get("feasibility_buffer_minutes", 0.0)),
            borrow_max_distance_km=float(sq_cfg.get("borrow_max_distance_km", 60.0)),
            allow_neighbor_borrow=bool(sq_cfg.get("allow_neighbor_borrow", True)),
            allow_partial_grant=bool(sq_cfg.get("allow_partial_grant", False)),
            reserve_lender_own_demand=bool(sq_cfg.get("reserve_lender_own_demand", True)),
        )
        return SubsidyQuotaService(
            db_path=self._settings.db_path,
            quantum=self._settings.subsidy_quantum,
            planner_config=planner_config,
            catalog_townships=self._settings.catalog_data.get("townships", {}),
        )

    @property
    def calibration_artifacts(self) -> CalibrationArtifacts:
        return self._calibration_artifacts

    def _build_intake_service(self) -> HarvestTaskIntakeService:
        machine_types = self._settings.catalog_data.get("machine_types", {}).keys()
        townships = self._settings.catalog_data.get("townships", {}).keys()
        return HarvestTaskIntakeService(
            allowed_machine_types=machine_types,
            allowed_townships=townships,
            window_version=self._settings.window_version,
            earliest_bound=self._settings.earliest_window_bound,
            latest_bound=self._settings.latest_window_bound,
        )

    def _build_route_estimator(self) -> RouteCostEstimatorService:
        route_cfg = self._settings.policy_data["route_cost"]
        catalog_machines = self._settings.catalog_data["machine_types"]
        fuel_map = {
            m_type: float(spec["fuel_l_per_km"]) for m_type, spec in catalog_machines.items()
        }
        work_map = {
            m_type: float(spec["work_mu_per_hour"]) for m_type, spec in catalog_machines.items()
        }
        config = RouteEstimatorConfig(
            road_detour_factor=float(route_cfg["road_detour_factor"]),
            diesel_price_cny_per_l=Decimal(str(route_cfg["diesel_price_cny_per_l"])),
            toll_cny_per_km_cross_county=Decimal(str(route_cfg["toll_cny_per_km_cross_county"])),
            avg_speed_kmh=float(route_cfg["avg_speed_kmh"]),
            delay_prior_weight=float(route_cfg["delay_prior_weight"]),
            machine_fuel_l_per_km=fuel_map,
            machine_work_mu_per_hour=work_map,
        )
        return RouteCostEstimatorService(config)

    def _build_calibrator(self) -> NoShowCalibratorService:
        cal_cfg = self._settings.policy_data["noshow_calibration"]
        config = CalibrationConfig(
            calibration_version=str(cal_cfg["calibration_version"]),
            default_temperature=float(cal_cfg["default_temperature"]),
            ood_distance_threshold=float(cal_cfg["ood_distance_threshold"]),
            ood_energy_threshold=float(cal_cfg["ood_energy_threshold"]),
            accept_risk_threshold=float(cal_cfg["accept_risk_threshold"]),
            ece_bins=int(cal_cfg.get("ece_bins", 8)),
        )
        return NoShowCalibratorService(config)

    def _build_ranker(self) -> CropWindowRankerService:
        rank_cfg = self._settings.policy_data["ranking"]
        weights = rank_cfg["fusion_weights"]
        config = RankerConfig(
            rrf_k=int(rank_cfg["rrf_k"]),
            urgency_weight=float(weights["window_urgency"]),
            economy_weight=float(weights["route_economy"]),
            reliability_weight=float(weights["reliability"]),
            ips_decay_exponent=float(rank_cfg["ips_decay_exponent"]),
            ips_min_propensity=float(rank_cfg["ips_min_propensity"]),
        )
        return CropWindowRankerService(config)

    def _build_fleet_reranker(self) -> FleetMixRerankerService:
        mix_cfg = self._settings.policy_data["fleet_mix"]
        config = FleetMixConfig(
            top_k=int(mix_cfg["top_k"]),
            diversity_lambda=float(mix_cfg["diversity_lambda"]),
            consecutive_same_type_penalty=float(mix_cfg["consecutive_same_type_penalty"]),
            min_type_floor={
                str(k): int(v) for k, v in mix_cfg.get("min_type_floor", {}).items()
            },
        )
        return FleetMixRerankerService(config)

    def _bootstrap_calibration(self) -> CalibrationArtifacts:
        existing_policy = self._ledger.get_active_policy()
        if existing_policy is not None:
            self._settings.policy_data["window_version"] = existing_policy.window_version
            self._settings.policy_data["noshow_calibration"]["calibration_version"] = (
                existing_policy.calibration_version
            )
            self._settings.policy_data["noshow_calibration"]["ood_distance_threshold"] = (
                existing_policy.ood_distance_threshold
            )
            self._settings.refresh_hash()
            self._intake = self._build_intake_service()
            self._calibrator = self._build_calibrator()
            return self._calibrator.fit_calibration(
                samples=self._historical_samples,
                cutoff_timestamp=self._settings.cutoff_timestamp,
                calibration_version=existing_policy.calibration_version,
                temperature_override=existing_policy.calibration_temperature,
            )

        artifacts = self._calibrator.fit_calibration(
            samples=self._historical_samples,
            cutoff_timestamp=self._settings.cutoff_timestamp,
        )
        self._ledger.register_active_policy(
            window_version=self._settings.window_version,
            calibration_artifacts=artifacts,
            policy_hash=self._settings.policy_hash,
        )
        return artifacts

    def recalibrate(
        self,
        calibration_version: str | None = None,
        temperature_override: float | None = None,
        cutoff_timestamp: datetime | None = None,
    ) -> dict[str, Any]:
        """Refits calibration parameters on historical data and persists new active version."""
        active_cutoff = cutoff_timestamp or self._settings.cutoff_timestamp
        next_version = calibration_version or self._calibration_artifacts.calibration_version
        artifacts = self._calibrator.fit_calibration(
            samples=self._historical_samples,
            cutoff_timestamp=active_cutoff,
            calibration_version=next_version,
            temperature_override=temperature_override,
        )
        self._calibration_artifacts = artifacts
        self._settings.policy_data["noshow_calibration"]["calibration_version"] = next_version
        self._settings.refresh_hash()
        policy_record = self._ledger.register_active_policy(
            window_version=self._settings.window_version,
            calibration_artifacts=artifacts,
            policy_hash=self._settings.policy_hash,
        )
        return {
            "policy_version": policy_record.to_dict(),
            "calibration": artifacts.to_dict(),
        }

    def update_policy_state(
        self,
        window_version: str | None = None,
        calibration_version: str | None = None,
        temperature_override: float | None = None,
        diversity_lambda: float | None = None,
        total_machine_slots: int | None = None,
    ) -> dict[str, Any]:
        """Updates persisted window/calibration/policy versions so downstream caches invalidate."""
        updated_policy = copy.deepcopy(self._settings.policy_data)
        if window_version:
            updated_policy["window_version"] = window_version
        if calibration_version:
            updated_policy["noshow_calibration"]["calibration_version"] = calibration_version
        if diversity_lambda is not None:
            updated_policy["fleet_mix"]["diversity_lambda"] = float(diversity_lambda)
        if total_machine_slots is not None:
            updated_policy["county_balance"]["total_machine_slots"] = int(total_machine_slots)

        self._settings.policy_data = updated_policy
        self._settings.refresh_hash()
        self._intake = self._build_intake_service()
        self._calibrator = self._build_calibrator()
        if diversity_lambda is not None:
            self._fleet_reranker = self._build_fleet_reranker()

        artifacts = self._calibrator.fit_calibration(
            samples=self._historical_samples,
            cutoff_timestamp=self._settings.cutoff_timestamp,
            calibration_version=updated_policy["noshow_calibration"]["calibration_version"],
            temperature_override=temperature_override,
        )
        self._calibration_artifacts = artifacts
        policy_record = self._ledger.register_active_policy(
            window_version=self._settings.window_version,
            calibration_artifacts=artifacts,
            policy_hash=self._settings.policy_hash,
        )
        return {
            "policy_version": policy_record.to_dict(),
            "calibration": artifacts.to_dict(),
            "policy_hash": self._settings.policy_hash,
        }

    def intake_only(self, payload: dict[str, Any]) -> dict[str, Any]:
        batch = self._intake.ingest_payload(payload)
        return {
            "summary": batch.summary.to_dict(),
            "valid_orders": [item.to_dict() for item in batch.valid_orders],
            "quarantined_orders": [item.to_dict() for item in batch.quarantined_orders],
        }

    def run_dispatch(
        self,
        payload: dict[str, Any],
        township_demands: Sequence[TownshipQuotaDemand] | None = None,
        total_slots_override: int | None = None,
        total_subsidy_mu_override: Decimal | None = None,
        persist: bool = True,
        subsidy_quota_spec: dict[str, Any] | SubsidyQuotaSpec | None = None,
    ) -> dict[str, Any]:
        """Executes full M1..M7 dispatch ranking, fleet mix rerank, balance guard,
        M8 subsidy-mu quota adjudication, and SQLite log."""
        payload_with_version = dict(payload)
        payload_with_version["window_version"] = self._settings.window_version
        intake_batch = self._intake.ingest_payload(payload_with_version)

        route_batch = self._route_estimator.estimate_batch(
            orders=intake_batch.valid_orders,
            historical_samples=self._historical_samples,
            cutoff_timestamp=self._settings.cutoff_timestamp,
        )
        noshow_batch = self._calibrator.evaluate_batch(
            orders=intake_batch.valid_orders,
            route_estimates=route_batch.estimates,
            artifacts=self._calibration_artifacts,
        )
        ranking_batch = self._ranker.rank_candidates(
            orders=intake_batch.valid_orders,
            route_estimates=route_batch.estimates,
            noshow_predictions=noshow_batch.predictions,
            dispatch_time=intake_batch.dispatch_time,
            window_version=self._settings.window_version,
            calibration_hash=self._calibration_artifacts.parameter_hash,
        )
        cache_context = RerankCacheContext(
            code_version=self._settings.code_version,
            policy_hash=self._settings.policy_hash,
            window_version=self._settings.window_version,
            calibration_hash=self._calibration_artifacts.parameter_hash,
            stage_edges=DEFAULT_PIPELINE_DAG,
        )
        fleet_result = self._fleet_reranker.rerank(
            candidates=ranking_batch.ranked_candidates,
            context=cache_context,
        )

        demands = (
            list(township_demands)
            if township_demands is not None
            else self._balance_guard.build_demands_from_catalog(
                self._settings.catalog_data["townships"]
            )
        )
        slots_budget = (
            total_slots_override
            if total_slots_override is not None
            else self._settings.total_machine_slots
        )
        subsidy_budget = (
            total_subsidy_mu_override
            if total_subsidy_mu_override is not None
            else self._settings.total_subsidy_mu
        )
        quota_report = self._balance_guard.audit_dispatch_balance(
            reranked_items=fleet_result.items,
            demands=demands,
            total_slots_budget=slots_budget,
            total_subsidy_mu_budget=subsidy_budget,
        )

        # M8：在精排重排结果上落实补贴亩数——可行性裁定、本乡优先、邻乡借调
        # 范围裁定与额度约束下重排；同一 batch_id 重试幂等回放，并发事务守恒。
        subsidy_candidates = self._build_subsidy_candidates(
            fleet_items=fleet_result.items,
            valid_orders=intake_batch.valid_orders,
            route_estimates=route_batch.estimates,
            batch_id=intake_batch.batch_id,
            decision_time=intake_batch.dispatch_time,
        )
        subsidy_spec = self._resolve_subsidy_quota_spec(
            payload=payload,
            explicit_spec=subsidy_quota_spec,
            quota_report=quota_report,
        )
        subsidy_result = self._subsidy_quota.allocate_batch(
            batch_id=intake_batch.batch_id,
            candidates=subsidy_candidates,
            quota_spec=subsidy_spec,
            persist=persist,
        )
        subsidy_by_order = {decision.order_id: decision for decision in subsidy_result.decisions}

        fleet_payload = fleet_result.to_dict()
        for fleet_item in fleet_payload["items"]:
            decision = subsidy_by_order.get(str(fleet_item["order_id"]))
            if decision is None:
                fleet_item["subsidy"] = None
                continue
            decision_dict = decision.to_dict()
            fleet_item["subsidy_decision"] = decision.decision
            fleet_item["subsidy_approved_mu"] = str(decision.approved_mu)
            fleet_item["subsidy_feasible"] = decision.feasibility.feasible
            fleet_item["subsidy_quota_sources"] = decision_dict["quota_sources"]
            fleet_item["subsidy_reject_reason"] = decision.reject_reason_code

        response_snapshot: dict[str, Any] = {
            "batch_id": intake_batch.batch_id,
            "status_code": ranking_batch.status_code,
            "version_lineage": {
                "window_version": self._settings.window_version,
                "calibration_version": self._calibration_artifacts.calibration_version,
                "calibration_hash": self._calibration_artifacts.parameter_hash,
                "policy_hash": self._settings.policy_hash,
                "code_version": self._settings.code_version,
            },
            "intake": intake_batch.summary.to_dict(),
            "quarantined_orders": [item.to_dict() for item in intake_batch.quarantined_orders],
            "route_prior_profile": route_batch.prior_profile.to_dict(),
            "total_transfer_cost_cny": str(route_batch.total_transfer_cost_cny),
            "calibration": self._calibration_artifacts.to_dict(),
            "ood_rejected_order_ids": list(ranking_batch.excluded_ood_order_ids),
            "ranking_metrics": ranking_batch.metrics.to_dict(),
            "fleet_mix": fleet_payload,
            "county_balance": quota_report.to_dict(),
            "subsidy_allocation": subsidy_result.to_dict(),
            # 回执别名：不同消费方对补贴回执段的命名习惯
            "subsidy": subsidy_result.to_dict(),
            "subsidy_receipt": subsidy_result.to_dict(),
            "subsidy_quota_allocation": subsidy_result.to_dict(),
            "quota_allocation": subsidy_result.to_dict(),
        }

        if persist:
            ledger_entry = self._ledger.record_dispatch_run(
                intake_summary=intake_batch.summary,
                calibration_artifacts=self._calibration_artifacts,
                fleet_result=fleet_result,
                quota_report=quota_report,
                policy_hash=self._settings.policy_hash,
                status_code=ranking_batch.status_code,
                ood_rejected_count=noshow_batch.ood_rejected_count,
                full_snapshot=response_snapshot,
            )
            response_snapshot["ledger_entry"] = ledger_entry.to_dict()
            self._subsidy_quota.attach_run_id(intake_batch.batch_id, int(ledger_entry.run_id))

        return response_snapshot

    def _build_subsidy_candidates(
        self,
        *,
        fleet_items: Sequence[Any],
        valid_orders: Sequence[Any],
        route_estimates: Sequence[Any],
        batch_id: str,
        decision_time: datetime,
    ) -> list[SubsidyCandidate]:
        order_by_id = {order.order_id: order for order in valid_orders}
        estimate_by_id = {estimate.order_id: estimate for estimate in route_estimates}
        township_names = {
            tid: str(entry.get("name", tid))
            for tid, entry in self._settings.catalog_data.get("townships", {}).items()
        }
        candidates: list[SubsidyCandidate] = []
        for item in fleet_items:
            order = order_by_id.get(item.order_id)
            estimate = estimate_by_id.get(item.order_id)
            if order is None or estimate is None:
                continue
            candidates.append(
                SubsidyCandidate(
                    order_id=item.order_id,
                    batch_id=batch_id,
                    township_id=item.township_id,
                    township_name=township_names.get(item.township_id, item.township_id),
                    area_mu=Decimal(item.area_mu_str),
                    machine_type=item.machine_type,
                    decision_time=decision_time,
                    window_start=order.window.start,
                    window_end=order.window.end,
                    transit_minutes=float(estimate.estimated_transit_min),
                    work_hours=float(estimate.estimated_work_hours),
                    rank_score=float(item.diversity_adjusted_score),
                    dispatch_position=item.dispatch_position,
                    distance_km=float(estimate.straight_distance_km),
                    crew_id=item.crew_id,
                    crew_name=item.crew_name,
                )
            )
        return candidates

    def _resolve_subsidy_quota_spec(
        self,
        *,
        payload: dict[str, Any],
        explicit_spec: dict[str, Any] | SubsidyQuotaSpec | None,
        quota_report: Any,
    ) -> SubsidyQuotaSpec:
        """额度规格优先级：显式参数 / 请求体 subsidy_quota 段 > M6 守恒分摊目标。

        显式给出的乡镇额度覆盖 M6 目标；未显式给出的乡镇回退 M6 最大余额
        分摊值，保证额度池覆盖全部在目录乡镇。
        """
        if isinstance(explicit_spec, SubsidyQuotaSpec):
            return explicit_spec

        fallback_quota = {
            alloc.township_id: alloc.allocated_subsidy_mu for alloc in quota_report.allocations
        }
        fallback_names = {alloc.township_id: alloc.township_name for alloc in quota_report.allocations}
        default_scope = str(
            self._settings.policy_data.get("subsidy_quota", {}).get("default_scope_id", "caonan_county_subsidy")
        )

        raw_spec: Mapping[str, Any] | None = None
        if isinstance(explicit_spec, Mapping):
            raw_spec = explicit_spec
        elif isinstance(payload.get("subsidy_quota"), Mapping):
            raw_spec = payload["subsidy_quota"]

        if raw_spec is None:
            return self._subsidy_quota.build_spec_from_payload(
                None,
                fallback_quota=fallback_quota,
                fallback_names=fallback_names,
                scope_id=default_scope,
            )

        spec = self._subsidy_quota.build_spec_from_payload(raw_spec, scope_id=default_scope)
        merged_quota = dict(fallback_quota)
        merged_quota.update(spec.township_quota_mu)
        merged_names = dict(fallback_names)
        merged_names.update(spec.township_names)
        return SubsidyQuotaSpec(
            scope_id=spec.scope_id or default_scope,
            township_quota_mu=merged_quota,
            township_names=merged_names,
            township_coords=spec.township_coords,
            county_name=spec.county_name,
        )

    def _default_subsidy_scope(self) -> str:
        return str(
            self._settings.policy_data.get("subsidy_quota", {}).get(
                "default_scope_id", "caonan_county_subsidy"
            )
        )

    def subsidy_quota_snapshot(self, scope_id: str | None = None) -> dict[str, Any]:
        return self._subsidy_quota.get_snapshot(scope_id or self._default_subsidy_scope()).to_dict()

    def subsidy_allocation_receipt(self, batch_id: str) -> dict[str, Any] | None:
        result = self._subsidy_quota.get_batch_allocation(batch_id)
        return result.to_dict() if result is not None else None

    def mark_order_departed(
        self,
        order_id: str,
        *,
        departed_at: datetime | str | None = None,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        return self._subsidy_quota.mark_order_departed(
            order_id,
            departed_at=departed_at,
            batch_id=batch_id,
        ).to_dict()

    def cancel_dispatch_order(
        self,
        order_id: str,
        *,
        record_id: str | None = None,
        cancel_time: datetime | str | None = None,
        dispatched: bool | None = None,
        departure_time: datetime | str | None = None,
        reason: str | None = None,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        return self._subsidy_quota.cancel_order(
            order_id,
            record_id=record_id,
            cancel_time=cancel_time,
            dispatched=dispatched,
            departure_time=departure_time,
            reason=reason,
            batch_id=batch_id,
        ).to_dict()

    def upsert_subsidy_quota(self, payload: dict[str, Any]) -> dict[str, Any]:
        spec = self._subsidy_quota.build_spec_from_payload(payload)
        return self._subsidy_quota.ensure_scope(spec).to_dict()

    def run_dispatch_file(
        self,
        input_path: Path | str,
        quota_path: Path | str | None = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        payload = json.loads(Path(input_path).read_text(encoding="utf-8"))
        demands: list[TownshipQuotaDemand] | None = None
        slots_override: int | None = None
        subsidy_override: Decimal | None = None
        subsidy_spec: dict[str, Any] | None = None
        if quota_path is not None:
            quota_data = json.loads(Path(quota_path).read_text(encoding="utf-8"))
            slots_override = int(quota_data["total_machine_slots"])
            subsidy_override = Decimal(str(quota_data["total_subsidy_mu"]))
            demands = [
                TownshipQuotaDemand(
                    township_id=str(item["township_id"]),
                    township_name=str(item["township_name"]),
                    weight=Decimal(str(item["weight"])),
                    requested_slots=int(item.get("requested_slots", 0)),
                )
                for item in quota_data["townships"]
            ]
            # 配额文件可显式给出各乡镇补贴亩数（subsidy_mu / quota_mu），
            # 作为 M8 额度池的权威额度来源；缺省则回退 M6 最大余额分摊目标。
            township_specs: list[dict[str, Any]] = []
            has_explicit_mu = False
            for item in quota_data["townships"]:
                entry: dict[str, Any] = {
                    "township_id": str(item["township_id"]),
                    "township_name": str(item["township_name"]),
                }
                for mu_key in ("subsidy_mu", "quota_mu", "allocated_subsidy_mu"):
                    if item.get(mu_key) is not None:
                        entry["subsidy_mu"] = str(item[mu_key])
                        has_explicit_mu = True
                        break
                township_specs.append(entry)
            if has_explicit_mu or quota_data.get("scope_id"):
                subsidy_spec = {
                    "scope_id": str(quota_data.get("scope_id") or "caonan_county_subsidy"),
                    "county_name": quota_data.get("county_name"),
                    "townships": township_specs,
                }
        return self.run_dispatch(
            payload=payload,
            township_demands=demands,
            total_slots_override=slots_override,
            total_subsidy_mu_override=subsidy_override,
            persist=persist,
            subsidy_quota_spec=subsidy_spec,
        )
