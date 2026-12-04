from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from farm_machinery_rerank import FarmMachineryDispatchPipeline, load_runtime_settings
from farm_machinery_rerank.server import create_http_server
from farm_machinery_rerank.subsidy_quota import (
    DECISION_APPROVED,
    DECISION_REJECTED,
    SOURCE_NEIGHBOR_BORROW,
    SOURCE_OWN_TOWNSHIP,
    STAGE_CANCELLED_RELEASED,
    STAGE_CANCELLED_RETAINED,
    STAGE_DISPATCHED,
    SubsidyCandidate,
    SubsidyPlannerConfig,
    SubsidyQuotaService,
    SubsidyQuotaSpec,
    plan_subsidy_allocation,
)
from farm_machinery_rerank.subsidy_quota.contracts import QuotaPoolState


def dt(text: str) -> datetime:
    return datetime.fromisoformat(text)


def make_candidate(
    order_id: str,
    township_id: str,
    area: str = "30.00",
    *,
    dispatch: str = "2026-06-05T07:00:00+08:00",
    window_start: str = "2026-06-05T07:30:00+08:00",
    window_end: str = "2026-06-05T10:00:00+08:00",
    transit_minutes: float = 20.0,
    work_hours: float = 2.1,
    rank_score: float = 0.5,
    batch_id: str = "BATCH-1",
    township_name: str | None = None,
) -> SubsidyCandidate:
    return SubsidyCandidate(
        order_id=order_id,
        batch_id=batch_id,
        township_id=township_id,
        township_name=township_name,
        area_mu=Decimal(area),
        machine_type="combine_harvester",
        decision_time=dt(dispatch),
        window_start=dt(window_start),
        window_end=dt(window_end),
        transit_minutes=transit_minutes,
        work_hours=work_hours,
        rank_score=rank_score,
        dispatch_position=1,
    )


def make_pool(tid: str, quota: str, occupied: str = "0.00", name: str | None = None, scope: str = "S") -> QuotaPoolState:
    return QuotaPoolState(
        scope_id=scope,
        township_id=tid,
        township_name=name or tid,
        quota_mu=Decimal(quota),
        occupied_mu=Decimal(occupied),
    )


TOWN_COORDS = {
    "dongguan": (34.8125, 115.6210),
    "liulin": (34.7640, 115.7025),
    "datun": (34.8890, 115.5430),
    "far_town": (36.2000, 117.2000),
}


class TestSubsidyPlannerAdjudication(unittest.TestCase):
    def test_feasibility_gate_marks_unreachable_order(self) -> None:
        feasible = make_candidate("O-OK", "dongguan", "30.00", work_hours=2.1, transit_minutes=20)
        infeasible = make_candidate(
            "O-LATE",
            "dongguan",
            "500.00",
            window_end="2026-06-05T09:00:00+08:00",
            work_hours=34.0,
            transit_minutes=70.0,
        )
        decisions, _, _, _ = plan_subsidy_allocation(
            [feasible, infeasible],
            {"dongguan": make_pool("dongguan", "1000.00")},
        )
        by_id = {d.order_id: d for d in decisions}
        self.assertTrue(by_id["O-OK"].feasibility.feasible)
        self.assertEqual(by_id["O-OK"].decision, DECISION_APPROVED)
        self.assertFalse(by_id["O-LATE"].feasibility.feasible)
        self.assertEqual(by_id["O-LATE"].decision, DECISION_REJECTED)
        self.assertEqual(by_id["O-LATE"].reject_reason_code, "HARVEST_WINDOW_UNREACHABLE")
        self.assertEqual(by_id["O-LATE"].approved_mu, Decimal("0.00"))
        self.assertEqual(by_id["O-LATE"].quota_sources, ())

    def test_own_township_quota_first_and_receipt_sources(self) -> None:
        cand = make_candidate("O1", "dongguan", "50.00")
        decisions, ranges, balances, _ = plan_subsidy_allocation(
            [cand], {"dongguan": make_pool("dongguan", "100.00", name="东关镇")}
        )
        decision = decisions[0]
        self.assertEqual(decision.decision, DECISION_APPROVED)
        self.assertEqual(decision.approved_mu, Decimal("50.00"))
        self.assertEqual(len(decision.quota_sources), 1)
        line = decision.quota_sources[0]
        self.assertEqual(line.source_type, SOURCE_OWN_TOWNSHIP)
        self.assertEqual(line.source_township_id, "dongguan")
        self.assertEqual(line.mu, Decimal("50.00"))
        self.assertEqual(ranges, ())
        self.assertEqual(balances[0].occupied_mu, Decimal("50.00"))
        self.assertEqual(balances[0].available_mu, Decimal("50.00"))

    def test_neighbor_borrow_scope_protects_lender_own_window_demand(self) -> None:
        """东关紧窗单缺 10 亩；柳林有 200 额度且自身有 40 亩同窗待派单，
        可借范围 = 200 - 40 = 160，本单实际借 10 亩。"""
        borrower = make_candidate(
            "O-A-URGENT",
            "dongguan",
            "30.00",
            window_end="2026-06-05T10:00:00+08:00",
            rank_score=0.9,
        )
        lender_own = make_candidate(
            "O-B-OWN",
            "liulin",
            "40.00",
            window_start="2026-06-05T08:00:00+08:00",
            window_end="2026-06-05T13:00:00+08:00",
            rank_score=0.4,
        )
        pools = {
            "dongguan": make_pool("dongguan", "20.00", name="东关镇"),
            "liulin": make_pool("liulin", "200.00", name="柳林乡"),
        }
        decisions, ranges, balances, meta = plan_subsidy_allocation(
            [borrower, lender_own], pools, township_coords=TOWN_COORDS
        )
        by_id = {d.order_id: d for d in decisions}
        a = by_id["O-A-URGENT"]
        self.assertEqual(a.decision, DECISION_APPROVED)
        self.assertEqual(a.approved_mu, Decimal("30.00"))
        source_map = {(s.source_type, s.source_township_id): s.mu for s in a.quota_sources}
        self.assertEqual(source_map[(SOURCE_OWN_TOWNSHIP, "dongguan")], Decimal("20.00"))
        self.assertEqual(source_map[(SOURCE_NEIGHBOR_BORROW, "liulin")], Decimal("10.00"))
        b = by_id["O-B-OWN"]
        self.assertEqual(b.decision, DECISION_APPROVED)
        self.assertEqual(b.quota_sources[0].source_township_id, "liulin")

        pair = next(r for r in ranges if r.borrower_township_id == "dongguan" and r.lender_township_id == "liulin")
        self.assertTrue(pair.borrow_allowed)
        self.assertAlmostEqual(pair.distance_km, 9.2, delta=1.0)
        self.assertEqual(pair.lender_own_feasible_demand_mu, Decimal("40.00"))
        self.assertEqual(pair.reserved_for_lender_mu, Decimal("40.00"))
        self.assertEqual(pair.lendable_mu, Decimal("160.00"))
        self.assertEqual(pair.adjudicated_borrow_mu, Decimal("10.00"))

        balance_map = {b.township_id: b for b in balances}
        self.assertEqual(balance_map["dongguan"].occupied_mu, Decimal("20.00"))
        self.assertEqual(balance_map["dongguan"].borrowed_in_mu, Decimal("10.00"))
        self.assertEqual(balance_map["liulin"].occupied_mu, Decimal("50.00"))
        self.assertEqual(balance_map["liulin"].borrowed_out_mu, Decimal("10.00"))
        self.assertTrue(meta is not None)

    def test_lender_without_surplus_cannot_lend_and_order_rejected_whole(self) -> None:
        borrower = make_candidate("O-A", "dongguan", "30.00")
        lender_own = make_candidate(
            "O-B", "liulin", "40.00",
            window_end="2026-06-05T13:00:00+08:00",
        )
        pools = {
            "dongguan": make_pool("dongguan", "20.00"),
            "liulin": make_pool("liulin", "40.00"),
        }
        decisions, ranges, balances, _ = plan_subsidy_allocation(
            [borrower, lender_own], pools, township_coords=TOWN_COORDS
        )
        by_id = {d.order_id: d for d in decisions}
        self.assertEqual(by_id["O-A"].decision, DECISION_REJECTED)
        self.assertEqual(by_id["O-A"].approved_mu, Decimal("0.00"))
        self.assertEqual(by_id["O-A"].quota_sources, ())
        # 整单驳回回滚本乡部分占用，dongguan 账面仍为 20 额度 0 占用
        dg = next(b for b in balances if b.township_id == "dongguan")
        self.assertEqual(dg.occupied_mu, Decimal("0.00"))
        self.assertEqual(dg.available_mu, Decimal("20.00"))
        # 柳林 40 额度全部服务本乡单
        ll = next(b for b in balances if b.township_id == "liulin")
        self.assertEqual(ll.occupied_mu, Decimal("40.00"))
        self.assertFalse(any(r.adjudicated_borrow_mu > 0 for r in ranges))

    def test_borrow_outside_distance_scope_is_not_allowed(self) -> None:
        borrower = make_candidate("O-A", "dongguan", "30.00")
        far_lender_own = make_candidate("O-F", "far_town", "10.00")
        pools = {
            "dongguan": make_pool("dongguan", "0.00"),
            "far_town": make_pool("far_town", "500.00"),
        }
        cfg = SubsidyPlannerConfig(borrow_max_distance_km=60.0)
        decisions, ranges, _, _ = plan_subsidy_allocation(
            [borrower, far_lender_own], pools, config=cfg, township_coords=TOWN_COORDS
        )
        a = next(d for d in decisions if d.order_id == "O-A")
        self.assertEqual(a.decision, DECISION_REJECTED)
        pair = next(r for r in ranges if r.lender_township_id == "far_town")
        self.assertFalse(pair.within_distance_scope)
        self.assertFalse(pair.borrow_allowed)
        self.assertIn("distance", pair.reason)

    def test_infeasible_order_neither_borrows_nor_reserves_lender_quota(self) -> None:
        late = make_candidate(
            "O-LATE", "dongguan", "300.00",
            window_end="2026-06-05T09:00:00+08:00", work_hours=30.0,
        )
        pools = {
            "dongguan": make_pool("dongguan", "0.00"),
            "liulin": make_pool("liulin", "200.00"),
        }
        decisions, ranges, balances, _ = plan_subsidy_allocation(
            [late], pools, township_coords=TOWN_COORDS
        )
        self.assertEqual(decisions[0].reject_reason_code, "HARVEST_WINDOW_UNREACHABLE")
        self.assertEqual(ranges, ())
        ll = next(b for b in balances if b.township_id == "liulin")
        self.assertEqual(ll.occupied_mu, Decimal("0.00"))

    def test_partial_grant_mode_fills_partial_when_insufficient(self) -> None:
        cand = make_candidate("O-P", "dongguan", "30.00")
        pools = {"dongguan": make_pool("dongguan", "20.00")}
        cfg = SubsidyPlannerConfig(allow_partial_grant=True)
        decisions, _, balances, _ = plan_subsidy_allocation([cand], pools, config=cfg)
        self.assertEqual(decisions[0].decision, "PARTIAL")
        self.assertEqual(decisions[0].approved_mu, Decimal("20.00"))
        self.assertEqual(balances[0].occupied_mu, Decimal("20.00"))

    def test_quota_constrained_rerank_prefers_tight_deadline(self) -> None:
        """额度只够一单：窗口更紧（余量更小）的急单必须排在前面并拿到额度。"""
        urgent = make_candidate(
            "O-URGENT", "dongguan", "40.00",
            window_start="2026-06-05T07:00:00+08:00",
            window_end="2026-06-05T09:30:00+08:00",
            transit_minutes=15.0, work_hours=2.0, rank_score=0.2,
        )
        relaxed = make_candidate(
            "O-RELAX", "dongguan", "40.00",
            window_start="2026-06-05T08:00:00+08:00",
            window_end="2026-06-05T18:00:00+08:00",
            transit_minutes=15.0, work_hours=2.0, rank_score=0.99,
        )
        pools = {"dongguan": make_pool("dongguan", "40.00")}
        decisions, _, _, _ = plan_subsidy_allocation([relaxed, urgent], pools)
        ordered = sorted(decisions, key=lambda d: d.rerank_position)
        self.assertEqual([d.order_id for d in ordered], ["O-URGENT", "O-RELAX"])
        approved = [d for d in decisions if d.decision == DECISION_APPROVED]
        self.assertEqual([d.order_id for d in approved], ["O-URGENT"])
        self.assertEqual(approved[0].approved_mu, Decimal("40.00"))


class TestSubsidyQuotaLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db_path = self.tmp / "subsidy_ledger.sqlite3"
        self.service = SubsidyQuotaService(self.db_path)
        self.spec = SubsidyQuotaSpec(
            scope_id="S1",
            township_quota_mu={"dongguan": Decimal("100.00"), "liulin": Decimal("200.00")},
            township_names={"dongguan": "东关镇", "liulin": "柳林乡"},
            township_coords=TOWN_COORDS,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _candidates(self, batch: str = "B1") -> list[SubsidyCandidate]:
        return [make_candidate("O1", "dongguan", "40.00", batch_id=batch)]

    def test_same_batch_retry_is_idempotent_and_does_not_double_occupy(self) -> None:
        first = self.service.allocate_batch("B1", self._candidates("B1"), self.spec)
        self.assertFalse(first.idempotent_replay)
        self.assertEqual(first.total_approved_mu, Decimal("40.00"))

        second = self.service.allocate_batch("B1", self._candidates("B1"), self.spec)
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(second.approved_order_ids, ("O1",))
        self.assertEqual(second.total_approved_mu, Decimal("40.00"))

        snapshot = self.service.get_snapshot("S1")
        self.assertEqual(snapshot.total_occupied_mu, Decimal("40.00"))
        self.assertEqual(snapshot.total_available_mu, Decimal("260.00"))

        import sqlite3

        conn = sqlite3.connect(str(self.db_path))
        try:
            batch_rows = conn.execute("SELECT COUNT(*) FROM subsidy_batch_allocations").fetchone()[0]
            grant_rows = conn.execute("SELECT COUNT(*) FROM subsidy_order_grants").fetchone()[0]
            source_rows = conn.execute("SELECT COUNT(*) FROM subsidy_grant_sources").fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(batch_rows, 1)
        self.assertEqual(grant_rows, 1)
        self.assertEqual(source_rows, 1)

        fetched = self.service.get_batch_allocation("B1")
        self.assertIsNotNone(fetched)
        self.assertEqual(fetched.batch_id, "B1")

    def test_concurrent_batches_contending_one_quota_never_overcommit(self) -> None:
        quota_spec = SubsidyQuotaSpec(
            scope_id="CONTEND",
            township_quota_mu={"dongguan": Decimal("100.00")},
            township_names={"dongguan": "东关镇"},
            township_coords=TOWN_COORDS,
        )
        barrier = threading.Barrier(8)

        def run_one(index: int) -> object:
            batch_id = f"CB-{index:02d}"
            candidates = [
                make_candidate(
                    f"O-{index}", "dongguan", "30.00",
                    batch_id=batch_id,
                    window_end="2026-06-05T20:00:00+08:00",
                    work_hours=2.2,
                )
            ]
            barrier.wait()
            return self.service.allocate_batch(batch_id, candidates, quota_spec)

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(run_one, range(8)))

        snapshot = self.service.get_snapshot("CONTEND")
        self.assertLessEqual(snapshot.total_occupied_mu, Decimal("100.00"))
        approved_sum = sum((r.total_approved_mu for r in results), Decimal("0.00"))
        self.assertEqual(approved_sum, snapshot.total_occupied_mu)
        self.assertGreater(snapshot.total_occupied_mu, Decimal("0.00"))
        # 100 / 30 整单语义下最多 3 单获批（90 亩），第 4 单整单驳回回滚
        self.assertEqual(snapshot.total_occupied_mu, Decimal("90.00"))
        approved_batches = [r for r in results if r.status_code == "SUBSIDY_ALL_APPROVED"]
        self.assertEqual(len(approved_batches), 3)

    def test_concurrent_partial_mode_fills_quota_exactly_once(self) -> None:
        partial_service = SubsidyQuotaService(
            self.db_path,
            planner_config=SubsidyPlannerConfig(allow_partial_grant=True),
        )
        quota_spec = SubsidyQuotaSpec(
            scope_id="PARTIAL",
            township_quota_mu={"dongguan": Decimal("150.00")},
            township_names={"dongguan": "东关镇"},
        )
        barrier = threading.Barrier(4)

        def run_one(index: int) -> object:
            batch_id = f"CP-{index}"
            candidates = [
                make_candidate(
                    f"OP-{index}", "dongguan", "60.00", batch_id=batch_id,
                    window_end="2026-06-05T20:00:00+08:00", work_hours=4.5,
                )
            ]
            barrier.wait()
            return partial_service.allocate_batch(batch_id, candidates, quota_spec)

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(run_one, range(4)))
        snapshot = partial_service.get_snapshot("PARTIAL")
        self.assertEqual(snapshot.total_occupied_mu, Decimal("150.00"))
        self.assertLessEqual(snapshot.total_occupied_mu, snapshot.total_quota_mu)
        self.assertEqual(sum((r.total_approved_mu for r in results), Decimal("0.00")), Decimal("150.00"))

    def test_cancel_before_departure_releases_quota(self) -> None:
        self.service.allocate_batch("B1", self._candidates("B1"), self.spec)
        receipt = self.service.cancel_order("O1")
        self.assertEqual(receipt.quota_action, "QUOTA_RELEASED_BEFORE_DEPARTURE")
        self.assertEqual(receipt.released_mu, Decimal("40.00"))
        self.assertEqual(receipt.retained_mu, Decimal("0.00"))
        self.assertEqual(receipt.lifecycle_stage, STAGE_CANCELLED_RELEASED)
        self.assertEqual(self.service.get_snapshot("S1").townships[0].occupied_mu, Decimal("0.00"))

        again = self.service.cancel_order("O1")
        self.assertEqual(again.quota_action, "QUOTA_ALREADY_RELEASED")
        self.assertEqual(again.released_mu, Decimal("0.00"))

    def test_late_cancel_after_departure_retains_original_quota(self) -> None:
        self.service.allocate_batch("B2", [make_candidate("O2", "liulin", "35.00", batch_id="B2")], self.spec)
        departure = self.service.mark_order_departed("O2")
        self.assertEqual(departure.lifecycle_stage, STAGE_DISPATCHED)
        self.assertEqual(departure.quota_locked_mu, Decimal("35.00"))

        receipt = self.service.cancel_order("O2", record_id="CAN-LATE-1", reason="晚到撤单")
        self.assertEqual(receipt.quota_action, "QUOTA_RETAINED_AFTER_DEPARTURE")
        self.assertTrue(receipt.was_dispatched)
        self.assertEqual(receipt.retained_mu, Decimal("35.00"))
        self.assertEqual(receipt.released_mu, Decimal("0.00"))
        self.assertEqual(receipt.lifecycle_stage, STAGE_CANCELLED_RETAINED)
        liulin = next(t for t in self.service.get_snapshot("S1").townships if t.township_id == "liulin")
        self.assertEqual(liulin.occupied_mu, Decimal("35.00"))

        records = self.service.list_cancellation_records("O2")
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["quota_action"], "QUOTA_RETAINED_AFTER_DEPARTURE")

    def test_cancel_with_explicit_dispatched_flag_retains_without_departure_call(self) -> None:
        self.service.allocate_batch("B3", [make_candidate("O3", "dongguan", "12.00", batch_id="B3")], self.spec)
        receipt = self.service.cancel_order("O3", dispatched=True, record_id="CAN-EXPLICIT")
        self.assertEqual(receipt.quota_action, "QUOTA_RETAINED_AFTER_DEPARTURE")
        dg = next(t for t in self.service.get_snapshot("S1").townships if t.township_id == "dongguan")
        self.assertEqual(dg.occupied_mu, Decimal("12.00"))

    def test_ledger_state_survives_service_restart(self) -> None:
        self.service.allocate_batch("B1", self._candidates("B1"), self.spec)
        restarted = SubsidyQuotaService(self.db_path)
        snapshot = restarted.get_snapshot("S1")
        self.assertEqual(snapshot.total_occupied_mu, Decimal("40.00"))
        receipt = restarted.get_batch_allocation("B1")
        self.assertIsNotNone(receipt)
        self.assertEqual(receipt.decisions[0].order_id, "O1")


class TestSubsidyPipelineAndHttp(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.project_root = Path(__file__).resolve().parents[1]
        settings = load_runtime_settings(
            policy_path=self.project_root / "configs" / "dispatch_policy.json",
            catalog_path=self.project_root / "configs" / "machinery_catalog.json",
            db_path=self.tmp_path / "pipeline.sqlite3",
            history_csv_path=self.project_root / "sample_data" / "machinery_crews_history.csv",
            export_dir=self.tmp_path / "exports",
        )
        self.pipeline = FarmMachineryDispatchPipeline(settings=settings)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _order(self, oid: str, tid: str, lat: float, lon: float, area: str, we: str, **overrides: object) -> dict:
        base = {
            "order_id": oid,
            "crew_id": f"CREW-{oid}",
            "crew_name": f"测试队-{oid}",
            "machine_type": "combine_harvester",
            "township_id": tid,
            "origin_lat": lat + 0.004,
            "origin_lon": lon + 0.005,
            "target_lat": lat,
            "target_lon": lon,
            "cross_county": False,
            "area_mu": area,
            "yield_kg_per_mu": "560.00",
            "unit_fee_cny": "68.50",
            "window_start": "2026-06-05T07:00:00+08:00",
            "window_end": we,
            "rain_probability": 0.15,
            "prior_cancel_rate": 0.05,
            "planned_daily_hours": 12.0,
            "crew_rating": 4.8,
            "exposure_rank": 3,
            "historical_relevance": 1,
        }
        base.update(overrides)
        return base

    def _borrow_payload(self, batch_id: str = "PIPE-BORROW-1") -> dict:
        return {
            "batch_id": batch_id,
            "dispatch_time": "2026-06-05T07:00:00+08:00",
            "subsidy_quota": {
                "scope_id": "pipe-borrow-scope",
                "townships": [
                    {"township_id": "dongguan", "township_name": "东关镇", "subsidy_mu": "20.00"},
                    {"township_id": "liulin", "township_name": "柳林乡", "subsidy_mu": "200.00"},
                    {"township_id": "datun", "township_name": "大屯镇", "subsidy_mu": "100.00"},
                    {"township_id": "wali", "township_name": "洼里乡", "subsidy_mu": "0.00"},
                ],
            },
            "candidates": [
                self._order("PIPE-A", "dongguan", 34.8125, 115.6210, "30.00", "2026-06-05T10:00:00+08:00"),
                self._order("PIPE-B", "liulin", 34.7640, 115.7025, "40.00", "2026-06-05T13:00:00+08:00"),
            ],
        }

    def test_rank_receipt_shows_approvals_and_quota_sources_and_persists_snapshot(self) -> None:
        result = self.pipeline.run_dispatch(self._borrow_payload())
        self.assertEqual(result["status_code"], "OK")
        sa = result["subsidy_allocation"]
        self.assertTrue(sa["conservation_verified"])
        by_id = {d["order_id"]: d for d in sa["decisions"]}
        self.assertEqual(by_id["PIPE-A"]["decision"], DECISION_APPROVED)
        source_pairs = {(s["source_type"], s["source_township_id"]): s["mu"] for s in by_id["PIPE-A"]["quota_sources"]}
        self.assertEqual(source_pairs[("own_township", "dongguan")], "20.00")
        self.assertEqual(source_pairs[("neighbor_borrow", "liulin")], "10.00")
        self.assertIn("PIPE-A", sa["approved_order_ids"])
        self.assertTrue(any(r["lender_township_id"] == "liulin" and r["granted_borrow_mu"] == "10.00" for r in sa["borrow_ranges"]))

        run_id = int(result["ledger_entry"]["run_id"])
        snapshot = self.pipeline.ledger.get_run_snapshot(run_id)
        self.assertIn("subsidy_allocation", snapshot)
        self.assertEqual(snapshot["subsidy_allocation"]["batch_id"], "PIPE-BORROW-1")

        scope = self.pipeline.subsidy_quota_snapshot("pipe-borrow-scope")
        self.assertEqual(scope["total_occupied_mu"], "70.00")

    def test_http_rank_retry_idempotent_and_cancel_lifecycle(self) -> None:
        server = create_http_server(host="127.0.0.1", port=0, pipeline=self.pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            def request(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
                url = f"http://127.0.0.1:{port}{path}"
                raw = json.dumps(body).encode("utf-8") if body is not None else None
                headers = {"Content-Type": "application/json"} if raw is not None else {}
                req = urllib.request.Request(url, data=raw, headers=headers, method=method)
                try:
                    with urllib.request.urlopen(req, timeout=10.0) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))
                except urllib.error.HTTPError as err:
                    return err.code, json.loads(err.read().decode("utf-8"))

            payload = self._borrow_payload("HTTP-IDEMPOTENT-1")
            status1, resp1 = request("POST", "/api/v1/dispatch/rank", payload)
            self.assertEqual(status1, 200)
            self.assertFalse(resp1["subsidy_allocation"]["idempotent_replay"])
            occupied_after_first = self.pipeline.subsidy_quota_snapshot("pipe-borrow-scope")["total_occupied_mu"]

            status2, resp2 = request("POST", "/api/v1/dispatch/rank", payload)
            self.assertEqual(status2, 200)
            self.assertTrue(resp2["subsidy_allocation"]["idempotent_replay"])
            self.assertEqual(
                self.pipeline.subsidy_quota_snapshot("pipe-borrow-scope")["total_occupied_mu"],
                occupied_after_first,
            )

            status_get, alloc = request("GET", "/api/v1/subsidy/allocation?batch_id=HTTP-IDEMPOTENT-1")
            self.assertEqual(status_get, 200)
            self.assertEqual(alloc["batch_id"], "HTTP-IDEMPOTENT-1")

            # PIPE-A 已含 10 亩柳林借调；出车后晚到撤单必须保留全部 30 亩
            st_dep, dep = request("POST", "/api/v1/dispatch/depart", {"order_id": "PIPE-A"})
            self.assertEqual(st_dep, 200, dep)
            self.assertEqual(dep["lifecycle_stage"], STAGE_DISPATCHED)
            st_cancel, cancel = request(
                "POST",
                "/api/v1/dispatch/cancel",
                {"order_id": "PIPE-A", "record_id": "HTTP-CANCEL-LATE", "reason": "晚到撤单"},
            )
            self.assertEqual(st_cancel, 200, cancel)
            self.assertEqual(cancel["quota_action"], "QUOTA_RETAINED_AFTER_DEPARTURE")
            self.assertEqual(cancel["retained_mu"], "30.00")
            scope_after = self.pipeline.subsidy_quota_snapshot("pipe-borrow-scope")
            # 20 东关本乡 + 40 柳林 PIPE-B + 10 柳林借调（PIPE-A 撤单保留）= 70
            self.assertEqual(scope_after["total_occupied_mu"], "70.00")

            st_list, records = request("GET", "/api/v1/subsidy/cancellations?order_id=PIPE-A")
            self.assertEqual(st_list, 200)
            self.assertEqual(records["count"], 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3.0)

    def test_http_concurrent_batches_contend_quota_without_overcommit(self) -> None:
        server = create_http_server(host="127.0.0.1", port=0, pipeline=self.pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        barrier = threading.Barrier(6)
        try:
            def post_batch(index: int) -> int:
                payload = {
                    "batch_id": f"HTTP-CONTEND-{index:02d}",
                    "dispatch_time": "2026-06-05T07:00:00+08:00",
                    "subsidy_quota": {
                        "scope_id": "http-contend-scope",
                        "townships": [
                            {"township_id": "dongguan", "township_name": "东关镇", "subsidy_mu": "100.00"},
                            {"township_id": "liulin", "township_name": "柳林乡", "subsidy_mu": "0.00"},
                            {"township_id": "datun", "township_name": "大屯镇", "subsidy_mu": "0.00"},
                            {"township_id": "wali", "township_name": "洼里乡", "subsidy_mu": "0.00"},
                        ],
                    },
                    "candidates": [
                        self._order(
                            f"CONTEND-{index}", "dongguan", 34.8125, 115.6210, "30.00",
                            "2026-06-05T20:00:00+08:00",
                        )
                    ],
                }
                barrier.wait()
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/dispatch/rank",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=15.0) as resp:
                        json.loads(resp.read().decode("utf-8"))
                        return resp.status
                except urllib.error.HTTPError as err:
                    return err.code

            with ThreadPoolExecutor(max_workers=6) as pool:
                statuses = list(pool.map(post_batch, range(6)))
            self.assertTrue(all(code == 200 for code in statuses))

            snapshot = self.pipeline.subsidy_quota_snapshot("http-contend-scope")
            self.assertLessEqual(Decimal(snapshot["total_occupied_mu"]), Decimal("100.00"))
            self.assertEqual(snapshot["total_occupied_mu"], "90.00")

            quota_resp = urllib.request.urlopen(
                f"http://127.0.0.1:{port}/api/v1/subsidy/quota?scope_id=http-contend-scope",
                timeout=5.0,
            )
            quota_body = json.loads(quota_resp.read().decode("utf-8"))
            self.assertTrue(quota_body["occupied_within_quota"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3.0)

    def test_http_quota_upsert_endpoint(self) -> None:
        server = create_http_server(host="127.0.0.1", port=0, pipeline=self.pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            body = json.dumps(
                {
                    "scope_id": "upsert-scope",
                    "townships": [{"township_id": "dongguan", "subsidy_mu": "55.50"}],
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/subsidy/quota",
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(payload["total_quota_mu"], "55.50")
            self.assertEqual(payload["townships"][0]["township_id"], "dongguan")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3.0)


if __name__ == "__main__":
    unittest.main()
