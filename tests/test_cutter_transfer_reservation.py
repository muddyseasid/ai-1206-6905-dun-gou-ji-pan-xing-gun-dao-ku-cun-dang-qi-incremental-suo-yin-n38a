from __future__ import annotations

import io
import json
import sqlite3
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from tbm_cutter_index.cli import main as cli_main
from tbm_cutter_index.coordinator import CutterIndexCoordinator
from tbm_cutter_index.cutter_transfer_reservation.contracts import (
    REASON_NEXT_BEST,
    REASON_SOLE_SOURCE_PROTECTED,
    STRATEGY_FIFO,
    STRATEGY_URGENCY_FIRST,
    OrderCandidate,
    OrderCandidatePlan,
    OrderPayloadConflictError,
    TransferOrder,
    TransferOrderValidationError,
)
from tbm_cutter_index.cutter_transfer_reservation.service import (
    CutterTransferReservationService,
    arbitrate_and_allocate,
)
from tbm_cutter_index.http_service import create_app
from tbm_cutter_index.wal_db import WalEpochStore

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "sample_data"
POLICY_PATH = PROJECT_ROOT / "configs" / "tbm_index_policy.json"


def make_order(
    order_id: str = "WO-1",
    slot: tuple[int, int] = (1000, 2000),
    qty: int = 1,
    pickup: int = 900,
    priority: int = 0,
    cutter_type: str = "face_single",
) -> TransferOrder:
    return TransferOrder(
        order_id=order_id,
        cutter_type=cutter_type,
        slot_start=slot[0],
        slot_end=slot[1],
        required_qty=qty,
        latest_pickup_at=pickup,
        target_ucs_mpa=200.0,
        target_quartz_pct=0.45,
        target_cai=4.0,
        target_track_radius_mm=1800.0,
        target_blade_width_mm=22.0,
        priority=priority,
    )


def make_candidate(
    cutter_id: str,
    score: float = 0.9,
    decision: str = "ACCEPT_FIT",
    reason: str = "CALIBRATED_OPTIMAL",
) -> OrderCandidate:
    return OrderCandidate(
        cutter_id=cutter_id,
        fusion_score=score,
        rrf_score=score * 0.5,
        life_decision=decision,
        life_reason_code=reason,
        confidence=0.5,
        cutter_type="face_single",
    )


def make_plan(order: TransferOrder, candidates: list[OrderCandidate]) -> OrderCandidatePlan:
    return OrderCandidatePlan(order=order, candidates=tuple(candidates))


class TestTransferOrderContract(unittest.TestCase):
    def test_canonical_fields_and_digest_stability(self) -> None:
        raw = {
            "order_id": "WO-001",
            "shift_code": "EARLY_SHIFT",
            "cutter_type": "face_single",
            "slot_start": 100,
            "slot_end": 200,
            "required_qty": 2,
            "latest_pickup_at": 90,
            "target_ucs_mpa": 200.0,
            "target_quartz_pct": 0.4,
            "target_cai": 3.5,
            "target_track_radius_mm": 1800.0,
            "target_blade_width_mm": 22.0,
        }
        order = TransferOrder.from_dict(raw)
        self.assertEqual(order.order_id, "WO-001")
        self.assertEqual(order.required_qty, 2)
        self.assertEqual(order.payload_digest, TransferOrder.from_dict(dict(raw)).payload_digest)
        changed = dict(raw, slot_end=201)
        self.assertNotEqual(order.payload_digest, TransferOrder.from_dict(changed).payload_digest)

    def test_tolerant_aliases_and_chinese_type(self) -> None:
        order = TransferOrder.from_dict(
            {
                "work_order_id": "WO-ALIAS",
                "shift": "早班",
                "type": "正面单刃滚刀",
                "use_start": "100",
                "use_end": "200",
                "qty": "3",
                "latest_pickup_time": 90,
                "ucs_mpa": 200,
                "quartz_pct": 0.4,
                "cai_abrasivity": 3.5,
                "track_radius_mm": 1800,
                "blade_width_mm": 22,
            }
        )
        self.assertEqual(order.order_id, "WO-ALIAS")
        self.assertEqual(order.cutter_type, "face_single")
        self.assertEqual(order.slot_start, 100)
        self.assertEqual(order.required_qty, 3)
        self.assertEqual(order.shift_code, "早班")

    def test_validation_failures(self) -> None:
        base = {
            "order_id": "WO-BAD",
            "cutter_type": "face_single",
            "slot_start": 100,
            "slot_end": 200,
            "required_qty": 1,
            "latest_pickup_at": 90,
            "target_ucs_mpa": 200.0,
            "target_quartz_pct": 0.4,
            "target_cai": 3.5,
            "target_track_radius_mm": 1800.0,
            "target_blade_width_mm": 22.0,
        }
        with self.assertRaises(TransferOrderValidationError):
            TransferOrder.from_dict({**base, "order_id": "   "})
        with self.assertRaises(TransferOrderValidationError):
            TransferOrder.from_dict({**base, "slot_end": 100})
        with self.assertRaises(TransferOrderValidationError):
            TransferOrder.from_dict({**base, "required_qty": 0})
        with self.assertRaises(TransferOrderValidationError):
            TransferOrder.from_dict({**base, "target_quartz_pct": 1.5})
        with self.assertRaises(TransferOrderValidationError):
            TransferOrder.from_dict({**base, "cutter_type": "laser_cutter"})
        with self.assertRaises(TransferOrderValidationError):
            TransferOrder.from_dict({**base, "target_ucs_mpa": "not-a-number"})


class TestArbitrationPolicy(unittest.TestCase):
    def test_scarcity_policy_protects_sole_source_over_urgent_early_shift(self) -> None:
        # The flagship dilemma: early shift is near its pickup deadline and
        # ranks X as its best fit; the other shift has X as its ONLY feasible
        # cutter and overlapping slots. Default policy must protect the
        # irreplaceable demand.
        early = make_order("WO-EARLY", slot=(1000, 2000), qty=1, pickup=600)
        sole = make_order("WO-SOLE", slot=(1500, 2500), qty=1, pickup=2000)
        plans = [
            make_plan(early, [make_candidate("X", 0.95), make_candidate("Y", 0.80), make_candidate("Z", 0.70)]),
            make_plan(sole, [make_candidate("X", 0.99)]),
        ]
        assignments, contests, _ = arbitrate_and_allocate(plans, [], as_of=500, strategy="SCARCITY_URGENCY")

        self.assertEqual([a.cutter_id for a in assignments["WO-SOLE"]], ["X"])
        self.assertEqual(assignments["WO-SOLE"][0].arbitration_reason, REASON_SOLE_SOURCE_PROTECTED)
        # Early shift falls back to its next-best graded cutter.
        self.assertEqual([a.cutter_id for a in assignments["WO-EARLY"]], ["Y"])
        self.assertEqual(assignments["WO-EARLY"][0].arbitration_reason, REASON_NEXT_BEST)
        self.assertEqual(len(contests), 1)
        contest = contests[0]
        self.assertEqual(contest["cutter_id"], "X")
        self.assertEqual(contest["claimant_order_id"], "WO-EARLY")
        self.assertEqual(contest["holder_order_id"], "WO-SOLE")
        self.assertEqual(contest["holder_source"], "BATCH_ALLOCATION")

    def test_urgency_first_strategy_gives_contested_cutter_to_early_shift(self) -> None:
        early = make_order("WO-EARLY", slot=(1000, 2000), qty=1, pickup=600)
        sole = make_order("WO-SOLE", slot=(1500, 2500), qty=1, pickup=2000)
        plans = [
            make_plan(early, [make_candidate("X", 0.95), make_candidate("Y", 0.80)]),
            make_plan(sole, [make_candidate("X", 0.99)]),
        ]
        assignments, contests, _ = arbitrate_and_allocate(plans, [], as_of=500, strategy=STRATEGY_URGENCY_FIRST)
        self.assertEqual([a.cutter_id for a in assignments["WO-EARLY"]], ["X"])
        self.assertEqual(assignments["WO-EARLY"][0].arbitration_reason, "TOP_FIT_AVAILABLE")
        self.assertEqual(assignments["WO-SOLE"], [])
        self.assertEqual(contests[0]["claimant_order_id"], "WO-SOLE")
        self.assertEqual(contests[0]["holder_order_id"], "WO-EARLY")

    def test_fifo_strategy_follows_submission_order(self) -> None:
        first = make_order("WO-FIRST", slot=(1000, 2000), qty=1, pickup=5000)
        second = make_order("WO-SECOND", slot=(1500, 2500), qty=1, pickup=100)
        plans = [make_plan(first, [make_candidate("X")]), make_plan(second, [make_candidate("X")])]
        assignments, _, _ = arbitrate_and_allocate(plans, [], as_of=0, strategy=STRATEGY_FIFO)
        self.assertEqual([a.cutter_id for a in assignments["WO-FIRST"]], ["X"])
        self.assertEqual(assignments["WO-SECOND"], [])

    def test_half_open_boundary_touch_is_not_a_conflict(self) -> None:
        morning = make_order("WO-AM", slot=(1000, 2000), qty=1, pickup=1900)
        evening = make_order("WO-PM", slot=(2000, 3000), qty=1, pickup=2900)
        plans = [make_plan(morning, [make_candidate("X")]), make_plan(evening, [make_candidate("X")])]
        assignments, contests, _ = arbitrate_and_allocate(plans, [], as_of=500, strategy="SCARCITY_URGENCY")
        self.assertEqual([a.cutter_id for a in assignments["WO-AM"]], ["X"])
        self.assertEqual([a.cutter_id for a in assignments["WO-PM"]], ["X"])
        self.assertEqual(contests, [])

    def test_same_cutter_can_serve_disjoint_slots_and_qty_picks_top_n(self) -> None:
        order = make_order("WO-QTY", slot=(1000, 2000), qty=3, pickup=900)
        plan = make_plan(
            order,
            [make_candidate("X", 0.99), make_candidate("Y", 0.90), make_candidate("Z", 0.80), make_candidate("W", 0.10)],
        )
        assignments, _, _ = arbitrate_and_allocate([plan], [], as_of=500, strategy="SCARCITY_URGENCY")
        got = assignments["WO-QTY"]
        self.assertEqual([a.cutter_id for a in got], ["X", "Y", "Z"])
        self.assertEqual([a.rank for a in got], [1, 2, 3])

    def test_blocked_life_decisions_are_never_eligible(self) -> None:
        order = make_order("WO-LIFE", qty=1)
        plan = make_plan(
            order,
            [
                make_candidate("X", 0.99, decision="REJECT_OOD", reason="OOD_STRATA_OR_GEOMETRY"),
                make_candidate("Y", 0.98, decision="HOLD_FOR_INSPECTION", reason="RISK_CLASS_INCOMPATIBLE"),
                make_candidate("Z", 0.50),
            ],
        )
        self.assertEqual({c.cutter_id for c in plan.eligible_candidates()}, {"Z"})
        self.assertEqual({c.cutter_id for c in plan.blocked_candidates()}, {"X", "Y"})
        assignments, _, _ = arbitrate_and_allocate([plan], [], as_of=500, strategy="SCARCITY_URGENCY")
        self.assertEqual([a.cutter_id for a in assignments["WO-LIFE"]], ["Z"])
        self.assertEqual(assignments["WO-LIFE"][0].life_decision, "ACCEPT_FIT")

    def test_existing_committed_reservation_blocks_overlap(self) -> None:
        order = make_order("WO-NEW", slot=(1500, 2500), qty=1, pickup=2400)
        plan = make_plan(order, [make_candidate("X", 0.9)])
        existing = [
            {
                "reservation_id": "RES-OLD-X",
                "order_id": "WO-OLD",
                "cutter_id": "X",
                "slot_start": 1500,
                "slot_end": 2500,
                "status": "RESERVED",
            }
        ]
        assignments, contests, _ = arbitrate_and_allocate(
            [plan], existing, as_of=500, strategy="SCARCITY_URGENCY"
        )
        self.assertEqual(assignments["WO-NEW"], [])
        self.assertEqual(len(contests), 1)
        self.assertEqual(contests[0]["holder_order_id"], "WO-OLD")
        self.assertEqual(contests[0]["holder_source"], "EXISTING_RESERVATION")


class TestReservationPersistenceAndConcurrency(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.tmpdir = Path(self._tmp.name)
        self.store = WalEpochStore(self.tmpdir / "reservations.sqlite3")
        self.service = CutterTransferReservationService(
            self.store, policy={"reservation": {"arbitration_strategy": "SCARCITY_URGENCY"}}
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_batch_persists_and_retry_replays_identical_cutters(self) -> None:
        early = make_order("WO-A", slot=(1000, 2000), qty=1, pickup=900)
        sole = make_order("WO-B", slot=(1500, 2500), qty=1, pickup=2400)
        plans = [
            make_plan(early, [make_candidate("X", 0.95), make_candidate("Y", 0.80)]),
            make_plan(sole, [make_candidate("X", 0.99)]),
        ]
        first = self.service.reserve_batch(plans, batch_id="BATCH-1", as_of=500)
        first_map = {r.order_id: r.reserved_cutter_ids for r in first.results}
        self.assertEqual(first_map, {"WO-A": ["Y"], "WO-B": ["X"]})
        self.assertEqual(self.store.count_active_reservations(), 2)

        # Retry with a new batch id but identical order payloads: the already
        # pre-occupied cutters must be returned unchanged.
        second = self.service.reserve_batch(plans, batch_id="BATCH-2", as_of=500)
        second_map = {r.order_id: r.reserved_cutter_ids for r in second.results}
        self.assertEqual(second_map, first_map)
        self.assertEqual(second.replayed_order_count, 2)
        self.assertTrue(all(r.replayed and r.idempotency == "IDEMPOTENT_REPLAY" for r in second.results))
        self.assertEqual(self.store.count_active_reservations(), 2)
        self.assertEqual(
            [r["cutter_id"] for r in self.store.list_reservations_for_order("WO-A")], ["Y"]
        )

    def test_retry_with_changed_payload_is_conflict_and_rolled_back(self) -> None:
        order = make_order("WO-A", slot=(1000, 2000), qty=1, pickup=900)
        plan = make_plan(order, [make_candidate("X")])
        self.service.reserve_batch([plan], batch_id="BATCH-1", as_of=500)

        changed = make_order("WO-A", slot=(1000, 2100), qty=1, pickup=900)
        with self.assertRaises(OrderPayloadConflictError):
            self.service.reserve_batch([make_plan(changed, [make_candidate("X")])], batch_id="BATCH-2", as_of=500)
        self.assertEqual(self.store.count_active_reservations(), 1)
        stored = self.store.get_transfer_order("WO-A")
        self.assertEqual(stored["slot_end"], 2000)

    def test_database_trigger_blocks_overlapping_reservation(self) -> None:
        def insert(conn: sqlite3.Connection, rid: str, cutter: str, start: int, end: int) -> None:
            conn.execute(
                """
                INSERT INTO cutter_reservations (
                    reservation_id, order_id, cutter_id, batch_id, slot_start, slot_end,
                    latest_pickup_at, life_decision, fusion_score, allocation_rank, status,
                    arbitration_reason, created_at, updated_at
                ) VALUES (?, 'WO-T', ?, 'B', ?, ?, 900, 'ACCEPT_FIT', 1.0, 1, 'RESERVED', '', 't', 't')
                """,
                (rid, cutter, start, end),
            )

        with self.store.begin_immediate() as conn:
            conn.execute(
                """
                INSERT INTO transfer_orders (
                    order_id, batch_id, shift_code, cutter_type, payload_digest, payload_json,
                    required_qty, slot_start, slot_end, latest_pickup_at, priority, created_at, first_seen_at
                ) VALUES ('WO-T', 'B', '', 'face_single', 'd', '{}', 1, 1000, 3000, 900, 0, 't', 't')
                """
            )
            insert(conn, "R1", "CUT-X", 1000, 2000)

        with self.assertRaises(sqlite3.IntegrityError):
            with self.store.begin_immediate() as conn:
                insert(conn, "R2", "CUT-X", 1500, 2500)

        # Half-open boundary touch is legal.
        with self.store.begin_immediate() as conn:
            insert(conn, "R3", "CUT-X", 2000, 3000)
        rows = self.store.list_active_cutter_reservations()
        self.assertEqual(sorted(r["reservation_id"] for r in rows if r["cutter_id"] == "CUT-X"), ["R1", "R3"])

    def test_concurrent_distinct_batches_single_owner_per_overlapping_cutter(self) -> None:
        thread_count = 12
        barrier = threading.Barrier(thread_count)
        outcomes: list[tuple[int, list[str]]] = []
        errors: list[BaseException] = []

        def worker(index: int) -> None:
            try:
                barrier.wait(timeout=10)
                order = make_order(f"WO-CONC-{index:02d}", slot=(1000, 2000), qty=1, pickup=1900)
                plan = make_plan(order, [make_candidate("CUT-X", 0.9)])
                result = self.service.reserve_batch([plan], batch_id=f"CB-{index}", as_of=500)
                outcomes.append((index, result.results[0].reserved_cutter_ids))
            except BaseException as exc:  # noqa: BLE001 - collect for assertion
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(errors, [])
        owners = [index for index, ids in outcomes if ids == ["CUT-X"]]
        self.assertEqual(len(owners), 1, f"Expected exactly one owner, outcomes={outcomes}")
        x_rows = [r for r in self.store.list_active_cutter_reservations() if r["cutter_id"] == "CUT-X"]
        self.assertEqual(len(x_rows), 1)
        self.assertEqual(x_rows[0]["order_id"], f"WO-CONC-{owners[0]:02d}")

    def test_concurrent_retry_of_same_order_never_changes_cutter(self) -> None:
        thread_count = 8
        barrier = threading.Barrier(thread_count)
        order = make_order("WO-SAME", slot=(1000, 2000), qty=1, pickup=1900)
        plan = make_plan(order, [make_candidate("CUT-Y", 0.9), make_candidate("CUT-Z", 0.8)])
        outcomes: list[list[str]] = []
        errors: list[BaseException] = []

        def worker() -> None:
            try:
                barrier.wait(timeout=10)
                result = self.service.reserve_batch([plan], batch_id=f"CS-{threading.get_ident()}", as_of=500)
                outcomes.append(result.results[0].reserved_cutter_ids)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(errors, [])
        self.assertEqual(outcomes, [["CUT-Y"]] * thread_count)
        self.assertEqual(self.store.count_active_reservations(), 1)
        self.assertEqual(len(self.store.list_transfer_orders()), 1)


class TestTransferDemoEndToEnd(unittest.TestCase):
    def test_sample_demo_resolves_dilemma_and_retry_replays(self) -> None:
        with TemporaryDirectory() as tmpdir:
            coord = CutterIndexCoordinator(db_path=Path(tmpdir) / "transfer.sqlite3", policy_path=POLICY_PATH)
            report = coord.run_transfer_demo(DATA_DIR)

            self.assertEqual(report["mode"], "transfer-demo")
            self.assertEqual(report["aborts_recorded"], 3)
            reservation = report["reservation"]
            by_order = {item["order_id"]: item for item in reservation["results"]}

            # The sole-source shift keeps F04; the urgent early shift is
            # redirected to its next best eligible cutter.
            self.assertEqual(by_order["WO-MID-1400"]["reserved_cutter_ids"], ["0042-F04"])
            self.assertEqual(by_order["WO-EARLY-0800"]["reserved_cutter_ids"], ["0042-G08"])
            self.assertNotIn("0042-F04", by_order["WO-EARLY-0800"]["reserved_cutter_ids"])
            self.assertEqual(
                by_order["WO-MID-1400"]["reservations"][0]["arbitration_reason"],
                REASON_SOLE_SOURCE_PROTECTED,
            )

            # OOD order: every recalled cutter is life-rejected -> pure shortage.
            ood = by_order["WO-OOD-BASALT-1130"]
            self.assertEqual(ood["reserved_cutter_ids"], [])
            self.assertEqual(ood["shortage_qty"], 2)
            self.assertTrue(all(ex["life_decision"] == "REJECT_OOD" for ex in ood["excluded_candidates"]))

            # Quantity shortage is reported.
            self.assertEqual(by_order["WO-COMPOSITE-1100"]["shortage_qty"], 1)

            # No rejected / pending-inspection cutter is ever pre-reserved.
            for order_result in reservation["results"]:
                for assignment in order_result["reservations"]:
                    self.assertEqual(assignment["life_decision"], "ACCEPT_FIT")

            contest_pairs = {
                (c["cutter_id"], c["claimant_order_id"], c["holder_order_id"])
                for c in reservation["contests"]
            }
            self.assertIn(("0042-F04", "WO-EARLY-0800", "WO-MID-1400"), contest_pairs)
            self.assertIn(("0042-F04", "WO-NIGHT-2000", "WO-MID-1400"), contest_pairs)

            # The three tailored tail locks remove exactly G08/G07/F03 from the
            # mid-shift recall before life scoring.
            self.assertEqual(
                by_order["WO-MID-1400"]["window_filtered_reasons"],
                {"TOMBSTONE_MAINTENANCE_LOCKOUT": 3},
            )
            self.assertEqual(by_order["WO-EARLY-0800"]["window_filtered_reasons"], {})

            chain_ok, verified = coord.journal_service.verify_hash_chain()
            self.assertTrue(chain_ok)
            self.assertGreaterEqual(verified, 1)

            # Identical retry of the whole batch replays every order verbatim.
            raw = json.loads((DATA_DIR / "transfer_orders.json").read_text(encoding="utf-8"))
            replay = coord.reserve_transfer_batch(
                orders=raw["orders"],
                batch_id=raw["batch_id"],
                as_of=raw["as_of"],
                strategy=raw["strategy"],
            )
            replay_map = {r.order_id: r.reserved_cutter_ids for r in replay.results}
            first_map = {oid: item["reserved_cutter_ids"] for oid, item in by_order.items()}
            self.assertEqual(replay_map, first_map)
            self.assertEqual(replay.replayed_order_count, 5)


class TestTransferHttpApi(unittest.TestCase):
    def _stage_sample(self, router) -> None:
        deltas = json.loads((DATA_DIR / "cutter_wear_deltas.json").read_text(encoding="utf-8"))
        status, staged = router.dispatch(
            "POST",
            "/api/index/stage",
            {"events": deltas["events"], "epoch_id": "epoch-transfer", "merge_with_active": False},
        )
        self.assertEqual(status, 200, staged)
        status, published = router.dispatch(
            "POST",
            "/api/epoch/switch",
            {"target_epoch": "epoch-transfer", "expected_generation": 0},
        )
        self.assertEqual(status, 200, published)

    def _two_order_body(self) -> dict:
        common = {
            "cutter_type": "face_single",
            "text": "granite hard rock face single high quartz low wear",
            "target_ucs_mpa": 215.0,
            "target_quartz_pct": 0.48,
            "target_cai": 4.0,
            "target_track_radius_mm": 1820.0,
            "target_blade_width_mm": 22.0,
        }
        return {
            "batch_id": "HTTP-BATCH-1",
            "as_of": 1733615400,
            "orders": [
                {
                    "order_id": "HTTP-EARLY",
                    "shift_code": "EARLY_SHIFT",
                    **common,
                    "slot_start": 1733616000,
                    "slot_end": 1733644800,
                    "required_qty": 1,
                    "latest_pickup_at": 1733616000,
                },
                {
                    "order_id": "HTTP-MID",
                    "shift_code": "MID_SHIFT",
                    **common,
                    "slot_start": 1733637600,
                    "slot_end": 1733666400,
                    "required_qty": 1,
                    "latest_pickup_at": 1733637600,
                },
            ],
        }

    def test_reserve_route_retry_query_validation_and_conflict(self) -> None:
        with TemporaryDirectory() as tmpdir:
            router = create_app(db_path=Path(tmpdir) / "http-transfer.sqlite3", policy_path=POLICY_PATH)
            self._stage_sample(router)

            status, routes = router.dispatch("GET", "/routes")
            self.assertEqual(status, 200)
            self.assertIn("/api/transfer/reserve", [r["path"] for r in routes["routes"]])

            body = self._two_order_body()
            status, response = router.dispatch("POST", "/api/transfer/reserve", body)
            self.assertEqual(status, 200, response)
            by_order = {o["order_id"]: o for o in response["results"]}
            # Equal scarcity class -> pickup urgency orders the early shift first.
            self.assertEqual(by_order["HTTP-EARLY"]["reserved_cutter_ids"], ["0042-F04"])
            self.assertEqual(by_order["HTTP-MID"]["reserved_cutter_ids"], ["0042-G08"])
            self.assertEqual(response["summary"]["total_shortage_qty"], 0)

            # Retry the exact same request -> stable replay.
            status, retry = router.dispatch("POST", "/api/transfer/reserve", body)
            self.assertEqual(status, 200, retry)
            self.assertTrue(all(o["replayed"] for o in retry["results"]))
            self.assertEqual(
                [o["reserved_cutter_ids"] for o in retry["results"]],
                [o["reserved_cutter_ids"] for o in response["results"]],
            )

            # Order query surface.
            status, detail = router.dispatch("GET", "/api/transfer/orders?order_id=HTTP-EARLY", None)
            self.assertEqual(status, 200)
            self.assertEqual(detail["order"]["order_id"], "HTTP-EARLY")
            self.assertEqual([r["cutter_id"] for r in detail["reservations"]], ["0042-F04"])
            status, missing = router.dispatch("GET", "/api/transfer/orders?order_id=DOES-NOT-EXIST", None)
            self.assertEqual(status, 404)
            self.assertEqual(missing["error"], "ORDER_NOT_FOUND")
            status, listing = router.dispatch("GET", "/api/transfer/reservations", None)
            self.assertEqual(status, 200)
            self.assertEqual(len(listing["active_reservations"]), 2)

            # Validation errors -> 400.
            status, empty = router.dispatch("POST", "/api/transfer/reserve", {"orders": []})
            self.assertEqual(status, 400)
            self.assertEqual(empty["error"], "INVALID_REQUEST")
            bad_order = {
                "order_id": "HTTP-BAD",
                "cutter_type": "face_single",
                "slot_start": 10,
                "slot_end": 5,
                "required_qty": 1,
                "latest_pickup_at": 1,
                "target_ucs_mpa": 100.0,
                "target_quartz_pct": 0.3,
                "target_cai": 2.0,
                "target_track_radius_mm": 200.0,
                "target_blade_width_mm": 20.0,
            }
            status, bad = router.dispatch("POST", "/api/transfer/reserve", {"orders": [bad_order]})
            self.assertEqual(status, 400)

            # Same order id with a changed payload -> 409.
            conflict_body = {"orders": [{**body["orders"][0], "slot_end": 1733645000}]}
            status, conflict = router.dispatch("POST", "/api/transfer/reserve", conflict_body)
            self.assertEqual(status, 409)
            self.assertEqual(conflict["error"], "ORDER_PAYLOAD_CONFLICT")

    def test_separate_batches_respect_committed_overlap(self) -> None:
        with TemporaryDirectory() as tmpdir:
            router = create_app(db_path=Path(tmpdir) / "http-cross.sqlite3", policy_path=POLICY_PATH)
            self._stage_sample(router)
            common = self._two_order_body()["orders"][0]

            first = {"batch_id": "CROSS-1", "as_of": 1733615400, "orders": [dict(common, order_id="CROSS-A")]}
            status, resp1 = router.dispatch("POST", "/api/transfer/reserve", first)
            self.assertEqual(status, 200, resp1)
            self.assertEqual(resp1["results"][0]["reserved_cutter_ids"], ["0042-F04"])

            second_order = dict(common, order_id="CROSS-B", slot_start=1733637600, slot_end=1733666400,
                                latest_pickup_at=1733637600)
            second = {"batch_id": "CROSS-2", "as_of": 1733615400, "orders": [second_order]}
            status, resp2 = router.dispatch("POST", "/api/transfer/reserve", second)
            self.assertEqual(status, 200, resp2)
            ids = resp2["results"][0]["reserved_cutter_ids"]
            self.assertNotIn("0042-F04", ids)
            self.assertEqual(ids, ["0042-G08"])
            self.assertEqual(resp2["contests"][0]["holder_order_id"], "CROSS-A")


    def test_route_aliases_are_accepted(self) -> None:
        with TemporaryDirectory() as tmpdir:
            router = create_app(db_path=Path(tmpdir) / "http-alias.sqlite3", policy_path=POLICY_PATH)
            self._stage_sample(router)
            body = {
                "as_of": 1733615400,
                "orders": [
                    {
                        "order_id": "ALIAS-1",
                        "cutter_type": "face_single",
                        "target_ucs_mpa": 215.0,
                        "target_quartz_pct": 0.48,
                        "target_cai": 4.0,
                        "target_track_radius_mm": 1820.0,
                        "target_blade_width_mm": 22.0,
                        "slot_start": 1733616000,
                        "slot_end": 1733644800,
                        "required_qty": 1,
                        "latest_pickup_at": 1733616000,
                    }
                ],
            }
            for alias in (
                "/api/transfer-orders/reserve",
                "/api/transfer_orders/reserve",
                "/api/reservations/batch",
            ):
                status, response = router.dispatch("POST", alias, body)
                # First alias creates ALIAS-1; subsequent aliases are retries
                # of the same order and must replay the identical assignment.
                self.assertEqual(status, 200, (alias, response))
                self.assertEqual(response["results"][0]["reserved_cutter_ids"], ["0042-F04"])


class TestTransferCli(unittest.TestCase):
    def test_transfer_demo_command_and_reserve_replay(self) -> None:
        with TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "cli-transfer.sqlite3"
            rc_demo = cli_main(
                ["--db-path", str(db_path), "--policy-path", str(POLICY_PATH), "transfer-demo",
                 "--data-dir", str(DATA_DIR)]
            )
            self.assertEqual(rc_demo, 0)

            buffer = io.StringIO()
            with redirect_stdout(buffer):
                rc_reserve = cli_main(
                    ["--db-path", str(db_path), "--policy-path", str(POLICY_PATH), "reserve",
                     "--input", str(DATA_DIR / "transfer_orders.json")]
                )
            self.assertEqual(rc_reserve, 0)
            payload = json.loads(buffer.getvalue())
            self.assertEqual(payload["summary"]["replayed_orders"], 5)
            self.assertEqual(payload["summary"]["total_shortage_qty"], 3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
