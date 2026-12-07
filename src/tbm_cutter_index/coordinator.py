from __future__ import annotations

import json
import time
import uuid
from pathlib import Path
from typing import Any

from tbm_cutter_index.cutter_delta_intake.contracts import CutterWearDelta, IntakeBatchSummary
from tbm_cutter_index.cutter_delta_intake.service import CutterDeltaIntakeService
from tbm_cutter_index.cutter_epoch_switch.contracts import EpochSwitchOutcome
from tbm_cutter_index.cutter_epoch_switch.service import CutterEpochSwitchService
from tbm_cutter_index.cutter_hit_metrics.contracts import BatchEvalSummary, QueryEvalInput
from tbm_cutter_index.cutter_hit_metrics.service import CutterHitMetricsService
from tbm_cutter_index.cutter_transfer_reservation.contracts import (
    OrderCandidate,
    OrderCandidatePlan,
    TransferBatchResult,
    TransferOrder,
    TransferOrderValidationError,
)
from tbm_cutter_index.cutter_transfer_reservation.service import CutterTransferReservationService
from tbm_cutter_index.cutter_window_match.contracts import CutterQuery, WindowMatchResponse
from tbm_cutter_index.cutter_window_match.service import CutterWindowMatchService
from tbm_cutter_index.ring_life_scorer.contracts import LifeScoreInput, LifeScoreOutput
from tbm_cutter_index.ring_life_scorer.service import RingLifeScorerService
from tbm_cutter_index.spall_abort_tombstone.contracts import TombstoneEntry
from tbm_cutter_index.spall_abort_tombstone.service import SpallAbortTombstoneService
from tbm_cutter_index.tbm_index_journal.contracts import JournalExportResult
from tbm_cutter_index.tbm_index_journal.service import TbmIndexJournalService
from tbm_cutter_index.track_ring_inv_idx.contracts import SegmentSnapshot
from tbm_cutter_index.track_ring_inv_idx.service import TrackRingIndexService
from tbm_cutter_index.wal_db import WalEpochStore, compute_policy_config_hash


def load_policy_file(policy_path: str | Path | None = None) -> dict[str, Any]:
    if policy_path is None:
        default_path = Path(__file__).resolve().parents[2] / "configs" / "tbm_index_policy.json"
        if default_path.is_file():
            policy_path = default_path
    if policy_path is not None and Path(policy_path).is_file():
        return json.loads(Path(policy_path).read_text(encoding="utf-8"))
    return {
        "policy_version": "default-inline",
        "bm25": {"k1": 1.4, "b": 0.72},
        "rrf": {"k": 60, "bm25_weight": 1.0, "vector_weight": 1.0, "ips_gamma": 0.08},
        "calibration": {
            "temperature": 1.85,
            "ood_energy_threshold": -1.15,
            "ood_z_threshold": 4.2,
            "feature_means": [125.0, 0.38, 2.4, 0.32, 1850.0, 19.0],
            "feature_stds": [58.0, 0.22, 1.35, 0.24, 980.0, 3.6],
            "var_eps": 1e-6,
        },
        "limits": {},
        "safety_pinned_faults": ["SEAL_OIL_LEAK", "HUB_CRACK", "BEARING_SEIZE"],
        "reservation": {
            "arbitration_strategy": "SCARCITY_URGENCY",
            "recall_top_k": 500,
        },
    }


class CutterIndexCoordinator:
    """Orchestrates incremental indexing, epoch switching, abort rollbacks, retrieval, and evaluation."""

    def __init__(
        self,
        db_path: str | Path,
        policy_path: str | Path | None = None,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.policy = dict(policy) if policy is not None else load_policy_file(policy_path)
        self.config_hash = compute_policy_config_hash(self.policy)
        self.store = WalEpochStore(db_path)

        self.intake_service = CutterDeltaIntakeService(limits=self.policy.get("limits"))
        self.index_service = TrackRingIndexService()
        self.tombstone_service = SpallAbortTombstoneService(
            safety_pinned_faults=self.policy.get("safety_pinned_faults")
        )
        self.tombstone_service.load_from_store(self.store)
        self.match_service = CutterWindowMatchService(policy=self.policy)
        self.scorer_service = RingLifeScorerService(config=self.policy.get("calibration"))
        self.journal_service = TbmIndexJournalService(store=self.store)
        self.epoch_service = CutterEpochSwitchService(
            store=self.store,
            index_service=self.index_service,
            match_service=self.match_service,
            journal_service=self.journal_service,
            tombstone_service=self.tombstone_service,
        )
        self.metrics_service = CutterHitMetricsService()
        self.reservation_service = CutterTransferReservationService(store=self.store, policy=self.policy)

    def clean_intake(self, events: list[dict[str, Any]], batch_id: str = "BATCH-001", persist_idempotency: bool = True) -> IntakeBatchSummary:
        ext_store = self.store if persist_idempotency else None
        return self.intake_service.ingest_batch(events, batch_id=batch_id, external_store=ext_store)

    def stage_from_deltas(
        self,
        deltas: list[CutterWearDelta],
        epoch_id: str,
        merge_with_active: bool = True,
    ) -> SegmentSnapshot:
        pointer = self.epoch_service.current_pointer()
        base_snap: SegmentSnapshot | None = None
        if merge_with_active and pointer.active_epoch != "epoch-0000":
            row = self.store.get_epoch_snapshot(pointer.active_epoch)
            if row is not None:
                base_snap = SegmentSnapshot.from_dict(row["manifest"])
        snap = self.index_service.merge_incremental(
            base_segment=base_snap,
            deltas=deltas,
            new_epoch_id=epoch_id,
            config_hash=self.config_hash,
        )
        self.epoch_service.stage_epoch(snapshot=snap, parent_epoch=pointer.active_epoch, policy=self.policy)
        return snap

    def publish_epoch(self, epoch_id: str, expected_generation: int, reason: str = "ATOMIC_PUBLISH") -> EpochSwitchOutcome:
        return self.epoch_service.switch_epoch(
            target_epoch=epoch_id,
            expected_generation=expected_generation,
            policy=self.policy,
            reason=reason,
        )

    def record_spall_abort(
        self,
        cutter_id: str,
        fault_code: str,
        lock_start: int,
        lock_end: int,
        severity: str = "HIGH",
        inspector: str = "SYSTEM",
        note: str = "",
    ) -> TombstoneEntry:
        pointer = self.epoch_service.current_pointer()
        entry = self.tombstone_service.record_abort(
            cutter_id=cutter_id,
            epoch_id=pointer.active_epoch,
            generation=pointer.generation,
            fault_code=fault_code,
            lock_start=lock_start,
            lock_end=lock_end,
            severity=severity,
            inspector=inspector,
            note=note,
            external_store=self.store,
        )
        self.match_service.invalidate_cache(pointer.config_hash, pointer.active_epoch, reason=f"ABORT:{fault_code}")
        self.journal_service.record_event(
            tx_id=f"tx-{uuid.uuid4().hex[:12]}",
            action="ABORT_TOMBSTONE",
            epoch_id=pointer.active_epoch,
            previous_epoch=pointer.active_epoch,
            generation=pointer.generation,
            config_hash=pointer.config_hash,
            reason_code=fault_code,
            payload=entry.to_dict(),
        )
        return entry

    def rollback_epoch(self, target_epoch: str, expected_generation: int, reason: str = "SPALL_ABORT_ROLLBACK") -> EpochSwitchOutcome:
        return self.epoch_service.rollback_epoch(
            target_epoch=target_epoch,
            expected_generation=expected_generation,
            policy=self.policy,
            reason=reason,
        )

    def search_and_score(self, query: CutterQuery) -> tuple[WindowMatchResponse, list[LifeScoreOutput]]:
        pointer = self.epoch_service.current_pointer()
        snap = self.epoch_service.load_epoch_snapshot(pointer.active_epoch)
        active_snap, _ = self.index_service.get_postings_for_epoch(
            snap, expected_epoch_id=pointer.active_epoch, expected_config_hash=pointer.config_hash
        )
        match_resp = self.match_service.search(
            query=query,
            snapshot=active_snap,
            tombstone_service=self.tombstone_service,
            active_config_hash=pointer.config_hash,
        )
        score_inputs = [
            LifeScoreInput(
                sample_id=f"{query.query_id}:{cand.cutter_id}",
                cutter_id=cand.cutter_id,
                target_ucs_mpa=query.target_ucs_mpa,
                target_quartz_pct=query.target_quartz_pct,
                target_cai=query.target_cai,
                wear_ratio=cand.wear_mm / 45.0,
                track_radius_mm=cand.track_radius_mm,
                blade_width_mm=cand.blade_width_mm,
                cutter_ucs_mpa=cand.ucs_mpa,
                rrf_score=cand.rrf_score,
            )
            for cand in match_resp.candidates
        ]
        if score_inputs:
            batch_scored = self.scorer_service.score_batch(score_inputs)
            scored_outputs = batch_scored.outputs
        else:
            scored_outputs = []
        return match_resp, scored_outputs

    # ------------------------------------------------------------------
    # Batch transfer work-order pre-reservation (调拨工单批量预占)
    # ------------------------------------------------------------------

    @staticmethod
    def _default_order_text(order: TransferOrder) -> str:
        return (
            f"{order.cutter_type} disc cutter strata fit "
            f"ucs_{int(round(order.target_ucs_mpa))}mpa "
            f"quartz_{order.target_quartz_pct:.2f} "
            f"cai_{order.target_cai:.1f} "
            f"track_radius_{int(round(order.target_track_radius_mm))}mm "
            f"blade_width_{int(round(order.target_blade_width_mm))}mm"
        )

    def reserve_transfer_batch(
        self,
        orders: list[dict[str, Any] | TransferOrder],
        batch_id: str | None = None,
        as_of: int | None = None,
        strategy: str | None = None,
        record_journal: bool = True,
    ) -> TransferBatchResult:
        """Recall+score every transfer order and atomically pre-reserve cutters.

        Each order is run through the existing RRF window retrieval and the
        calibrated ring-life scorer; only ``ACCEPT_FIT`` cutters are eligible.
        The reservation service then performs scarcity-aware batch arbitration
        inside one SQLite write transaction so overlapping slots never double
        book a cutter and retries of the same ``order_id`` replay verbatim.
        """
        if not orders:
            raise TransferOrderValidationError("orders must contain at least one transfer work order")

        parsed_orders: list[TransferOrder] = []
        seen_order_ids: set[str] = set()
        for raw_order in orders:
            order = raw_order if isinstance(raw_order, TransferOrder) else TransferOrder.from_dict(raw_order)
            if order.order_id in seen_order_ids:
                raise TransferOrderValidationError(f"Duplicate order_id within the same batch: {order.order_id}")
            seen_order_ids.add(order.order_id)
            parsed_orders.append(order)

        effective_batch_id = batch_id or f"TR-BATCH-{uuid.uuid4().hex[:12].upper()}"
        effective_as_of = int(time.time()) if as_of is None else int(as_of)

        pointer = self.epoch_service.current_pointer()
        snap = self.epoch_service.load_epoch_snapshot(pointer.active_epoch)
        active_snap, _ = self.index_service.get_postings_for_epoch(
            snap, expected_epoch_id=pointer.active_epoch, expected_config_hash=pointer.config_hash
        )

        plans: list[OrderCandidatePlan] = []
        for order in parsed_orders:
            query = CutterQuery(
                query_id=f"reserve:{order.order_id}",
                text=order.text or self._default_order_text(order),
                target_cutter_type=order.cutter_type,
                target_ucs_mpa=order.target_ucs_mpa,
                target_quartz_pct=order.target_quartz_pct,
                target_cai=order.target_cai,
                target_track_radius_mm=order.target_track_radius_mm,
                target_blade_width_mm=order.target_blade_width_mm,
                req_start=order.slot_start,
                req_end=order.slot_end,
                # Reservation must see the whole feasible set (not just the
                # default top-5) so scarcity arbitration and shortage counts are
                # complete; the in-memory segment is small and offline.
                top_k=int(order.recall_top_k or max(active_snap.doc_count, self.reservation_service.recall_top_k)),
            )
            match_resp = self.match_service.search(
                query=query,
                snapshot=active_snap,
                tombstone_service=self.tombstone_service,
                active_config_hash=pointer.config_hash,
            )
            score_inputs = [
                LifeScoreInput(
                    sample_id=f"{query.query_id}:{cand.cutter_id}",
                    cutter_id=cand.cutter_id,
                    target_ucs_mpa=query.target_ucs_mpa,
                    target_quartz_pct=query.target_quartz_pct,
                    target_cai=query.target_cai,
                    wear_ratio=cand.wear_mm / 45.0,
                    track_radius_mm=cand.track_radius_mm,
                    blade_width_mm=cand.blade_width_mm,
                    cutter_ucs_mpa=cand.ucs_mpa,
                    rrf_score=cand.rrf_score,
                )
                for cand in match_resp.candidates
            ]
            scored_outputs = (
                self.scorer_service.score_batch(score_inputs).outputs if score_inputs else []
            )
            candidates = tuple(
                OrderCandidate(
                    cutter_id=cand.cutter_id,
                    fusion_score=float(cand.final_fusion_score),
                    rrf_score=float(cand.rrf_score),
                    life_decision=score.decision,
                    life_reason_code=score.reason_code,
                    confidence=float(score.confidence),
                    cutter_type=cand.cutter_type,
                    wear_mm=float(cand.wear_mm),
                )
                for cand, score in zip(match_resp.candidates, scored_outputs)
            )
            plans.append(
                OrderCandidatePlan(
                    order=order,
                    candidates=candidates,
                    epoch_id=pointer.active_epoch,
                    config_hash=pointer.config_hash,
                    window_filtered_reasons=dict(match_resp.filtered_out_reasons),
                )
            )

        result = self.reservation_service.reserve_batch(
            plans,
            batch_id=effective_batch_id,
            as_of=effective_as_of,
            strategy=strategy,
            epoch_id=pointer.active_epoch,
            config_hash=pointer.config_hash,
        )

        if record_journal:
            self.journal_service.record_event(
                tx_id=f"tx-{uuid.uuid4().hex[:12]}",
                action="TRANSFER_RESERVATION_BATCH",
                epoch_id=pointer.active_epoch,
                previous_epoch=pointer.active_epoch,
                generation=pointer.generation,
                config_hash=pointer.config_hash,
                reason_code=result.strategy,
                payload={
                    "batch_id": result.batch_id,
                    "as_of": result.as_of,
                    "strategy": result.strategy,
                    "summary": result.summary(),
                    "orders": [
                        {
                            "order_id": r.order_id,
                            "shift_code": r.shift_code,
                            "reserved_cutter_ids": r.reserved_cutter_ids,
                            "required_qty": r.required_qty,
                            "shortage_qty": r.shortage_qty,
                            "fulfillment_status": r.fulfillment_status,
                            "replayed": r.replayed,
                        }
                        for r in result.results
                    ],
                    "contests": result.contests,
                },
            )
        return result

    def get_transfer_order_detail(self, order_id: str) -> dict[str, Any] | None:
        order = self.store.get_transfer_order(order_id)
        if order is None:
            return None
        return {
            "order": order,
            "reservations": self.store.list_reservations_for_order(order_id),
        }

    def list_active_transfer_reservations(self) -> list[dict[str, Any]]:
        return self.store.list_active_cutter_reservations()

    def run_transfer_demo(self, data_dir: str | Path) -> dict[str, Any]:
        """End-to-end transfer reservation drill from ``transfer_orders.json``.

        Stages the sample cutter index, optionally records scenario abort
        tombstones from the same file's ``aborts`` setup section, then runs the
        batch reservation arbitration that demonstrates the contested-slot
        policy (early shift urgency vs. the other shift's sole usable cutter).
        """
        base = Path(data_dir)
        deltas_raw = json.loads((base / "cutter_wear_deltas.json").read_text(encoding="utf-8"))
        transfer_raw = json.loads((base / "transfer_orders.json").read_text(encoding="utf-8"))

        intake_summary = self.clean_intake(deltas_raw["events"], batch_id="TRANSFER-DEMO-INTAKE")
        self.stage_from_deltas(intake_summary.accepted, epoch_id="epoch-0001", merge_with_active=False)
        gen0 = self.epoch_service.current_pointer().generation
        self.publish_epoch("epoch-0001", expected_generation=gen0, reason="TRANSFER_DEMO_PUBLISH")

        abort_records: list[dict[str, Any]] = []
        for item in transfer_raw.get("aborts", []):
            entry = self.record_spall_abort(
                cutter_id=str(item["cutter_id"]),
                fault_code=str(item["fault_code"]),
                lock_start=int(item["lock_start"]),
                lock_end=int(item["lock_end"]),
                severity=str(item.get("severity", "HIGH")),
                inspector=str(item.get("inspector", "TRANSFER_DEMO")),
                note=str(item.get("note", "")),
            )
            abort_records.append(entry.to_dict())

        result = self.reserve_transfer_batch(
            orders=transfer_raw["orders"],
            batch_id=str(transfer_raw.get("batch_id", "TRANSFER-DEMO-BATCH")),
            as_of=transfer_raw.get("as_of"),
            strategy=transfer_raw.get("strategy"),
        )
        return {
            "mode": "transfer-demo",
            "intake": {
                "total": intake_summary.total_received,
                "accepted": len(intake_summary.accepted),
                "quarantined": len(intake_summary.quarantined),
            },
            "aborts_recorded": len(abort_records),
            "aborts": abort_records,
            "reservation": result.to_dict(),
        }

    def evaluate_queries(self, eval_inputs: list[QueryEvalInput]) -> BatchEvalSummary:
        return self.metrics_service.evaluate_batch(eval_inputs)

    def export_journal(self, target_path: str | Path) -> JournalExportResult:
        pointer = self.epoch_service.current_pointer()
        return self.journal_service.export_atomic_json(
            target_path=target_path,
            epoch_id=pointer.active_epoch,
            config_hash=pointer.config_hash,
        )

    def run_demo(self, data_dir: str | Path, export_path: str | Path | None = None) -> dict[str, Any]:
        base = Path(data_dir)
        deltas_raw = json.loads((base / "cutter_wear_deltas.json").read_text(encoding="utf-8"))
        queries_raw = json.loads((base / "tbm_search_queries.json").read_text(encoding="utf-8"))

        intake_summary = self.clean_intake(deltas_raw["events"], batch_id=deltas_raw.get("batch_id", "DEMO-BATCH"))
        snap_v1 = self.stage_from_deltas(intake_summary.accepted, epoch_id="epoch-0001", merge_with_active=False)
        gen0 = self.epoch_service.current_pointer().generation
        pub_outcome = self.publish_epoch("epoch-0001", expected_generation=gen0, reason="DEMO_INITIAL_PUBLISH")

        search_reports = []
        eval_inputs: list[QueryEvalInput] = []
        for q_raw in queries_raw["queries"][:3]:
            query = CutterQuery(
                query_id=q_raw["query_id"],
                text=q_raw["text"],
                target_cutter_type=q_raw["target_cutter_type"],
                target_ucs_mpa=float(q_raw["target_ucs_mpa"]),
                target_quartz_pct=float(q_raw["target_quartz_pct"]),
                target_cai=float(q_raw["target_cai"]),
                target_track_radius_mm=float(q_raw["target_track_radius_mm"]),
                target_blade_width_mm=float(q_raw["target_blade_width_mm"]),
                req_start=int(q_raw["req_start"]),
                req_end=int(q_raw["req_end"]),
                top_k=int(q_raw.get("top_k", 5)),
            )
            match_resp, scored = self.search_and_score(query)
            search_reports.append(
                {
                    "query_id": query.query_id,
                    "top_hits": [c.cutter_id for c in match_resp.candidates],
                    "decisions": [s.decision for s in scored],
                }
            )
            eval_inputs.append(
                QueryEvalInput(
                    query_id=query.query_id,
                    retrieved_ids=tuple(c.cutter_id for c in match_resp.candidates),
                    relevant_grades={k: float(v) for k, v in q_raw["relevant_cutters"].items()},
                    top_k=query.top_k,
                )
            )
        eval_summary = self.evaluate_queries(eval_inputs)
        export_res = self.export_journal(export_path) if export_path else None
        return {
            "mode": "demo",
            "intake": {
                "total": intake_summary.total_received,
                "accepted": len(intake_summary.accepted),
                "quarantined": len(intake_summary.quarantined),
            },
            "staged_digest": snap_v1.segment_digest,
            "published": pub_outcome.to_dict(),
            "search_reports": search_reports,
            "metrics": eval_summary.to_dict(),
            "export": export_res.to_dict() if export_res else None,
        }

    def run_degraded(self, data_dir: str | Path) -> dict[str, Any]:
        base = Path(data_dir)
        deltas_raw = json.loads((base / "cutter_wear_deltas.json").read_text(encoding="utf-8"))
        aborts_raw = json.loads((base / "spall_abort_events.json").read_text(encoding="utf-8"))
        queries_raw = json.loads((base / "tbm_search_queries.json").read_text(encoding="utf-8"))

        intake_summary = self.clean_intake(deltas_raw["events"], batch_id="DEGRADED-INTAKE")
        self.stage_from_deltas(intake_summary.accepted, epoch_id="epoch-0001", merge_with_active=False)
        gen0 = self.epoch_service.current_pointer().generation
        self.publish_epoch("epoch-0001", expected_generation=gen0, reason="STABLE_V1")

        self.stage_from_deltas(intake_summary.accepted[:2], epoch_id="epoch-0002", merge_with_active=True)
        gen1 = self.epoch_service.current_pointer().generation
        self.publish_epoch("epoch-0002", expected_generation=gen1, reason="CANDIDATE_V2")

        abort_records = []
        for item in aborts_raw["aborts"]:
            entry = self.record_spall_abort(
                cutter_id=item["cutter_id"],
                fault_code=item["fault_code"],
                lock_start=int(item["lock_start"]),
                lock_end=int(item["lock_end"]),
                severity=item["severity"],
                inspector=item["inspector"],
                note=item["note"],
            )
            abort_records.append(entry.to_dict())

        gen2 = self.epoch_service.current_pointer().generation
        rollback_res = self.rollback_epoch("epoch-0001", expected_generation=gen2, reason="EMERGENCY_SPALL_ABORT")

        ood_q = queries_raw["queries"][3]
        ood_score = self.scorer_service.score_single(
            LifeScoreInput(
                sample_id=ood_q["query_id"],
                cutter_id="0042-F04",
                target_ucs_mpa=float(ood_q["target_ucs_mpa"]),
                target_quartz_pct=float(ood_q["target_quartz_pct"]),
                target_cai=float(ood_q["target_cai"]),
                wear_ratio=0.1,
                track_radius_mm=float(ood_q["target_track_radius_mm"]),
                blade_width_mm=float(ood_q["target_blade_width_mm"]),
                cutter_ucs_mpa=215.0,
            )
        )

        empty_q = queries_raw["queries"][4]
        empty_match, _ = self.search_and_score(
            CutterQuery(
                query_id=empty_q["query_id"],
                text=empty_q["text"],
                target_cutter_type=empty_q["target_cutter_type"],
                target_ucs_mpa=float(empty_q["target_ucs_mpa"]),
                target_quartz_pct=float(empty_q["target_quartz_pct"]),
                target_cai=float(empty_q["target_cai"]),
                target_track_radius_mm=float(empty_q["target_track_radius_mm"]),
                target_blade_width_mm=float(empty_q["target_blade_width_mm"]),
                req_start=int(empty_q["req_start"]),
                req_end=int(empty_q["req_end"]),
                top_k=int(empty_q["top_k"]),
            )
        )
        eval_res = self.evaluate_queries(
            [
                QueryEvalInput(
                    query_id=empty_q["query_id"],
                    retrieved_ids=tuple(c.cutter_id for c in empty_match.candidates),
                    relevant_grades={k: float(v) for k, v in empty_q["relevant_cutters"].items()},
                    top_k=int(empty_q["top_k"]),
                ),
                QueryEvalInput(
                    query_id=ood_q["query_id"],
                    retrieved_ids=(),
                    relevant_grades={},
                    top_k=3,
                ),
            ]
        )
        return {
            "mode": "degraded",
            "quarantine_reasons": [q.reason_code for q in intake_summary.quarantined],
            "sentinel_count": intake_summary.sentinel_count,
            "conflict_count": intake_summary.conflict_count,
            "aborts_recorded": len(abort_records),
            "rollback": rollback_res.to_dict(),
            "retained_safety_pinned": [e.to_dict() for e in self.tombstone_service.all_active_entries()],
            "ood_decision": ood_score.to_dict(),
            "empty_eval": eval_res.to_dict(),
        }
