"""Deterministic batch arbitration and transactional pre-reservation store.

Arbitration policy (default ``SCARCITY_URGENCY``)
--------------------------------------------------
When several work orders claim the same cutter on overlapping half-open slots,
orders are processed in a deterministic priority order built from:

1. explicit manual ``priority`` (higher first; default 0 for every order);
2. *scarcity slack* ``len(eligible_candidates) - required_qty`` ascending — the
   order whose feasible set barely covers (or cannot cover) its demand is served
   first. In the flagship dilemma this protects the shift for which the cutter
   is the **only usable** one: stealing it for another shift's merely
   best-fitting cutter would create an unavoidable stoppage while the early
   shift still has graded alternatives;
3. number of eligible cutters ascending;
4. urgency: ``latest_pickup_at - as_of`` ascending (the early shift near its
   pickup deadline wins ties inside the same scarcity class);
5. earliest pickup deadline / slot start, then original batch sequence and
   ``order_id`` as total tie-breakers.

Every assignment then picks the order's highest-fusion-score eligible cutter
that does not overlap an already active reservation (historical or inside this
batch). Half-open boundaries (``slot_end == other.slot_start``) never conflict.

Concurrency
-----------
All read-check-write for a batch happens inside one SQLite
``BEGIN IMMEDIATE`` transaction, so concurrent batch requests serialize on the
WAL write lock and observe each other's committed reservations. A database
trigger additionally aborts any overlapping ``RESERVED`` row for the same
cutter as defense in depth.
"""

from __future__ import annotations

import json
import sqlite3
import time
from collections import defaultdict
from typing import Any, Sequence

from tbm_cutter_index.cutter_transfer_reservation.contracts import (
    DEFAULT_ARBITRATION_STRATEGY,
    KNOWN_ARBITRATION_STRATEGIES,
    REASON_CONSTRAINED_ORDER,
    REASON_IDEMPOTENT_REPLAY,
    REASON_NEXT_BEST,
    REASON_SLOT_CONFLICT_SKIPPED,
    REASON_SOLE_SOURCE_PROTECTED,
    REASON_TOP_FIT,
    RESERVATION_STATUS_ACTIVE,
    OrderCandidatePlan,
    OrderReservationResult,
    ReservationAssignment,
    ReservationSlotConflictError,
    OrderPayloadConflictError,
    TransferBatchResult,
    TransferOrder,
)
from tbm_cutter_index.spall_abort_tombstone.service import half_open_overlaps
from tbm_cutter_index.wal_db import WalEpochStore, utc_now_iso


def build_priority_key(
    order: TransferOrder,
    plan: OrderCandidatePlan,
    as_of: int,
    strategy: str,
    sequence: int,
) -> tuple[Any, ...]:
    """Return the deterministic sort key for an order in batch arbitration."""
    eligible_count = len(plan.eligible_candidates())
    scarcity_slack = eligible_count - int(order.required_qty)
    urgency_seconds = int(order.latest_pickup_at) - int(as_of)
    manual = -int(order.priority)  # larger explicit priority sorts first

    if strategy == "URGENCY_FIRST":
        return (
            manual,
            urgency_seconds,
            int(order.latest_pickup_at),
            int(order.slot_start),
            scarcity_slack,
            eligible_count,
            sequence,
            order.order_id,
        )
    if strategy == "FIFO":
        return (sequence, order.order_id)
    # SCARCITY_URGENCY (default): irreplaceable demand first, urgency as tie-break.
    return (
        manual,
        scarcity_slack,
        eligible_count,
        urgency_seconds,
        int(order.latest_pickup_at),
        int(order.slot_start),
        sequence,
        order.order_id,
    )


def priority_key_view(key: tuple[Any, ...]) -> list[Any]:
    """JSON-serializable copy of the exact deterministic sort key."""
    return list(key)


class _BusyInterval:
    __slots__ = ("cutter_id", "start", "end", "order_id", "source", "reservation_id")

    def __init__(
        self,
        cutter_id: str,
        start: int,
        end: int,
        order_id: str,
        source: str,
        reservation_id: str = "",
    ) -> None:
        self.cutter_id = cutter_id
        self.start = start
        self.end = end
        self.order_id = order_id
        self.source = source
        self.reservation_id = reservation_id


def _find_conflict(
    intervals: Sequence[_BusyInterval], slot_start: int, slot_end: int
) -> _BusyInterval | None:
    for interval in intervals:
        if half_open_overlaps(slot_start, slot_end, interval.start, interval.end):
            return interval
    return None


def arbitrate_and_allocate(
    plans: Sequence[OrderCandidatePlan],
    existing_reservations: Sequence[dict[str, Any]],
    as_of: int,
    strategy: str,
) -> tuple[dict[str, list[ReservationAssignment]], list[dict[str, Any]], dict[str, list[Any]]]:
    """Pure deterministic allocation.

    Returns ``(assignments_by_order, contest_records, priority_keys_by_order)``.
    ``existing_reservations`` are active rows from prior committed batches (or
    replayed orders of the current batch already present in the store).
    """
    if strategy not in KNOWN_ARBITRATION_STRATEGIES:
        raise ValueError(f"Unknown arbitration strategy: {strategy!r}")

    busy: dict[str, list[_BusyInterval]] = defaultdict(list)
    for row in existing_reservations:
        busy[str(row["cutter_id"])].append(
            _BusyInterval(
                cutter_id=str(row["cutter_id"]),
                start=int(row["slot_start"]),
                end=int(row["slot_end"]),
                order_id=str(row["order_id"]),
                source="EXISTING_RESERVATION",
                reservation_id=str(row.get("reservation_id", "")),
            )
        )

    keys: dict[str, tuple[Any, ...]] = {
        plan.order.order_id: build_priority_key(plan.order, plan, as_of, strategy, seq)
        for seq, plan in enumerate(plans)
    }
    ordered_plans = sorted(plans, key=lambda plan: keys[plan.order.order_id])

    assignments_by_order: dict[str, list[ReservationAssignment]] = {p.order.order_id: [] for p in plans}
    priority_views: dict[str, list[Any]] = {oid: priority_key_view(key) for oid, key in keys.items()}
    contests: list[dict[str, Any]] = []

    for plan in ordered_plans:
        order = plan.order
        key = keys[order.order_id]
        eligible = plan.eligible_candidates()
        constrained = len(eligible) <= int(order.required_qty)

        taken: list[ReservationAssignment] = []
        used_cutters: set[str] = set()
        rank = 0
        conflict_skips_before_assignment = 0
        for candidate in eligible:
            if len(taken) >= int(order.required_qty):
                break
            if candidate.cutter_id in used_cutters:
                continue
            conflict = _find_conflict(
                busy.get(candidate.cutter_id, ()), order.slot_start, order.slot_end
            )
            if conflict is not None:
                conflict_skips_before_assignment += 1
                contests.append(
                    {
                        "cutter_id": candidate.cutter_id,
                        "claimant_order_id": order.order_id,
                        "claimant_shift_code": order.shift_code,
                        "claimant_slot_start": order.slot_start,
                        "claimant_slot_end": order.slot_end,
                        "holder_order_id": conflict.order_id,
                        "holder_source": conflict.source,
                        "holder_reservation_id": conflict.reservation_id,
                        "holder_slot_start": conflict.start,
                        "holder_slot_end": conflict.end,
                        "resolution": REASON_SLOT_CONFLICT_SKIPPED,
                        "arbitration_strategy": strategy,
                    }
                )
                continue

            rank += 1
            if rank == 1 and conflict_skips_before_assignment > 0:
                # The order's top-ranked cutter was lost to an overlapping
                # reservation; this is the best remaining assignable cutter.
                reason = REASON_NEXT_BEST
            elif rank == 1 and constrained and len(eligible) == 1:
                reason = REASON_SOLE_SOURCE_PROTECTED
            elif rank == 1 and constrained:
                reason = REASON_CONSTRAINED_ORDER
            elif rank == 1:
                reason = REASON_TOP_FIT
            else:
                reason = REASON_NEXT_BEST

            reservation_id = f"RES-{order.order_id}-{candidate.cutter_id}"
            assignment = ReservationAssignment(
                reservation_id=reservation_id,
                order_id=order.order_id,
                cutter_id=candidate.cutter_id,
                slot_start=order.slot_start,
                slot_end=order.slot_end,
                rank=rank,
                fusion_score=float(candidate.fusion_score),
                life_decision=candidate.life_decision,
                life_reason_code=candidate.life_reason_code,
                arbitration_reason=reason,
                status=RESERVATION_STATUS_ACTIVE,
            )
            taken.append(assignment)
            used_cutters.add(candidate.cutter_id)
            busy[candidate.cutter_id].append(
                _BusyInterval(
                    cutter_id=candidate.cutter_id,
                    start=order.slot_start,
                    end=order.slot_end,
                    order_id=order.order_id,
                    source="BATCH_ALLOCATION",
                    reservation_id=reservation_id,
                )
            )
        assignments_by_order[order.order_id] = taken

    # Stable contest ordering for auditable reports.
    contests.sort(
        key=lambda c: (
            c["cutter_id"],
            c["claimant_order_id"],
            c["holder_order_id"],
            c["claimant_slot_start"],
        )
    )
    return assignments_by_order, contests, priority_views


class CutterTransferReservationService:
    """Transactional batch reservation store and arbitration entry point."""

    def __init__(self, store: WalEpochStore, policy: dict[str, Any] | None = None) -> None:
        self.store = store
        policy = policy or {}
        reservation_cfg = policy.get("reservation", {}) if isinstance(policy, dict) else {}
        self.default_strategy = str(
            reservation_cfg.get("arbitration_strategy", DEFAULT_ARBITRATION_STRATEGY)
        )
        if self.default_strategy not in KNOWN_ARBITRATION_STRATEGIES:
            self.default_strategy = DEFAULT_ARBITRATION_STRATEGY
        self.recall_top_k = int(reservation_cfg.get("recall_top_k", 500))

    def resolve_strategy(self, strategy: str | None) -> str:
        chosen = strategy or self.default_strategy
        if chosen not in KNOWN_ARBITRATION_STRATEGIES:
            raise ValueError(
                f"Unknown arbitration strategy: {chosen!r}; expected one of {KNOWN_ARBITRATION_STRATEGIES}"
            )
        return chosen

    # -- read helpers used by the HTTP/CLI query surface --------------------

    def get_order_row(self, order_id: str) -> dict[str, Any] | None:
        return self.store.get_transfer_order(order_id)

    def list_order_reservations(self, order_id: str) -> list[dict[str, Any]]:
        return self.store.list_reservations_for_order(order_id)

    def list_active_reservations(self) -> list[dict[str, Any]]:
        return self.store.list_active_cutter_reservations()

    # -- core batch entry ----------------------------------------------------

    def reserve_batch(
        self,
        plans: Sequence[OrderCandidatePlan],
        batch_id: str,
        as_of: int | None = None,
        strategy: str | None = None,
        epoch_id: str = "",
        config_hash: str = "",
    ) -> TransferBatchResult:
        if not plans:
            raise ValueError("reserve_batch requires at least one transfer order")
        chosen_strategy = self.resolve_strategy(strategy)
        now_ts = int(time.time()) if as_of is None else int(as_of)

        results_by_id: dict[str, OrderReservationResult] = {}
        all_contests: list[dict[str, Any]] = []
        replayed_count = 0

        try:
            with self.store.begin_immediate() as conn:
                new_plans: list[OrderCandidatePlan] = []
                replay_rows_by_order: dict[str, list[sqlite3.Row]] = {}
                required_qty_by_order: dict[str, int] = {}

                for plan in plans:
                    order = plan.order
                    digest = order.payload_digest
                    existing_order = conn.execute(
                        "SELECT order_id, payload_digest, required_qty FROM transfer_orders WHERE order_id = ?",
                        (order.order_id,),
                    ).fetchone()
                    if existing_order is not None:
                        if str(existing_order["payload_digest"]) != digest:
                            raise OrderPayloadConflictError(
                                f"Order {order.order_id!r} already exists with a different payload digest "
                                f"(stored={existing_order['payload_digest']}, submitted={digest}); "
                                "retry must reuse the identical work order payload"
                            )
                        rows = conn.execute(
                            """
                            SELECT * FROM cutter_reservations
                            WHERE order_id = ? AND status = ?
                            ORDER BY allocation_rank ASC, cutter_id ASC
                            """,
                            (order.order_id, RESERVATION_STATUS_ACTIVE),
                        ).fetchall()
                        replay_rows_by_order[order.order_id] = list(rows)
                        required_qty_by_order[order.order_id] = int(existing_order["required_qty"])
                        replayed_count += 1
                        continue

                    created_at = utc_now_iso()
                    conn.execute(
                        """
                        INSERT INTO transfer_orders (
                            order_id, batch_id, shift_code, cutter_type, payload_digest, payload_json,
                            required_qty, slot_start, slot_end, latest_pickup_at, priority,
                            created_at, first_seen_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            order.order_id,
                            batch_id,
                            order.shift_code,
                            order.cutter_type,
                            digest,
                            json.dumps(order.to_dict(), sort_keys=True, ensure_ascii=False),
                            order.required_qty,
                            order.slot_start,
                            order.slot_end,
                            order.latest_pickup_at,
                            order.priority,
                            created_at,
                            created_at,
                        ),
                    )
                    required_qty_by_order[order.order_id] = order.required_qty
                    new_plans.append(plan)

                active_rows = conn.execute(
                    "SELECT reservation_id, order_id, cutter_id, slot_start, slot_end, status "
                    "FROM cutter_reservations WHERE status = ?",
                    (RESERVATION_STATUS_ACTIVE,),
                ).fetchall()
                existing_reservations = [dict(row) for row in active_rows]

                assignments_by_order, contests, priority_views = arbitrate_and_allocate(
                    new_plans,
                    existing_reservations,
                    as_of=now_ts,
                    strategy=chosen_strategy,
                )
                all_contests.extend(contests)

                # Replayed orders did not enter the arbiter; still expose their
                # deterministic priority coordinates for audit completeness.
                for seq, plan in enumerate(plans):
                    oid = plan.order.order_id
                    if oid in replay_rows_by_order and oid not in priority_views:
                        priority_views[oid] = priority_key_view(
                            build_priority_key(plan.order, plan, now_ts, chosen_strategy, seq)
                        )

                inserted_at = utc_now_iso()
                for plan in new_plans:
                    order = plan.order
                    assignments = assignments_by_order[order.order_id]
                    for assignment in assignments:
                        conn.execute(
                            """
                            INSERT INTO cutter_reservations (
                                reservation_id, order_id, cutter_id, batch_id, slot_start, slot_end,
                                latest_pickup_at, life_decision, life_reason_code, fusion_score,
                                allocation_rank, status, arbitration_reason, created_at, updated_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                assignment.reservation_id,
                                assignment.order_id,
                                assignment.cutter_id,
                                batch_id,
                                assignment.slot_start,
                                assignment.slot_end,
                                order.latest_pickup_at,
                                assignment.life_decision,
                                assignment.life_reason_code,
                                assignment.fusion_score,
                                assignment.rank,
                                assignment.status,
                                assignment.arbitration_reason,
                                inserted_at,
                                inserted_at,
                            ),
                        )

                # Build result objects in the original submission order.
                for plan in plans:
                    order = plan.order
                    if order.order_id in replay_rows_by_order:
                        rows = replay_rows_by_order[order.order_id]
                        replay_assignments = [
                            ReservationAssignment(
                                reservation_id=str(r["reservation_id"]),
                                order_id=str(r["order_id"]),
                                cutter_id=str(r["cutter_id"]),
                                slot_start=int(r["slot_start"]),
                                slot_end=int(r["slot_end"]),
                                rank=int(r["allocation_rank"]),
                                fusion_score=float(r["fusion_score"]),
                                life_decision=str(r["life_decision"]),
                                life_reason_code=str(r["life_reason_code"]),
                                arbitration_reason=str(r["arbitration_reason"]),
                                status=str(r["status"]),
                            )
                            for r in rows
                        ]
                        result = OrderReservationResult(
                            order_id=order.order_id,
                            batch_id=batch_id,
                            shift_code=order.shift_code,
                            required_qty=required_qty_by_order[order.order_id],
                            assignments=replay_assignments,
                            eligible_candidate_count=len(plan.eligible_candidates()),
                            excluded_candidates=[c.to_dict() for c in plan.blocked_candidates()],
                            priority_key=priority_views.get(order.order_id, []),
                            priority_strategy=chosen_strategy,
                            contests=[],
                            payload_digest=order.payload_digest,
                            replayed=True,
                            idempotency=REASON_IDEMPOTENT_REPLAY,
                            window_filtered_reasons=dict(plan.window_filtered_reasons),
                        )
                    else:
                        order_contests = [c for c in contests if c["claimant_order_id"] == order.order_id]
                        result = OrderReservationResult(
                            order_id=order.order_id,
                            batch_id=batch_id,
                            shift_code=order.shift_code,
                            required_qty=order.required_qty,
                            assignments=assignments_by_order[order.order_id],
                            eligible_candidate_count=len(plan.eligible_candidates()),
                            excluded_candidates=[
                                {
                                    "cutter_id": c.cutter_id,
                                    "life_decision": c.life_decision,
                                    "reason_code": c.life_reason_code,
                                    "confidence": c.confidence,
                                    "label": _decision_label(c.life_decision),
                                }
                                for c in plan.blocked_candidates()
                            ],
                            priority_key=priority_views.get(order.order_id, []),
                            priority_strategy=chosen_strategy,
                            contests=order_contests,
                            payload_digest=order.payload_digest,
                            replayed=False,
                            idempotency="NEW_ALLOCATION",
                            window_filtered_reasons=dict(plan.window_filtered_reasons),
                        )
                    results_by_id[order.order_id] = result
        except sqlite3.IntegrityError as exc:
            # The overlap trigger is the last line of defense; the allocator and
            # BEGIN IMMEDIATE serialization should normally prevent this.
            raise ReservationSlotConflictError(
                f"Reservation write rejected by database overlap constraint: {exc}"
            ) from exc

        ordered_results = [results_by_id[plan.order.order_id] for plan in plans]
        return TransferBatchResult(
            batch_id=batch_id,
            as_of=now_ts,
            strategy=chosen_strategy,
            results=ordered_results,
            contests=all_contests,
            epoch_id=epoch_id,
            config_hash=config_hash,
            replayed_order_count=replayed_count,
        )


def _decision_label(decision: str) -> str:
    from tbm_cutter_index.cutter_transfer_reservation.contracts import BLOCKED_DECISION_LABELS

    return BLOCKED_DECISION_LABELS.get(decision, decision)


__all__ = [
    "CutterTransferReservationService",
    "arbitrate_and_allocate",
    "build_priority_key",
]
