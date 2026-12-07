"""Contracts for batch transfer work-order pre-reservation (调拨工单批量预占).

The module sits on top of the existing multi-way retrieval / ring-life scoring
pipeline and turns a batch of transfer work orders into deterministic cutter
pre-occupations with explicit shortage accounting, scarcity-aware arbitration,
half-open slot mutual exclusion and per-order retry idempotency.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass, field
from typing import Any, Sequence

from tbm_cutter_index.cutter_delta_intake.contracts import ALLOWED_CUTTER_TYPES

# ---------------------------------------------------------------------------
# Life-score verdicts that forbid pre-reservation.
# ACCEPT_FIT            -> may be reserved.
# REJECT_OOD            -> 寿命评分判拒 (domain-out-of-distribution / risk reject).
# HOLD_FOR_INSPECTION   -> 待复检 (incompatible / high-wear risk hold).
# ---------------------------------------------------------------------------
LIFE_DECISION_ACCEPT = "ACCEPT_FIT"
LIFE_DECISION_REJECT = "REJECT_OOD"
LIFE_DECISION_HOLD = "HOLD_FOR_INSPECTION"

BLOCKED_LIFE_DECISIONS: frozenset[str] = frozenset(
    {LIFE_DECISION_REJECT, LIFE_DECISION_HOLD}
)

# Arbitration strategies for cross-order contention on overlapping slots.
STRATEGY_SCARCITY_URGENCY = "SCARCITY_URGENCY"
STRATEGY_URGENCY_FIRST = "URGENCY_FIRST"
STRATEGY_FIFO = "FIFO"
KNOWN_ARBITRATION_STRATEGIES: tuple[str, ...] = (
    STRATEGY_SCARCITY_URGENCY,
    STRATEGY_URGENCY_FIRST,
    STRATEGY_FIFO,
)
DEFAULT_ARBITRATION_STRATEGY = STRATEGY_SCARCITY_URGENCY

# Order fulfillment status derived from reserved vs required quantity.
ORDER_STATUS_FULL = "FULLY_RESERVED"
ORDER_STATUS_PARTIAL = "PARTIALLY_RESERVED"
ORDER_STATUS_NONE = "NO_CUTTER_AVAILABLE"

# Reservation lifecycle status.
RESERVATION_STATUS_ACTIVE = "RESERVED"
RESERVATION_STATUS_RELEASED = "RELEASED"

# Deterministic arbitration reason codes attached to every assignment.
REASON_SOLE_SOURCE_PROTECTED = "SCARCITY_SOLE_SOURCE_PROTECTED"
REASON_CONSTRAINED_ORDER = "SCARCITY_CONSTRAINED_ORDER"
REASON_TOP_FIT = "TOP_FIT_AVAILABLE"
REASON_NEXT_BEST = "NEXT_BEST_AVAILABLE"
REASON_IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
REASON_SLOT_CONFLICT_SKIPPED = "OVERLAPPING_RESERVATION_SKIPPED"

# Human-readable Chinese labels for the blocked life verdicts.
BLOCKED_DECISION_LABELS: dict[str, str] = {
    LIFE_DECISION_REJECT: "寿命评分判拒",
    LIFE_DECISION_HOLD: "待复检",
}

# Tolerant aliases for cutter type tokens (canonical enum stays the storage form).
CUTTER_TYPE_ALIASES: dict[str, str] = {
    "center_twin": "center_twin",
    "center": "center_twin",
    "center_double": "center_twin",
    "中心双联滚刀": "center_twin",
    "中心滚刀": "center_twin",
    "face_single": "face_single",
    "face": "face_single",
    "face_cutter": "face_single",
    "正面单刃滚刀": "face_single",
    "正面滚刀": "face_single",
    "单刃滚刀": "face_single",
    "gage_cutter": "gage_cutter",
    "gage": "gage_cutter",
    "gauge": "gage_cutter",
    "edge": "gage_cutter",
    "边缘滚刀": "gage_cutter",
    "边缘刮滚刀": "gage_cutter",
}


class TransferOrderValidationError(ValueError):
    """Raised when a transfer work order fails the input contract (HTTP 400)."""


class OrderPayloadConflictError(RuntimeError):
    """Same order_id retried with a different payload digest (HTTP 409)."""


class ReservationSlotConflictError(RuntimeError):
    """Defensive backstop when an overlapping reservation reaches the DB trigger."""


def _first_present(raw: dict[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


def _as_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool):
        raise TransferOrderValidationError(f"Field {field_name} must be an integer, got bool")
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float) and math.isfinite(value) and float(value).is_integer():
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        try:
            return int(text)
        except ValueError:
            try:
                f = float(text)
                if math.isfinite(f) and f.is_integer():
                    return int(f)
            except ValueError as exc:
                raise TransferOrderValidationError(
                    f"Field {field_name} must be an integer unix timestamp/count, got {value!r}"
                ) from exc
    raise TransferOrderValidationError(
        f"Field {field_name} must be an integer, got {value!r} of type {type(value).__name__}"
    )


def _as_finite_float(value: Any, field_name: str) -> float:
    if isinstance(value, bool):
        raise TransferOrderValidationError(f"Field {field_name} must be a number, got bool")
    if isinstance(value, (int, float)):
        result = float(value)
    elif isinstance(value, str):
        try:
            result = float(value.strip())
        except ValueError as exc:
            raise TransferOrderValidationError(
                f"Field {field_name} must be a finite number, got {value!r}"
            ) from exc
    else:
        raise TransferOrderValidationError(
            f"Field {field_name} must be a number, got {value!r}"
        )
    if not math.isfinite(result):
        raise TransferOrderValidationError(f"Field {field_name} must be finite, got {value!r}")
    return result


def normalize_cutter_type(value: Any) -> str:
    if value is None:
        raise TransferOrderValidationError("cutter_type is required")
    text = str(value).strip().lower()
    if text in ALLOWED_CUTTER_TYPES:
        return text
    if text in CUTTER_TYPE_ALIASES:
        return CUTTER_TYPE_ALIASES[text]
    raise TransferOrderValidationError(
        f"cutter_type={value!r} not supported; expected one of {sorted(ALLOWED_CUTTER_TYPES)}"
    )


def compute_order_payload_digest(order: "TransferOrder") -> str:
    """Stable SHA-256 (first 16 hex) digest of the normalized order contract."""
    canonical = json.dumps(order.canonical_dict(), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class TransferOrder:
    """One 调拨工单: a demand for ``required_qty`` cutters for a half-open slot.

    ``slot_start``/``slot_end`` is the 用刀档期 ``[slot_start, slot_end)``;
    ``latest_pickup_at`` is the 最晚领刀时间 deadline used by urgency arbitration.
    """

    order_id: str
    cutter_type: str
    slot_start: int
    slot_end: int
    required_qty: int
    latest_pickup_at: int
    target_ucs_mpa: float
    target_quartz_pct: float
    target_cai: float
    target_track_radius_mm: float
    target_blade_width_mm: float
    shift_code: str = ""
    text: str = ""
    priority: int = 0
    recall_top_k: int | None = None

    def canonical_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "cutter_type": self.cutter_type,
            "slot_start": self.slot_start,
            "slot_end": self.slot_end,
            "required_qty": self.required_qty,
            "latest_pickup_at": self.latest_pickup_at,
            "target_ucs_mpa": self.target_ucs_mpa,
            "target_quartz_pct": self.target_quartz_pct,
            "target_cai": self.target_cai,
            "target_track_radius_mm": self.target_track_radius_mm,
            "target_blade_width_mm": self.target_blade_width_mm,
            "shift_code": self.shift_code,
            "text": self.text,
            "priority": self.priority,
        }

    @property
    def payload_digest(self) -> str:
        return compute_order_payload_digest(self)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "TransferOrder":
        if not isinstance(raw, dict):
            raise TransferOrderValidationError(f"Each transfer order must be an object, got {type(raw).__name__}")

        raw_id = _first_present(raw, ("order_id", "work_order_id", "wo_id", "transfer_order_id", "id"))
        if raw_id is None or str(raw_id).strip() == "":
            raise TransferOrderValidationError("order_id is required and must be a non-empty string")
        order_id = str(raw_id).strip()

        cutter_type = normalize_cutter_type(
            _first_present(raw, ("cutter_type", "target_cutter_type", "type", "cutter_kind"))
        )

        slot_start = _as_int(
            _first_present(raw, ("slot_start", "use_start", "window_start", "req_start", "start_at")),
            "slot_start",
        )
        slot_end = _as_int(
            _first_present(raw, ("slot_end", "use_end", "window_end", "req_end", "end_at")),
            "slot_end",
        )
        if slot_start < 0 or slot_end < 0:
            raise TransferOrderValidationError("Slot timestamps must be non-negative Unix seconds")
        if slot_start >= slot_end:
            raise TransferOrderValidationError(
                f"Invalid half-open usage slot [{slot_start}, {slot_end}): slot_start must be < slot_end"
            )

        required_qty = _as_int(
            _first_present(raw, ("required_qty", "quantity", "qty", "demand_qty", "need_qty", "count")),
            "required_qty",
        )
        if required_qty < 1:
            raise TransferOrderValidationError("required_qty must be >= 1")
        if required_qty > 10000:
            raise TransferOrderValidationError("required_qty is unrealistically large (> 10000)")

        latest_pickup_at = _as_int(
            _first_present(
                raw,
                ("latest_pickup_at", "latest_pickup_time", "pickup_deadline", "latest_collect_at", "deadline_at"),
            ),
            "latest_pickup_at",
        )
        if latest_pickup_at < 0:
            raise TransferOrderValidationError("latest_pickup_at must be a non-negative Unix timestamp")

        target_ucs = _as_finite_float(
            _first_present(raw, ("target_ucs_mpa", "ucs_mpa", "target_ucs")), "target_ucs_mpa"
        )
        target_quartz = _as_finite_float(
            _first_present(raw, ("target_quartz_pct", "quartz_pct", "target_quartz")), "target_quartz_pct"
        )
        if not (0.0 <= target_quartz <= 1.0):
            raise TransferOrderValidationError("target_quartz_pct must lie in [0.0, 1.0]")
        target_cai = _as_finite_float(
            _first_present(raw, ("target_cai", "target_cai_abrasivity", "cai_abrasivity", "cai")), "target_cai"
        )
        target_track = _as_finite_float(
            _first_present(raw, ("target_track_radius_mm", "track_radius_mm", "track_radius")),
            "target_track_radius_mm",
        )
        target_blade = _as_finite_float(
            _first_present(raw, ("target_blade_width_mm", "blade_width_mm", "blade_width")),
            "target_blade_width_mm",
        )
        if target_ucs <= 0.0 or target_cai <= 0.0 or target_track <= 0.0 or target_blade <= 0.0:
            raise TransferOrderValidationError(
                "target_ucs_mpa/target_cai/target_track_radius_mm/target_blade_width_mm must be > 0"
            )

        priority_raw = _first_present(raw, ("priority", "priority_level", "dispatch_priority"))
        priority = 0 if priority_raw is None else _as_int(priority_raw, "priority")

        recall_raw = _first_present(raw, ("recall_top_k", "top_k", "candidate_limit"))
        recall_top_k = None if recall_raw is None else max(1, _as_int(recall_raw, "recall_top_k"))

        shift_code = str(_first_present(raw, ("shift_code", "shift", "work_shift", "shift_name")) or "").strip()
        text = str(_first_present(raw, ("text", "query_text", "search_text", "strata_text")) or "").strip()

        return cls(
            order_id=order_id,
            cutter_type=cutter_type,
            slot_start=slot_start,
            slot_end=slot_end,
            required_qty=required_qty,
            latest_pickup_at=latest_pickup_at,
            target_ucs_mpa=target_ucs,
            target_quartz_pct=target_quartz,
            target_cai=target_cai,
            target_track_radius_mm=target_track,
            target_blade_width_mm=target_blade,
            shift_code=shift_code,
            text=text,
            priority=priority,
            recall_top_k=recall_top_k,
        )


@dataclass(frozen=True)
class OrderCandidate:
    """One recalled cutter paired with its calibrated life verdict for an order."""

    cutter_id: str
    fusion_score: float
    rrf_score: float
    life_decision: str
    life_reason_code: str
    confidence: float = 0.0
    cutter_type: str = ""
    wear_mm: float = 0.0

    @property
    def reservable(self) -> bool:
        return self.life_decision == LIFE_DECISION_ACCEPT

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class OrderCandidatePlan:
    """Per-order retrieval+scoring result fed into the batch arbiter."""

    order: TransferOrder
    candidates: tuple[OrderCandidate, ...] = ()
    epoch_id: str = ""
    config_hash: str = ""
    window_filtered_reasons: dict[str, int] = field(default_factory=dict)

    def eligible_candidates(self) -> tuple[OrderCandidate, ...]:
        eligible = [c for c in self.candidates if c.reservable]
        eligible.sort(key=lambda c: (-float(c.fusion_score), c.cutter_id))
        return tuple(eligible)

    def blocked_candidates(self) -> tuple[OrderCandidate, ...]:
        return tuple(c for c in self.candidates if not c.reservable)


@dataclass(frozen=True)
class ReservationAssignment:
    """One cutter pre-occupied for one work order over its half-open slot."""

    reservation_id: str
    order_id: str
    cutter_id: str
    slot_start: int
    slot_end: int
    rank: int
    fusion_score: float
    life_decision: str
    life_reason_code: str
    arbitration_reason: str
    status: str = RESERVATION_STATUS_ACTIVE

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class OrderReservationResult:
    """Per-order outcome: reserved cutter numbers plus the shortage count."""

    order_id: str
    batch_id: str
    shift_code: str
    required_qty: int
    assignments: list[ReservationAssignment] = field(default_factory=list)
    eligible_candidate_count: int = 0
    excluded_candidates: list[dict[str, Any]] = field(default_factory=list)
    priority_key: list[Any] = field(default_factory=list)
    priority_strategy: str = ""
    contests: list[dict[str, Any]] = field(default_factory=list)
    payload_digest: str = ""
    replayed: bool = False
    idempotency: str = "NEW_ALLOCATION"
    window_filtered_reasons: dict[str, int] = field(default_factory=dict)

    @property
    def reserved_qty(self) -> int:
        return len(self.assignments)

    @property
    def shortage_qty(self) -> int:
        return max(0, int(self.required_qty) - self.reserved_qty)

    @property
    def fulfillment_status(self) -> str:
        if self.reserved_qty <= 0:
            return ORDER_STATUS_NONE
        if self.reserved_qty >= self.required_qty:
            return ORDER_STATUS_FULL
        return ORDER_STATUS_PARTIAL

    @property
    def reserved_cutter_ids(self) -> list[str]:
        return [a.cutter_id for a in sorted(self.assignments, key=lambda a: (a.rank, a.cutter_id))]

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "batch_id": self.batch_id,
            "shift_code": self.shift_code,
            "required_qty": self.required_qty,
            "reserved_qty": self.reserved_qty,
            "shortage_qty": self.shortage_qty,
            "fulfillment_status": self.fulfillment_status,
            "reserved_cutter_ids": self.reserved_cutter_ids,
            "reservations": [a.to_dict() for a in sorted(self.assignments, key=lambda a: (a.rank, a.cutter_id))],
            "eligible_candidate_count": self.eligible_candidate_count,
            "excluded_candidates": self.excluded_candidates,
            "priority_strategy": self.priority_strategy,
            "priority_key": self.priority_key,
            "contests": self.contests,
            "window_filtered_reasons": dict(self.window_filtered_reasons),
            "payload_digest": self.payload_digest,
            "replayed": self.replayed,
            "idempotency": self.idempotency,
        }


@dataclass
class TransferBatchResult:
    """Batch-level reservation report with deterministic arbitration audit trail."""

    batch_id: str
    as_of: int
    strategy: str
    results: list[OrderReservationResult]
    contests: list[dict[str, Any]] = field(default_factory=list)
    epoch_id: str = ""
    config_hash: str = ""
    replayed_order_count: int = 0

    def summary(self) -> dict[str, Any]:
        return {
            "order_count": len(self.results),
            "fully_reserved_orders": sum(
                1 for r in self.results if r.fulfillment_status == ORDER_STATUS_FULL
            ),
            "partial_orders": sum(1 for r in self.results if r.fulfillment_status == ORDER_STATUS_PARTIAL),
            "no_cutter_orders": sum(1 for r in self.results if r.fulfillment_status == ORDER_STATUS_NONE),
            "reserved_cutter_count": sum(r.reserved_qty for r in self.results),
            "required_cutter_count": sum(r.required_qty for r in self.results),
            "total_shortage_qty": sum(r.shortage_qty for r in self.results),
            "contested_claims": len(self.contests),
            "replayed_orders": self.replayed_order_count,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "as_of": self.as_of,
            "arbitration_strategy": self.strategy,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "summary": self.summary(),
            "contests": self.contests,
            "results": [r.to_dict() for r in self.results],
        }
