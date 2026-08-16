"""Restart-safe handoff from confirmed occupancy to the Matrix outbox."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from parking_monitor.outbox_models import sanitize_mapping
from parking_spot_monitor.decision_memory_store import DecisionMemoryStore
from parking_spot_monitor.logging import StructuredLogger
from parking_spot_monitor.matrix_alerts import OCCUPIED_SPOT_EVENT_TYPE, occupied_spot_event_id
from parking_spot_monitor.matrix_dispatch import RuntimeMatrixDelivery, dispatch_matrix_event
from parking_spot_monitor.runtime_health import safe_error_context
from parking_spot_monitor.state import PendingOccupiedAlert, RuntimeState, save_runtime_state


@dataclass(frozen=True)
class PendingOccupiedReconciliation:
    runtime_state: RuntimeState
    matrix_errors: list[dict[str, Any]]
    state_save_error: dict[str, Any] | None = None


def with_pending_occupied_alerts(
    state: RuntimeState,
    alerts: Sequence[Mapping[str, Any]],
) -> RuntimeState:
    """Merge new per-spot intents without replacing older durable work."""

    pending = dict(state.pending_occupied_alerts)
    for raw_alert in alerts:
        payload = sanitize_mapping(dict(raw_alert), path="pending_occupied_alert")
        spot_id = str(payload.get("spot_id", ""))
        event_id = str(payload.get("event_id") or occupied_spot_event_id(payload))
        payload["event_id"] = event_id
        pending.setdefault(
            spot_id,
            PendingOccupiedAlert(
                spot_id=spot_id,
                event_id=event_id,
                payload=payload,
            ),
        )
    return replace(state, pending_occupied_alerts=pending)


def reconcile_pending_occupied_alerts(
    state: RuntimeState,
    *,
    state_path: Path,
    matrix_delivery: RuntimeMatrixDelivery | None,
    logger: StructuredLogger,
    decision_memory_store: DecisionMemoryStore | None = None,
) -> PendingOccupiedReconciliation:
    """Idempotently enqueue durable intents and clear only after durable success."""

    if matrix_delivery is None or not state.pending_occupied_alerts:
        return PendingOccupiedReconciliation(state, [])

    matrix_errors: list[dict[str, Any]] = []
    reconciled_spots: set[str] = set()
    for spot_id, pending in sorted(state.pending_occupied_alerts.items()):
        error = dispatch_matrix_event(
            matrix_delivery,
            OCCUPIED_SPOT_EVENT_TYPE,
            pending.payload,
            logger=logger,
            decision_memory_store=decision_memory_store,
        )
        if error is None:
            reconciled_spots.add(spot_id)
        else:
            matrix_errors.append(error)

    if not reconciled_spots:
        return PendingOccupiedReconciliation(state, matrix_errors)
    remaining = {
        spot_id: pending
        for spot_id, pending in state.pending_occupied_alerts.items()
        if spot_id not in reconciled_spots
    }
    cleared = replace(state, pending_occupied_alerts=remaining)
    try:
        save_runtime_state(state_path, cleared, logger=logger)
    except Exception as exc:
        return PendingOccupiedReconciliation(
            state,
            matrix_errors,
            safe_error_context("state-save", exc, extra={"action": "clear-pending-occupied-alerts"}),
        )
    return PendingOccupiedReconciliation(cleared, matrix_errors)
