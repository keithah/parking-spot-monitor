from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from PIL import Image

from parking_monitor.matrix_outbox_delivery import MatrixOutboxDelivery
from parking_monitor.outbox import LocalOutbox, OutboxPersistenceError
from parking_spot_monitor.capture_loop import run_capture_loop
from parking_spot_monitor.config import load_settings
from parking_spot_monitor.detection import DetectionFilterResult, SpotDetectionCandidate, SpotDetectionResult
from parking_spot_monitor.logging import StructuredLogger
from parking_spot_monitor.occupancy import OccupancyStatus, SpotOccupancyState
from parking_spot_monitor.runtime_owner_vehicle_cache import OwnerVehicleRuntimeCache
from parking_spot_monitor.runtime_state_update import _update_runtime_state_for_frame
from parking_spot_monitor.state import PendingOccupiedAlert, RuntimeState, load_runtime_state, save_runtime_state

SPOT_IDS = ("left_spot", "right_spot")
LEFT_EVENT_ID = "occupancy-occupied-event:left_spot:2026-07-30T12:00:00+00:00"
RIGHT_EVENT_ID = "occupancy-occupied-event:right_spot:2026-07-30T12:00:00+00:00"


class RecordingMatrixClient:
    def __init__(self) -> None:
        self.texts: list[dict[str, Any]] = []

    def send_text(self, *, room_id: str, txn_id: str, body: str) -> str:
        self.texts.append({"room_id": room_id, "txn_id": txn_id, "body": body})
        return f"${txn_id}"

    def upload_image(self, *, filename: str, data: bytes, content_type: str) -> str:
        return f"mxc://example/{filename}"

    def send_image(self, *, room_id: str, txn_id: str, body: str, content_uri: str, info: dict[str, Any]) -> str:
        return f"${txn_id}"


def _settings(data_dir: Path | None = None) -> Any:
    settings = load_settings(
        "config.yaml.example",
        environ={
            "RTSP_URL": "camera",
            "RTSP_URL_4K": "camera-4k",
            "RTSP_URL_360P": "camera-360p",
            "MATRIX_ACCESS_TOKEN": "matrix-token",
        },
    )
    if data_dir is None:
        return settings
    return settings.model_copy(
        update={
            "runtime": settings.runtime.model_copy(
                update={"health_file": data_dir / "health.json"}
            )
        }
    )


def _delivery(tmp_path: Path) -> tuple[MatrixOutboxDelivery, LocalOutbox, RecordingMatrixClient]:
    outbox = LocalOutbox(tmp_path / "matrix-outbox.json")
    client = RecordingMatrixClient()
    delivery = MatrixOutboxDelivery(
        client=client,
        room_id="!parking:example",
        data_dir=tmp_path,
        snapshots_dir=tmp_path / "snapshots",
        outbox=outbox,
        logger=StructuredLogger(),
    )
    return delivery, outbox, client


def _candidate(spot_id: str, snapshot_path: Path) -> SpotDetectionCandidate:
    bbox = (350.0, 200.0, 550.0, 330.0) if spot_id == "left_spot" else (1050.0, 210.0, 1280.0, 350.0)
    return SpotDetectionCandidate(
        spot_id=spot_id,
        class_name="car",
        confidence=0.9,
        bbox=bbox,
        bbox_area_px=(bbox[2] - bbox[0]) * (bbox[3] - bbox[1]),
        centroid=((bbox[0] + bbox[2]) / 2, (bbox[1] + bbox[3]) / 2),
        overlap_ratio=1.0,
        source_frame_path=str(snapshot_path),
        source_timestamp="2026-07-30T11:59:59Z",
    )


def _ready_state(*spot_ids: str) -> RuntimeState:
    state_by_spot = RuntimeState.default(SPOT_IDS).state_by_spot
    for spot_id in spot_ids:
        candidate_bbox = (350.0, 200.0, 550.0, 330.0) if spot_id == "left_spot" else (1050.0, 210.0, 1280.0, 350.0)
        state_by_spot[spot_id] = SpotOccupancyState(
            status=OccupancyStatus.EMPTY,
            hit_streak=2,
            last_bbox=candidate_bbox,
            open_event_emitted=True,
        )
    return RuntimeState(state_by_spot=state_by_spot)


def _detection(snapshot_path: Path, *spot_ids: str) -> DetectionFilterResult:
    selected = set(spot_ids)
    return DetectionFilterResult(
        by_spot={
            spot_id: SpotDetectionResult(
                spot_id=spot_id,
                accepted=_candidate(spot_id, snapshot_path) if spot_id in selected else None,
                rejected=[],
            )
            for spot_id in SPOT_IDS
        },
        rejection_counts={},
    )


def _confirm(
    tmp_path: Path,
    runtime_state: RuntimeState,
    delivery: MatrixOutboxDelivery,
    snapshot_path: Path,
    *,
    observed_at: datetime,
    spot_ids: tuple[str, ...] = ("left_spot",),
) -> Any:
    return _update_runtime_state_for_frame(
        settings=_settings(),
        runtime_state=runtime_state,
        detection_result=_detection(snapshot_path, *spot_ids),
        observed_at=observed_at,
        snapshot_path=str(snapshot_path),
        logger=StructuredLogger(),
        matrix_delivery=delivery,
        state_path=tmp_path / "state.json",
        configured_spot_ids=SPOT_IDS,
        owner_vehicle_snapshot_provider=OwnerVehicleRuntimeCache(
            tmp_path / "owner-vehicles.json", logger=StructuredLogger()
        ),
        history_archive=None,
    )


def _pending(event_id: str, spot_id: str, snapshot_path: Path) -> PendingOccupiedAlert:
    return PendingOccupiedAlert(
        spot_id=spot_id,
        event_id=event_id,
        payload={
            "event_type": "occupancy-occupied-event",
            "event_id": event_id,
            "spot_id": spot_id,
            "observed_at": "2026-07-30T12:00:00+00:00",
            "source_timestamp": "2026-07-30T11:59:59Z",
            "occupied_snapshot_path": str(snapshot_path),
        },
    )


def test_existing_schema_v1_state_without_pending_alerts_loads_normally(tmp_path: Path) -> None:
    path = tmp_path / "state.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "spots": {
                    "left_spot": {
                        "status": "occupied",
                        "hit_streak": 3,
                        "miss_streak": 0,
                        "last_bbox": [350, 200, 550, 330],
                        "open_event_emitted": False,
                        "last_status_changed_at": "2026-07-30T12:00:00+00:00",
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    loaded = load_runtime_state(path, SPOT_IDS)

    assert loaded.state_by_spot["left_spot"].status is OccupancyStatus.OCCUPIED
    assert loaded.pending_occupied_alerts == {}


def test_state_save_failure_precedes_enqueue_and_allows_one_later_confirmation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import parking_spot_monitor.runtime_state_update as state_update

    snapshot_path = tmp_path / "latest.jpg"
    Image.new("RGB", (1458, 806), (20, 30, 40)).save(snapshot_path, format="JPEG")
    prior = _ready_state("left_spot")
    state_path = tmp_path / "state.json"
    save_runtime_state(state_path, prior)
    delivery, outbox, client = _delivery(tmp_path)
    real_save = state_update.save_runtime_state
    attempts = 0

    def fail_once(*args: Any, **kwargs: Any) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise PermissionError("state unavailable")
        real_save(*args, **kwargs)

    monkeypatch.setattr(state_update, "save_runtime_state", fail_once)
    failed = _confirm(
        tmp_path,
        prior,
        delivery,
        snapshot_path,
        observed_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
    )

    assert failed.state_save_error is not None
    assert failed.runtime_state == prior
    assert load_runtime_state(state_path, SPOT_IDS) == prior
    assert outbox.list_records() == []

    succeeded = _confirm(
        tmp_path,
        failed.runtime_state,
        delivery,
        snapshot_path,
        observed_at=datetime(2026, 7, 30, 12, 0, 1, tzinfo=timezone.utc),
    )
    records = outbox.list_records()
    event_id = "occupancy-occupied-event:left_spot:2026-07-30T12:00:01+00:00"

    assert succeeded.state_save_error is None
    assert succeeded.runtime_state.pending_occupied_alerts == {}
    assert [record.intent.event_id for record in records] == [event_id]
    assert len(LocalOutbox(outbox.path).list_records()) == 1
    delivery.drain_outbox()
    assert [text["txn_id"] for text in client.texts] == [f"{event_id}:text"]


def test_startup_reconciles_marker_left_by_failed_outbox_persistence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    snapshot_path = tmp_path / "latest.jpg"
    Image.new("RGB", (1458, 806), (20, 30, 40)).save(snapshot_path, format="JPEG")
    delivery, outbox, _client = _delivery(tmp_path)
    real_persist = outbox._persist_records

    def fail_outbox(_records: object) -> None:
        raise OutboxPersistenceError("outbox unavailable")

    monkeypatch.setattr(outbox, "_persist_records", fail_outbox)
    update = _confirm(
        tmp_path,
        _ready_state("left_spot"),
        delivery,
        snapshot_path,
        observed_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
    )
    reloaded = load_runtime_state(tmp_path / "state.json", SPOT_IDS)

    assert update.matrix_errors
    assert reloaded.state_by_spot["left_spot"].status is OccupancyStatus.OCCUPIED
    assert reloaded.pending_occupied_alerts["left_spot"].event_id == LEFT_EVENT_ID
    assert LocalOutbox(outbox.path).list_records() == []

    monkeypatch.setattr(outbox, "_persist_records", real_persist)
    exit_code = run_capture_loop(
        _settings(tmp_path),
        tmp_path,
        logger=StructuredLogger(),
        capture=pytest.fail,  # type: ignore[arg-type]
        overlay=lambda *_args, **_kwargs: None,
        detector_factory=lambda _settings: pytest.fail("detector must not start"),
        matrix_delivery=delivery,
        history_archive=None,
        sleep=lambda _seconds: None,
        max_iterations=0,
    )

    assert exit_code == 0
    occupied_ids = [
        record.intent.event_id
        for record in LocalOutbox(outbox.path).list_records()
        if record.intent.event_id.startswith("occupancy-occupied-event:")
    ]
    assert occupied_ids == [LEFT_EVENT_ID]
    assert load_runtime_state(tmp_path / "state.json", SPOT_IDS).pending_occupied_alerts == {}


def test_clearance_save_failure_reuses_existing_record_and_sends_one_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import parking_spot_monitor.pending_occupied_alerts as pending_alerts

    snapshot_path = tmp_path / "latest.jpg"
    Image.new("RGB", (1458, 806), (20, 30, 40)).save(snapshot_path, format="JPEG")
    delivery, outbox, client = _delivery(tmp_path)

    def fail_clear(*_args: Any, **_kwargs: Any) -> None:
        raise PermissionError("clear unavailable")

    monkeypatch.setattr(pending_alerts, "save_runtime_state", fail_clear)
    update = _confirm(
        tmp_path,
        _ready_state("left_spot"),
        delivery,
        snapshot_path,
        observed_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
    )
    reloaded = load_runtime_state(tmp_path / "state.json", SPOT_IDS)

    assert update.state_save_error is not None
    assert reloaded.pending_occupied_alerts["left_spot"].event_id == LEFT_EVENT_ID
    assert [record.intent.event_id for record in LocalOutbox(outbox.path).list_records()] == [LEFT_EVENT_ID]

    monkeypatch.undo()
    from parking_spot_monitor.pending_occupied_alerts import reconcile_pending_occupied_alerts

    reconciled = reconcile_pending_occupied_alerts(
        reloaded,
        state_path=tmp_path / "state.json",
        matrix_delivery=delivery,
        logger=StructuredLogger(),
    )

    assert reconciled.runtime_state.pending_occupied_alerts == {}
    assert [record.intent.event_id for record in LocalOutbox(outbox.path).list_records()] == [LEFT_EVENT_ID]
    delivery.drain_outbox()
    assert [text["txn_id"] for text in client.texts] == [f"{LEFT_EVENT_ID}:text"]


def test_two_simultaneous_transitions_persist_and_reconcile_distinct_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    snapshot_path = tmp_path / "latest.jpg"
    Image.new("RGB", (1458, 806), (20, 30, 40)).save(snapshot_path, format="JPEG")
    delivery, outbox, _client = _delivery(tmp_path)
    real_persist = outbox._persist_records

    def fail_outbox(_records: object) -> None:
        raise OutboxPersistenceError("outbox unavailable")

    monkeypatch.setattr(outbox, "_persist_records", fail_outbox)
    update = _confirm(
        tmp_path,
        _ready_state(*SPOT_IDS),
        delivery,
        snapshot_path,
        observed_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
        spot_ids=SPOT_IDS,
    )
    reloaded = load_runtime_state(tmp_path / "state.json", SPOT_IDS)

    assert len(update.matrix_errors) == 2
    assert {pending.event_id for pending in reloaded.pending_occupied_alerts.values()} == {LEFT_EVENT_ID, RIGHT_EVENT_ID}

    monkeypatch.setattr(outbox, "_persist_records", real_persist)
    from parking_spot_monitor.pending_occupied_alerts import reconcile_pending_occupied_alerts

    reconciled = reconcile_pending_occupied_alerts(
        reloaded,
        state_path=tmp_path / "state.json",
        matrix_delivery=delivery,
        logger=StructuredLogger(),
    )

    assert reconciled.runtime_state.pending_occupied_alerts == {}
    assert {record.intent.event_id for record in LocalOutbox(outbox.path).list_records()} == {LEFT_EVENT_ID, RIGHT_EVENT_ID}
    assert len(LocalOutbox(outbox.path).list_records()) == 2
