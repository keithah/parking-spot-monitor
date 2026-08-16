from __future__ import annotations

import builtins
from io import StringIO
import json
import math
from pathlib import Path
from unittest.mock import patch

import pytest
from PIL import Image
from pydantic import ValidationError

from parking_spot_monitor.config import DetectionConfig
from parking_spot_monitor.detection import (
    DetectionError,
    RejectionReason,
    UltralyticsVehicleDetector,
    VehicleDetection,
    filter_spot_detections,
)
from parking_spot_monitor.logging import StructuredLogger


LEFT_SPOT = [(0, 0), (100, 0), (100, 100), (0, 100)]
RIGHT_SPOT = [(200, 0), (300, 0), (300, 100), (200, 100)]
SPOTS = {"left_spot": LEFT_SPOT, "right_spot": RIGHT_SPOT}
CONFIGURED_SPOTS = {
    "left_spot": [(300, 180), (650, 215), (690, 285), (420, 360), (260, 300)],
    "right_spot": [(1010, 215), (1395, 170), (1395, 355), (1040, 370), (960, 250)],
}
LIVE_FRAME_SCALE_X = 1458 / 640
LIVE_FRAME_SCALE_Y = 806 / 360
LIVE_CONFIGURED_SPOTS = {
    spot_id: [(x / LIVE_FRAME_SCALE_X, y / LIVE_FRAME_SCALE_Y) for x, y in polygon]
    for spot_id, polygon in CONFIGURED_SPOTS.items()
}


def detection(
    bbox: tuple[float, float, float, float],
    *,
    confidence: float = 0.9,
    class_name: str = "car",
) -> VehicleDetection:
    return VehicleDetection(class_name=class_name, confidence=confidence, bbox=bbox)




def test_translate_crop_detection_to_full_frame_coordinates() -> None:
    from parking_spot_monitor.detection import translate_crop_detection

    translated = translate_crop_detection(
        VehicleDetection(class_name="car", confidence=0.81, bbox=(10, 20, 110, 220)),
        offset_x=900,
        offset_y=140,
    )

    assert translated == VehicleDetection(class_name="car", confidence=0.81, bbox=(910, 160, 1010, 360))


def test_crop_region_for_polygon_clamps_margin_to_frame_bounds() -> None:
    from parking_spot_monitor.detection import crop_region_for_polygon

    region = crop_region_for_polygon(
        [(5, 10), (40, 5), (45, 35), (12, 50)],
        frame_size=(100, 80),
        margin_px=12,
    )

    assert region.spot_id is None
    assert (region.left, region.top, region.right, region.bottom) == (0, 0, 57, 62)

def test_filter_spot_detections_accepts_left_and_right_candidates() -> None:
    result = filter_spot_detections(
        [detection((10, 10, 90, 90)), detection((210, 10, 290, 90), confidence=0.8)],
        spots=SPOTS,
        allowed_classes={"car", "truck"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.5,
    )

    assert result.by_spot["left_spot"].accepted is not None
    assert result.by_spot["left_spot"].accepted.class_name == "car"
    assert result.by_spot["left_spot"].accepted.overlap_ratio == pytest.approx(1.0)
    assert result.by_spot["right_spot"].accepted is not None
    assert result.rejection_counts == {RejectionReason.CENTROID_OUTSIDE: 2}


def test_filter_spot_detections_selects_best_candidate_without_sorting_all_candidates() -> None:
    with patch("parking_spot_monitor.detection.sorted", side_effect=AssertionError("full sort should not be used"), create=True):
        result = filter_spot_detections(
            [
                detection((10, 10, 90, 90), confidence=0.80),
                detection((15, 15, 85, 85), confidence=0.95),
            ],
            spots={"left_spot": LEFT_SPOT},
            allowed_classes={"car"},
            confidence_threshold=0.35,
            min_bbox_area_px=100,
            min_polygon_overlap_ratio=0.5,
        )

    assert result.by_spot["left_spot"].accepted is not None
    assert result.by_spot["left_spot"].accepted.confidence == pytest.approx(0.95)


def test_filter_spot_detections_rejects_driveway_bbox_by_centroid() -> None:
    result = filter_spot_detections(
        [detection((90, 120, 220, 220))],
        spots=SPOTS,
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.1,
    )

    assert result.by_spot["left_spot"].accepted is None
    assert result.by_spot["right_spot"].accepted is None
    assert result.rejection_counts == {RejectionReason.CENTROID_OUTSIDE: 2}


def test_filter_spot_detections_uses_lower_half_for_spot_membership() -> None:
    curb_half = {"curb_spot": [(0, 50), (100, 50), (100, 100), (0, 100)]}

    result = filter_spot_detections(
        [
            detection((10, 0, 90, 80), confidence=0.91),
            detection((10, 0, 90, 60), confidence=0.92),
        ],
        spots=curb_half,
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.2,
    )

    accepted = result.by_spot["curb_spot"].accepted
    assert accepted is not None
    assert accepted.bbox == (10.0, 0.0, 90.0, 80.0)
    assert accepted.centroid == (50.0, 60.0)
    assert accepted.overlap_ratio == pytest.approx(0.75)
    assert [rejection.reason for rejection in result.by_spot["curb_spot"].rejected] == [RejectionReason.CENTROID_OUTSIDE]


def test_filter_spot_detections_rejects_s03_driveway_bbox_for_configured_spots() -> None:
    result = filter_spot_detections(
        [detection((260, 330, 940, 806))],
        spots=CONFIGURED_SPOTS,
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=1200,
        min_polygon_overlap_ratio=0.2,
    )

    assert result.by_spot["left_spot"].accepted is None
    assert result.by_spot["right_spot"].accepted is None
    assert result.rejection_counts == {RejectionReason.CENTROID_OUTSIDE: 2}


@pytest.mark.parametrize("confidence", [math.nan, math.inf, -math.inf, -0.01, 1.01])
def test_vehicle_detection_rejects_non_finite_or_out_of_range_confidence(confidence: float) -> None:
    with pytest.raises(ValueError, match="confidence"):
        detection((10, 10, 90, 90), confidence=confidence)


def test_filter_spot_detections_propagates_source_frame_metadata_to_candidate() -> None:
    result = filter_spot_detections(
        [detection((10, 10, 90, 90))],
        spots={"left_spot": LEFT_SPOT},
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.5,
        source_frame_path="/data/latest.jpg",
        source_timestamp="2025-01-01T00:00:00Z",
    )

    candidate = result.by_spot["left_spot"].accepted
    assert candidate is not None
    assert candidate.source_frame_path == "/data/latest.jpg"
    assert candidate.source_timestamp == "2025-01-01T00:00:00Z"


@pytest.mark.parametrize(
    "vehicle,expected_reason",
    [
        (detection((10, 10, 90, 90), class_name="person"), RejectionReason.CLASS_NOT_ALLOWED),
        (detection((10, 10, 90, 90), confidence=0.34), RejectionReason.CONFIDENCE_TOO_LOW),
        (detection((10, 10, 15, 15)), RejectionReason.AREA_TOO_SMALL),
        (detection((110, 10, 190, 90)), RejectionReason.CENTROID_OUTSIDE),
        (detection((-75, 10, 75, 90)), RejectionReason.OVERLAP_TOO_LOW),
    ],
)
def test_filter_spot_detections_reports_each_rejection_reason(
    vehicle: VehicleDetection,
    expected_reason: RejectionReason,
) -> None:
    result = filter_spot_detections(
        [vehicle],
        spots={"left_spot": LEFT_SPOT},
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.75,
    )

    assert result.by_spot["left_spot"].accepted is None
    assert [rejection.reason for rejection in result.by_spot["left_spot"].rejected] == [expected_reason]
    assert result.rejection_counts == {expected_reason: 1}


def test_filter_spot_detections_selects_deterministically_by_confidence_overlap_and_stable_ordering() -> None:
    result = filter_spot_detections(
        [
            detection((10, 10, 90, 90), confidence=0.8, class_name="truck"),
            detection((20, 20, 80, 80), confidence=0.9, class_name="truck"),
            detection((10, 10, 90, 90), confidence=0.9, class_name="car"),
            detection((10, 10, 80, 80), confidence=0.9, class_name="car"),
        ],
        spots={"left_spot": LEFT_SPOT},
        allowed_classes={"car", "truck"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.1,
    )

    assert result.by_spot["left_spot"].accepted is not None
    assert result.by_spot["left_spot"].accepted.class_name == "car"
    assert result.by_spot["left_spot"].accepted.bbox == (10.0, 10.0, 80.0, 80.0)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"confidence_threshold": -0.1},
        {"confidence_threshold": 1.1},
        {"min_bbox_area_px": 0},
        {"min_polygon_overlap_ratio": -0.1},
        {"min_polygon_overlap_ratio": 1.1},
    ],
)
def test_detection_config_rejects_invalid_thresholds(kwargs: dict[str, float]) -> None:
    values = {
        "model": "yolov8n.pt",
        "confidence_threshold": 0.35,
        "vehicle_classes": ["car"],
        "min_bbox_area_px": 500,
        "min_polygon_overlap_ratio": 0.25,
        "inference_image_size": 1280,
    }
    values.update(kwargs)

    with pytest.raises(ValidationError):
        DetectionConfig.model_validate(values)


def test_detection_config_defaults_to_openvino_gpu() -> None:
    config = DetectionConfig.model_validate(
        {
            "model": "yolov8n.pt", "confidence_threshold": 0.35, "vehicle_classes": ["car"],
            "min_bbox_area_px": 500, "min_polygon_overlap_ratio": 0.25,
        }
    )

    assert config.openvino_device == "GPU"


@pytest.mark.parametrize("bbox", [(0, 0, 10), (10, 0, 0, 10)])
def test_vehicle_detection_rejects_invalid_bbox_shape_or_order(bbox: tuple[int, ...]) -> None:
    with pytest.raises(ValueError, match="bbox"):
        VehicleDetection(class_name="car", confidence=0.9, bbox=bbox)  # type: ignore[arg-type]


def test_filter_spot_detections_accepts_boundary_thresholds_and_empty_input() -> None:
    empty = filter_spot_detections(
        [],
        spots={"left_spot": LEFT_SPOT},
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=100,
        min_polygon_overlap_ratio=0.5,
    )
    assert empty.by_spot["left_spot"].accepted is None
    assert empty.by_spot["left_spot"].rejected == []

    boundary = filter_spot_detections(
        [detection((-50, 0, 50, 100), confidence=0.35)],
        spots={"left_spot": LEFT_SPOT},
        allowed_classes={"car"},
        confidence_threshold=0.35,
        min_bbox_area_px=10000,
        min_polygon_overlap_ratio=0.5,
    )
    assert boundary.by_spot["left_spot"].accepted is not None
    assert boundary.by_spot["left_spot"].accepted.overlap_ratio == pytest.approx(0.5)


class FakeBoxes:
    def __init__(self, xyxy: object, conf: object, cls: object) -> None:
        self.xyxy = xyxy
        self.conf = conf
        self.cls = cls


class FakeResult:
    def __init__(self, *, boxes: FakeBoxes | None, names: object) -> None:
        self.boxes = boxes
        self.names = names


class FakeYOLO:
    constructed_with: list[str] = []
    instances: list["FakeYOLO"] = []
    next_results: list[FakeResult] = []
    export_calls: list[dict[str, object]] = []

    def __init__(self, model_path: str) -> None:
        self.constructed_with.append(model_path)
        self.instances.append(self)
        self.predict_calls: list[dict[str, object]] = []
        self.results = list(self.next_results)

    def predict(self, **kwargs: object) -> list[FakeResult]:
        self.predict_calls.append(kwargs)
        return self.results

    def export(self, *, format: str, imgsz: int | None = None) -> None:
        assert format == "openvino"
        self.export_calls.append({"format": format, "imgsz": imgsz})
        model_path = Path(self.constructed_with[-1])
        emitted = model_path.with_name(f"{model_path.stem}_openvino_model")
        emitted.mkdir()
        (emitted / f"{model_path.stem}.xml").write_text("IR", encoding="utf-8")
        (emitted / f"{model_path.stem}.bin").write_bytes(b"weights")


@pytest.fixture(autouse=True)
def reset_fake_yolo() -> None:
    FakeYOLO.constructed_with = []
    FakeYOLO.instances = []
    FakeYOLO.next_results = []
    FakeYOLO.export_calls = []


def test_ultralytics_detector_defers_backend_construction_until_first_prediction(tmp_path: Path) -> None:
    detector = UltralyticsVehicleDetector("lazy.pt", yolo_class=FakeYOLO)

    assert FakeYOLO.constructed_with == []
    detector.detect(tmp_path / "frame.jpg")
    assert FakeYOLO.constructed_with == ["lazy.pt"]
    assert len(FakeYOLO.instances) == 1


def test_openvino_detector_stages_read_only_model_caches_ir_and_logs_active_after_prediction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from parking_spot_monitor import detection as detection_module

    model_path = tmp_path / "yolov8n.pt"
    model_path.write_bytes(b"source model")
    model_path.chmod(0o444)
    cache_root = tmp_path / "cache"
    monkeypatch.setattr(detection_module, "OPENVINO_CACHE_ROOT", cache_root)
    stream = StringIO()
    detector = UltralyticsVehicleDetector(
        str(model_path), backend="openvino", device="GPU?token=top-secret", yolo_class=FakeYOLO,
        logger=StructuredLogger(stream=stream),
    )

    detector.detect(tmp_path / "frame.jpg")
    detector.detect(tmp_path / "next.jpg")

    emitted = list(cache_root.glob("*_openvino_model"))
    assert len(emitted) == 1
    assert (emitted[0] / "yolov8n.xml").is_file()
    assert (emitted[0] / "yolov8n.bin").is_file()
    assert FakeYOLO.constructed_with[0] == str(model_path)
    assert FakeYOLO.constructed_with[1] != str(model_path)
    assert FakeYOLO.constructed_with[2] == str(emitted[0])
    assert FakeYOLO.instances[-1].predict_calls == [
        {"source": str(tmp_path / "frame.jpg"), "verbose": False, "device": "GPU?token=top-secret"},
        {"source": str(tmp_path / "next.jpg"), "verbose": False, "device": "GPU?token=top-secret"},
    ]
    assert [json.loads(line) for line in stream.getvalue().splitlines()] == [{
        "event": "detector-openvino-active", "level": "INFO", "requested_backend": "openvino",
        "active_backend": "openvino", "device": "GPU?token=<redacted>",
    }]


def test_openvino_detector_exports_configured_inference_image_size_and_keys_cache_by_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from parking_spot_monitor import detection as detection_module

    model_path = tmp_path / "yolov8n.pt"
    model_path.write_bytes(b"source model")
    monkeypatch.setattr(detection_module, "OPENVINO_CACHE_ROOT", tmp_path / "cache")
    detector = UltralyticsVehicleDetector(
        str(model_path), backend="openvino", device="GPU", inference_image_size=1280, yolo_class=FakeYOLO
    )

    detector.detect(tmp_path / "frame.jpg", inference_image_size=1280)

    assert len(list((tmp_path / "cache").glob("*_openvino_model"))) == 1
    assert FakeYOLO.export_calls == [{"format": "openvino", "imgsz": 1280}]
    assert detection_module._openvino_cache_path(model_path, 640) != detection_module._openvino_cache_path(model_path, 1280)


def test_openvino_prediction_failure_falls_back_to_cpu_with_structured_warning(tmp_path: Path) -> None:
    class GpuFailingYOLO(FakeYOLO):
        def predict(self, **kwargs: object) -> list[FakeResult]:
            self.predict_calls.append(kwargs)
            if self.constructed_with[-1].endswith("_openvino_model"):
                raise RuntimeError("token=top-secret GPU unavailable")
            return self.results

    model_path = tmp_path / "yolov8n.pt"
    model_path.write_bytes(b"source model")
    stream = StringIO()
    detector = UltralyticsVehicleDetector(
        str(model_path), backend="openvino", device="GPU", yolo_class=GpuFailingYOLO,
        logger=StructuredLogger(stream=stream),
    )

    assert detector.detect(tmp_path / "frame.jpg") == []
    assert detector.backend == "cpu"
    assert json.loads(stream.getvalue()) == {
        "event": "detector-openvino-fallback", "level": "WARNING", "error_type": "RuntimeError",
        "error_message": "token=<redacted> GPU unavailable", "requested_backend": "openvino", "active_backend": "cpu",
    }


def test_ultralytics_detector_retries_backend_construction_after_failure(tmp_path: Path) -> None:
    attempts = 0

    class FailsOnceYOLO(FakeYOLO):
        def __init__(self, model_path: str) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RuntimeError("first load failed")
            super().__init__(model_path)

    detector = UltralyticsVehicleDetector("retry.pt", yolo_class=FailsOnceYOLO)

    with pytest.raises(DetectionError) as exc_info:
        detector.detect(tmp_path / "first.jpg")
    assert exc_info.value.diagnostics()["phase"] == "model_load"
    assert detector.detect(tmp_path / "second.jpg") == []
    assert attempts == 2


class FakeTensor:
    def __init__(self, value: object) -> None:
        self.value = value

    def detach(self) -> "FakeTensor":
        return self

    def cpu(self) -> "FakeTensor":
        return self

    def numpy(self) -> "FakeTensor":
        return self

    def tolist(self) -> object:
        return self.value


def test_ultralytics_detector_forwards_configured_inference_image_size(tmp_path) -> None:
    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=FakeYOLO)

    detector.detect(tmp_path / "frame.jpg", confidence_threshold=0.35, inference_image_size=1280)

    assert FakeYOLO.instances[-1].predict_calls == [
        {"source": str(tmp_path / "frame.jpg"), "conf": 0.35, "imgsz": 1280, "verbose": False}
    ]


def test_ultralytics_detector_accepts_in_memory_image() -> None:
    FakeYOLO.next_results = [
        FakeResult(
            boxes=FakeBoxes(xyxy=[[1, 2, 11, 22]], conf=[0.91], cls=[2]),
            names={2: "car"},
        )
    ]
    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=FakeYOLO)
    image = Image.new("RGB", (32, 24))

    detections = detector.detect_image(image, confidence_threshold=0.2, inference_image_size=320)

    assert detections == [VehicleDetection(class_name="car", confidence=0.91, bbox=(1, 2, 11, 22))]
    assert FakeYOLO.instances[-1].predict_calls == [
        {"source": image, "verbose": False, "conf": 0.2, "imgsz": 320}
    ]


def test_ultralytics_detector_normalizes_fake_results_and_forwards_confidence(tmp_path) -> None:
    FakeYOLO.next_results = [
        FakeResult(
            boxes=FakeBoxes(
                xyxy=FakeTensor([[1, 2, 11, 22], [30.5, 40.5, 70.5, 90.5]]),
                conf=FakeTensor([0.91, 0.42]),
                cls=FakeTensor([2, 7]),
            ),
            names={2: "car", 7: "truck"},
        )
    ]
    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=FakeYOLO)

    detections = detector.detect(tmp_path / "frame.jpg", confidence_threshold=0.35)

    assert detections == [
        VehicleDetection(class_name="car", confidence=0.91, bbox=(1, 2, 11, 22)),
        VehicleDetection(class_name="truck", confidence=0.42, bbox=(30.5, 40.5, 70.5, 90.5)),
    ]
    assert FakeYOLO.instances[-1].predict_calls == [
        {"source": str(tmp_path / "frame.jpg"), "conf": 0.35, "verbose": False}
    ]
    assert FakeYOLO.constructed_with == ["yolov8n.pt"]


def test_ultralytics_detector_supports_empty_and_multiple_result_batches(tmp_path) -> None:
    FakeYOLO.next_results = [
        FakeResult(boxes=None, names={}),
        FakeResult(boxes=FakeBoxes(xyxy=[], conf=[], cls=[]), names={}),
        FakeResult(boxes=FakeBoxes(xyxy=[[1, 1, 5, 5]], conf=[0.6], cls=[0]), names=["car"]),
        FakeResult(boxes=FakeBoxes(xyxy=[[10, 10, 20, 20]], conf=[0.7], cls=[1]), names={"1": "truck"}),
    ]
    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=FakeYOLO)

    assert detector.detect(tmp_path / "frame.jpg") == [
        VehicleDetection(class_name="car", confidence=0.6, bbox=(1, 1, 5, 5)),
        VehicleDetection(class_name="truck", confidence=0.7, bbox=(10, 10, 20, 20)),
    ]
    assert FakeYOLO.instances[-1].predict_calls == [{"source": str(tmp_path / "frame.jpg"), "verbose": False}]


def test_ultralytics_detector_uses_stable_unknown_class_name(tmp_path) -> None:
    FakeYOLO.next_results = [
        FakeResult(boxes=FakeBoxes(xyxy=[[1, 1, 5, 5]], conf=[0.6], cls=[99]), names={})
    ]
    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=FakeYOLO)

    assert detector.detect(tmp_path / "frame.jpg") == [
        VehicleDetection(class_name="unknown_99", confidence=0.6, bbox=(1, 1, 5, 5))
    ]


@pytest.mark.parametrize(
    "boxes",
    [
        object(),
        FakeBoxes(xyxy=[[1, 1, 5, 5]], conf=[0.6], cls=[]),
        FakeBoxes(xyxy=[[1, 1, 5, 5]], conf=["not-a-number"], cls=[0]),
        FakeBoxes(xyxy=[[1, 1, "wide", 5]], conf=[0.6], cls=[0]),
    ],
)
def test_ultralytics_detector_raises_safe_error_for_malformed_results(tmp_path, boxes: object) -> None:
    FakeYOLO.next_results = [FakeResult(boxes=boxes, names={0: "car"})]
    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=FakeYOLO)

    with pytest.raises(DetectionError) as exc_info:
        detector.detect(tmp_path / "frame.jpg")

    diagnostic = exc_info.value.diagnostics()
    assert diagnostic["phase"] == "predict"
    assert diagnostic["model_path"] == "yolov8n.pt"
    assert diagnostic["frame_path"] == str(tmp_path / "frame.jpg")
    assert "Traceback" not in str(exc_info.value)


def test_ultralytics_detector_raises_safe_error_for_import_failure(monkeypatch) -> None:
    real_import = builtins.__import__

    def fake_import(name: str, *args: object, **kwargs: object) -> object:
        if name == "ultralytics":
            raise ImportError("cannot load rtsp://user:pass@camera token=abc Traceback noisy")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)

    detector = UltralyticsVehicleDetector("yolov8n.pt")
    with pytest.raises(DetectionError) as exc_info:
        detector.detect(Path("frame.jpg"))

    diagnostic = exc_info.value.diagnostics()
    assert diagnostic == {
        "phase": "model_load",
        "model_path": "yolov8n.pt",
        "error_type": "ImportError",
        "message": "cannot load rtsp://<redacted> token=<redacted> noisy",
    }
    assert "user:pass" not in str(exc_info.value)
    assert "abc" not in str(exc_info.value)
    assert "Traceback" not in str(exc_info.value)


def test_ultralytics_detector_raises_safe_error_for_construction_failure() -> None:
    class FailingYOLO:
        def __init__(self, model_path: str) -> None:
            raise RuntimeError(f"bad model {model_path}")

    detector = UltralyticsVehicleDetector("bad.pt", yolo_class=FailingYOLO)
    with pytest.raises(DetectionError) as exc_info:
        detector.detect(Path("frame.jpg"))

    assert exc_info.value.diagnostics() == {
        "phase": "model_load",
        "model_path": "bad.pt",
        "error_type": "RuntimeError",
        "message": "bad model bad.pt",
    }


def test_ultralytics_detector_raises_safe_error_for_prediction_failure(tmp_path) -> None:
    class PredictFailYOLO:
        def __init__(self, model_path: str) -> None:
            self.model_path = model_path

        def predict(self, **kwargs: object) -> list[FakeResult]:
            raise RuntimeError("predict failed access_token=secret")

    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=PredictFailYOLO)

    with pytest.raises(DetectionError) as exc_info:
        detector.detect(tmp_path / "frame.jpg")

    assert exc_info.value.diagnostics() == {
        "phase": "predict",
        "model_path": "yolov8n.pt",
        "frame_path": str(tmp_path / "frame.jpg"),
        "error_type": "RuntimeError",
        "message": "predict failed access_token=<redacted>",
    }


def test_ultralytics_in_memory_prediction_failure_uses_stable_safe_frame_label() -> None:
    class PredictFailYOLO:
        def __init__(self, model_path: str) -> None:
            self.model_path = model_path

        def predict(self, **kwargs: object) -> list[FakeResult]:
            raise RuntimeError("in-memory predict failed token=secret")

    detector = UltralyticsVehicleDetector("yolov8n.pt", yolo_class=PredictFailYOLO)
    image = Image.new("RGB", (2, 2), (17, 23, 31))

    with pytest.raises(DetectionError) as exc_info:
        detector.detect_image(image)

    assert exc_info.value.diagnostics() == {
        "phase": "predict",
        "model_path": "yolov8n.pt",
        "frame_path": "<in-memory-image>",
        "error_type": "RuntimeError",
        "message": "in-memory predict failed token=<redacted>",
    }
    assert repr(image) not in str(exc_info.value)


def test_detection_error_redacts_secret_bearing_model_and_frame_paths() -> None:
    exc = DetectionError(
        "failed",
        model_path="rtsp://user:pass@camera/model.pt?access_token=model-secret",
        frame_path="/data/latest.jpg?matrix_token=frame-secret",
        phase="predict",
        error_type="RuntimeError",
    )

    diagnostic = exc.diagnostics()
    rendered = str(exc)
    assert diagnostic["model_path"] == "rtsp://<redacted>"
    assert diagnostic["frame_path"] == "/data/latest.jpg?matrix_token=<redacted>"
    assert "user:pass" not in rendered
    assert "model-secret" not in rendered
    assert "frame-secret" not in rendered
