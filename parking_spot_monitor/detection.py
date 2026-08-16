from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
import hashlib
import logging
import math
from os import PathLike
from pathlib import Path
import shutil
import tempfile
import threading
from typing import Any, Iterable, Mapping, Protocol, Sequence, runtime_checkable

from parking_spot_monitor.geometry import (
    PolygonInput,
    bbox_area,
    bbox_centroid,
    bbox_polygon_overlap_ratio,
    point_in_polygon,
)
from parking_spot_monitor.logging import StructuredLogger, redact_diagnostic_text

BBoxTuple = tuple[float, float, float, float]

_LOGGER = logging.getLogger(__name__)
OPENVINO_CACHE_ROOT = Path("/tmp/parking-spot-monitor/openvino")


class DetectionError(RuntimeError):
    """Safe detector diagnostic without traceback or secret-bearing payloads."""

    def __init__(
        self,
        message: str,
        *,
        model_path: str,
        phase: str,
        error_type: str,
        frame_path: str | None = None,
    ) -> None:
        sanitized_message = _sanitize_error_message(message)
        super().__init__(sanitized_message)
        self.model_path = _sanitize_error_message(model_path)
        self.frame_path = _sanitize_error_message(frame_path) if frame_path is not None else None
        self.phase = phase
        self.error_type = error_type
        self.message = sanitized_message

    def __str__(self) -> str:
        parts = [
            f"phase={self.phase}",
            f"model_path={self.model_path}",
        ]
        if self.frame_path is not None:
            parts.append(f"frame_path={self.frame_path}")
        parts.extend([f"error_type={self.error_type}", f"message={self.message}"])
        return "detection error (" + ", ".join(parts) + ")"

    def diagnostics(self) -> dict[str, str]:
        """Return structured fields that are safe for JSON-line logs."""

        diagnostic = {
            "phase": self.phase,
            "model_path": self.model_path,
            "error_type": self.error_type,
            "message": self.message,
        }
        if self.frame_path is not None:
            diagnostic["frame_path"] = self.frame_path
        return diagnostic


class RejectionReason(StrEnum):
    """Stable reason codes for detector diagnostics."""

    CLASS_NOT_ALLOWED = "class_not_allowed"
    CONFIDENCE_TOO_LOW = "confidence_too_low"
    AREA_TOO_SMALL = "area_too_small"
    CENTROID_OUTSIDE = "centroid_outside"
    OVERLAP_TOO_LOW = "overlap_too_low"


@dataclass(frozen=True)
class DetectionCropRegion:
    """Pixel rectangle used for optional spot-level detector inference."""

    left: int
    top: int
    right: int
    bottom: int
    spot_id: str | None = None


@dataclass(frozen=True)
class VehicleDetection:
    """Detector-neutral vehicle bbox emitted by a model adapter."""

    class_name: str
    confidence: float
    bbox: Sequence[float]

    def __post_init__(self) -> None:
        normalized_bbox = _normalize_bbox(self.bbox)
        normalized_confidence = float(self.confidence)
        if not math.isfinite(normalized_confidence) or not 0 <= normalized_confidence <= 1:
            raise ValueError("confidence must be finite and between 0 and 1")
        object.__setattr__(self, "bbox", normalized_bbox)
        object.__setattr__(self, "confidence", normalized_confidence)


@dataclass(frozen=True)
class SpotDetectionCandidate:
    """A detection accepted for a configured parking spot."""

    spot_id: str
    class_name: str
    confidence: float
    bbox: BBoxTuple
    bbox_area_px: float
    centroid: tuple[float, float]
    overlap_ratio: float
    source_frame_path: str | None = None
    source_timestamp: Any | None = None


@dataclass(frozen=True)
class RejectedDetection:
    """A detection rejected for one spot with a machine-readable reason."""

    spot_id: str
    detection: VehicleDetection
    reason: RejectionReason
    bbox_area_px: float | None = None
    centroid: tuple[float, float] | None = None
    overlap_ratio: float | None = None


@dataclass(frozen=True)
class SpotDetectionResult:
    """Accepted and rejected detections for one spot."""

    spot_id: str
    accepted: SpotDetectionCandidate | None
    rejected: list[RejectedDetection]


@dataclass(frozen=True)
class DetectionFilterResult:
    """Pure filtering output ready for later structured runtime logging."""

    by_spot: dict[str, SpotDetectionResult]
    rejection_counts: dict[RejectionReason, int]
    coordinate_scale: tuple[float, float] = (1.0, 1.0)


@dataclass(frozen=True)
class _EvaluatedCandidate:
    candidate: SpotDetectionCandidate
    detection: VehicleDetection


@runtime_checkable
class InMemoryDetector(Protocol):
    """Detector that can consume an already-decoded image without filesystem I/O."""

    def detect_image(
        self,
        image: object,
        *,
        confidence_threshold: float | None = None,
        inference_image_size: int | None = None,
    ) -> list[VehicleDetection]: ...


class UltralyticsVehicleDetector:
    """Lazy Ultralytics YOLO adapter that emits detector-neutral vehicles."""

    def __init__(
        self,
        model_path: str,
        *,
        backend: str = "cpu",
        device: str = "cpu",
        inference_image_size: int | None = None,
        yolo_class: Callable[[str], Any] | None = None,
        logger: StructuredLogger | None = None,
    ) -> None:
        self.model_path = str(model_path)
        self.backend = backend
        self.device = device
        self.inference_image_size = inference_image_size
        self._yolo_class = yolo_class
        self._model: Any | None = None
        self._model_lock = threading.Lock()
        self._uses_cpu_fallback = False
        self._openvino_active_logged = False
        self._logger = logger

    def detect(
        self,
        frame_path: str | PathLike[str],
        *,
        confidence_threshold: float | None = None,
        inference_image_size: int | None = None,
    ) -> list[VehicleDetection]:
        """Run one model prediction and normalize all result batches."""

        safe_frame_path = str(frame_path)
        return self._predict(
            safe_frame_path,
            confidence_threshold=confidence_threshold,
            inference_image_size=inference_image_size,
            frame_label=safe_frame_path,
        )

    def detect_image(
        self,
        image: object,
        *,
        confidence_threshold: float | None = None,
        inference_image_size: int | None = None,
    ) -> list[VehicleDetection]:
        """Run one model prediction directly against an in-memory image."""

        return self._predict(
            image,
            confidence_threshold=confidence_threshold,
            inference_image_size=inference_image_size,
            frame_label="<in-memory-image>",
        )

    def _predict(
        self,
        source: object,
        *,
        confidence_threshold: float | None,
        inference_image_size: int | None,
        frame_label: str,
    ) -> list[VehicleDetection]:
        predict_kwargs: dict[str, Any] = {"source": source, "verbose": False}
        if confidence_threshold is not None:
            predict_kwargs["conf"] = confidence_threshold
        if inference_image_size is not None:
            predict_kwargs["imgsz"] = inference_image_size

        if self.backend == "openvino":
            predict_kwargs["device"] = self.device
        elif self._uses_cpu_fallback:
            predict_kwargs["device"] = "cpu"

        try:
            results = self._load_model().predict(**predict_kwargs)
        except DetectionError:
            raise
        except Exception as exc:
            if self.backend == "openvino":
                results = self._fallback_to_cpu_and_predict(exc, predict_kwargs=predict_kwargs, frame_path=frame_label)
            else:
                raise _detection_error_from_exception(
                    exc,
                    model_path=self.model_path,
                    phase="predict",
                    frame_path=frame_label,
                ) from exc

        self._log_openvino_active()
        try:
            return _normalize_ultralytics_results(results)
        except DetectionError:
            raise
        except Exception as exc:
            raise _detection_error_from_exception(
                exc,
                model_path=self.model_path,
                phase="predict",
                frame_path=frame_label,
            ) from exc

    def _load_model(self) -> Any:
        model = self._model
        if model is not None:
            return model
        with self._model_lock:
            model = self._model
            if model is not None:
                return model
            try:
                yolo = self._yolo_class if self._yolo_class is not None else _load_ultralytics_yolo()
                self._yolo_class = yolo
                model = self._load_openvino_model(yolo) if self.backend == "openvino" else yolo(self.model_path)
            except DetectionError:
                raise
            except Exception as exc:
                raise _detection_error_from_exception(
                    exc,
                    model_path=self.model_path,
                    phase="model_load",
                ) from exc
            self._model = model
            return model

    def _load_openvino_model(self, yolo: Callable[[str], Any]) -> Any:
        source_model = yolo(self.model_path)
        source_model_path = _resolved_model_path(source_model, self.model_path)
        cache_path = _openvino_cache_path(source_model_path, self.inference_image_size)
        if not _has_openvino_ir(cache_path, source_model_path.stem):
            if cache_path.exists():
                _remove_openvino_cache(cache_path)
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix="parking-spot-monitor-openvino-") as staging_directory:
                staged_model_path = Path(staging_directory) / source_model_path.name
                shutil.copy2(source_model_path, staged_model_path)
                staged_model = yolo(str(staged_model_path))
                export_kwargs: dict[str, Any] = {"format": "openvino"}
                if self.inference_image_size is not None:
                    export_kwargs["imgsz"] = self.inference_image_size
                staged_model.export(**export_kwargs)
                emitted_directory = staged_model_path.with_name(f"{staged_model_path.stem}_openvino_model")
                if not _has_openvino_ir(emitted_directory, staged_model_path.stem):
                    raise FileNotFoundError(
                        f"OpenVINO export did not emit {staged_model_path.stem}.xml and {staged_model_path.stem}.bin"
                    )
                shutil.copytree(emitted_directory, cache_path)
        return yolo(str(cache_path))

    def _fallback_to_cpu_and_predict(self, error: Exception, *, predict_kwargs: dict[str, Any], frame_path: str) -> Any:
        self._activate_cpu_fallback(error, phase="predict", frame_path=frame_path)
        try:
            return self._model.predict(**{**predict_kwargs, "device": "cpu"})
        except Exception as exc:
            raise _detection_error_from_exception(
                exc, model_path=self.model_path, phase="predict", frame_path=frame_path
            ) from exc

    def _activate_cpu_fallback(self, error: Exception, *, phase: str, frame_path: str | None = None) -> None:
        try:
            yolo = self._yolo_class if self._yolo_class is not None else _load_ultralytics_yolo()
            cpu_model = yolo(self.model_path)
        except Exception as exc:
            raise _detection_error_from_exception(
                exc, model_path=self.model_path, phase=phase, frame_path=frame_path
            ) from exc
        self._model = cpu_model
        self.backend = "cpu"
        self._uses_cpu_fallback = True
        fields = {
            "error_type": type(error).__name__, "error_message": redact_diagnostic_text(error),
            "requested_backend": "openvino", "active_backend": "cpu",
        }
        if self._logger is not None:
            self._logger.warning("detector-openvino-fallback", **fields)
        else:
            _LOGGER.warning("detector-openvino-fallback", extra={"event": "detector-openvino-fallback", **fields})

    def _log_openvino_active(self) -> None:
        if self.backend != "openvino" or self._openvino_active_logged:
            return
        self._openvino_active_logged = True
        fields = {"requested_backend": "openvino", "active_backend": "openvino", "device": self.device}
        if self._logger is not None:
            self._logger.info("detector-openvino-active", **fields)
        else:
            _LOGGER.info("detector-openvino-active", extra={"event": "detector-openvino-active", **fields})


def _openvino_cache_path(source_model_path: Path, inference_image_size: int | None = None) -> Path:
    resolved_path = source_model_path.resolve(strict=False)
    try:
        source_hash = hashlib.sha256()
        with resolved_path.open("rb") as source_file:
            for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
                source_hash.update(chunk)
        identity = f"{resolved_path}:{source_hash.hexdigest()}:imgsz={inference_image_size}"
    except OSError:
        identity = f"{resolved_path}:missing:imgsz={inference_image_size}"
    identity_hash = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    return OPENVINO_CACHE_ROOT / f"{source_model_path.stem}-{identity_hash}_openvino_model"


def _resolved_model_path(model: Any, configured_model_path: str) -> Path:
    checkpoint_path = getattr(model, "ckpt_path", None)
    if checkpoint_path:
        return Path(str(checkpoint_path))
    loaded_model = getattr(model, "model", None)
    return Path(str(getattr(loaded_model, "pt_path", None) or configured_model_path))


def _has_openvino_ir(model_directory: Path, model_stem: str) -> bool:
    return (model_directory / f"{model_stem}.xml").is_file() and (model_directory / f"{model_stem}.bin").is_file()


def _remove_openvino_cache(cache_path: Path) -> None:
    if cache_path.is_dir():
        shutil.rmtree(cache_path)
    else:
        cache_path.unlink()


def translate_crop_detection(detection: VehicleDetection, *, offset_x: int, offset_y: int) -> VehicleDetection:
    """Translate a crop-relative detector bbox back into full-frame coordinates."""

    x_min, y_min, x_max, y_max = detection.bbox
    return VehicleDetection(
        class_name=detection.class_name,
        confidence=detection.confidence,
        bbox=(x_min + offset_x, y_min + offset_y, x_max + offset_x, y_max + offset_y),
    )


def crop_region_for_polygon(
    polygon: PolygonInput,
    *,
    frame_size: tuple[int, int],
    margin_px: int,
    spot_id: str | None = None,
) -> DetectionCropRegion:
    """Return a clamped crop rectangle around a configured spot polygon."""

    if margin_px < 0:
        raise ValueError("margin_px must be non-negative")
    width, height = frame_size
    if width <= 0 or height <= 0:
        raise ValueError("frame_size must contain positive dimensions")
    points = [(float(x), float(y)) for x, y in polygon]
    if not points:
        raise ValueError("polygon must contain at least one point")
    left = max(0, int(math.floor(min(x for x, _ in points) - margin_px)))
    top = max(0, int(math.floor(min(y for _, y in points) - margin_px)))
    right = min(width, int(math.ceil(max(x for x, _ in points) + margin_px)))
    bottom = min(height, int(math.ceil(max(y for _, y in points) + margin_px)))
    if right <= left or bottom <= top:
        raise ValueError("crop region must have positive area")
    return DetectionCropRegion(left=left, top=top, right=right, bottom=bottom, spot_id=spot_id)


def filter_spot_detections(
    detections: Iterable[VehicleDetection],
    *,
    spots: Mapping[str, PolygonInput],
    allowed_classes: Iterable[str],
    confidence_threshold: float,
    min_bbox_area_px: float,
    min_polygon_overlap_ratio: float,
    source_frame_path: str | None = None,
    source_timestamp: Any | None = None,
) -> DetectionFilterResult:
    """Filter detector-neutral bboxes into deterministic per-spot candidates.

    This function is intentionally pure: it performs no image/model I/O and emits
    no logs. Callers can log the returned accepted candidates and aggregate
    rejection counts without per-detection log spam.
    """

    allowed_class_set = set(allowed_classes)
    _validate_thresholds(
        confidence_threshold=confidence_threshold,
        min_bbox_area_px=min_bbox_area_px,
        min_polygon_overlap_ratio=min_polygon_overlap_ratio,
    )

    by_spot: dict[str, SpotDetectionResult] = {}
    rejection_counter: Counter[RejectionReason] = Counter()
    normalized_detections = list(detections)
    spot_bounds = {spot_id: _polygon_bbox(polygon) for spot_id, polygon in spots.items()}

    for spot_id, polygon in spots.items():
        candidates: list[_EvaluatedCandidate] = []
        rejected: list[RejectedDetection] = []
        spot_bbox = spot_bounds[spot_id]

        for vehicle in normalized_detections:
            if vehicle.class_name not in allowed_class_set:
                rejected_detection = _basic_rejection(vehicle, spot_id=spot_id, reason=RejectionReason.CLASS_NOT_ALLOWED)
                rejected.append(rejected_detection)
                rejection_counter[rejected_detection.reason] += 1
                continue
            membership_bbox = _lower_half_bbox(vehicle.bbox)
            if not _bboxes_intersect(membership_bbox, spot_bbox):
                area = bbox_area(vehicle.bbox)
                rejected_detection = RejectedDetection(
                    spot_id=spot_id,
                    detection=vehicle,
                    reason=RejectionReason.CENTROID_OUTSIDE,
                    bbox_area_px=area,
                    centroid=bbox_centroid(membership_bbox),
                    overlap_ratio=0.0,
                )
                rejected.append(rejected_detection)
                rejection_counter[rejected_detection.reason] += 1
                continue
            candidate_or_rejection = _evaluate_detection_for_spot(
                vehicle,
                spot_id=spot_id,
                polygon=polygon,
                allowed_classes=allowed_class_set,
                confidence_threshold=confidence_threshold,
                min_bbox_area_px=min_bbox_area_px,
                min_polygon_overlap_ratio=min_polygon_overlap_ratio,
                source_frame_path=source_frame_path,
                source_timestamp=source_timestamp,
            )
            if isinstance(candidate_or_rejection, RejectedDetection):
                rejected.append(candidate_or_rejection)
                rejection_counter[candidate_or_rejection.reason] += 1
            else:
                candidates.append(candidate_or_rejection)

        accepted: SpotDetectionCandidate | None = None
        if candidates:
            selected = min(candidates, key=_candidate_sort_key)
            accepted = selected.candidate

        by_spot[spot_id] = SpotDetectionResult(spot_id=spot_id, accepted=accepted, rejected=rejected)

    return DetectionFilterResult(by_spot=by_spot, rejection_counts=dict(rejection_counter))


def _basic_rejection(detection: VehicleDetection, *, spot_id: str, reason: RejectionReason) -> RejectedDetection:
    area = bbox_area(detection.bbox)
    membership_bbox = _lower_half_bbox(detection.bbox)
    return RejectedDetection(
        spot_id=spot_id,
        detection=detection,
        reason=reason,
        bbox_area_px=area,
        centroid=bbox_centroid(membership_bbox),
        overlap_ratio=0.0,
    )


def _polygon_bbox(polygon: PolygonInput) -> BBoxTuple:
    points = [_point_xy(point) for point in polygon]
    return (min(x for x, _ in points), min(y for _, y in points), max(x for x, _ in points), max(y for _, y in points))


def _point_xy(point: Any) -> tuple[float, float]:
    if hasattr(point, "x") and hasattr(point, "y"):
        return (float(point.x), float(point.y))
    return (float(point[0]), float(point[1]))


def _bboxes_intersect(first: Sequence[float], second: Sequence[float]) -> bool:
    first_x_min, first_y_min, first_x_max, first_y_max = (float(value) for value in first)
    second_x_min, second_y_min, second_x_max, second_y_max = (float(value) for value in second)
    return first_x_min <= second_x_max and first_x_max >= second_x_min and first_y_min <= second_y_max and first_y_max >= second_y_min


def _evaluate_detection_for_spot(
    detection: VehicleDetection,
    *,
    spot_id: str,
    polygon: PolygonInput,
    allowed_classes: set[str],
    confidence_threshold: float,
    min_bbox_area_px: float,
    min_polygon_overlap_ratio: float,
    source_frame_path: str | None = None,
    source_timestamp: Any | None = None,
) -> _EvaluatedCandidate | RejectedDetection:
    area = bbox_area(detection.bbox)
    membership_bbox = _lower_half_bbox(detection.bbox)
    centroid = bbox_centroid(membership_bbox)

    centroid_inside = point_in_polygon(centroid, polygon)
    overlap_ratio = bbox_polygon_overlap_ratio(membership_bbox, polygon) if centroid_inside else 0.0

    if area < min_bbox_area_px:
        return RejectedDetection(
            spot_id=spot_id,
            detection=detection,
            reason=RejectionReason.AREA_TOO_SMALL,
            bbox_area_px=area,
            centroid=centroid,
            overlap_ratio=overlap_ratio,
        )
    if detection.confidence < confidence_threshold:
        return RejectedDetection(
            spot_id=spot_id,
            detection=detection,
            reason=RejectionReason.CONFIDENCE_TOO_LOW,
            bbox_area_px=area,
            centroid=centroid,
            overlap_ratio=overlap_ratio,
        )
    if not centroid_inside:
        return RejectedDetection(spot_id=spot_id, detection=detection, reason=RejectionReason.CENTROID_OUTSIDE, bbox_area_px=area, centroid=centroid)

    if overlap_ratio < min_polygon_overlap_ratio:
        return RejectedDetection(
            spot_id=spot_id,
            detection=detection,
            reason=RejectionReason.OVERLAP_TOO_LOW,
            bbox_area_px=area,
            centroid=centroid,
            overlap_ratio=overlap_ratio,
        )

    candidate = SpotDetectionCandidate(
        spot_id=spot_id,
        class_name=detection.class_name,
        confidence=detection.confidence,
        bbox=detection.bbox,
        bbox_area_px=area,
        centroid=centroid,
        overlap_ratio=overlap_ratio,
        source_frame_path=source_frame_path,
        source_timestamp=source_timestamp,
    )
    return _EvaluatedCandidate(candidate=candidate, detection=detection)


def _lower_half_bbox(bbox: BBoxTuple) -> BBoxTuple:
    x_min, y_min, x_max, y_max = bbox
    return (x_min, y_min + ((y_max - y_min) / 2.0), x_max, y_max)


def _load_ultralytics_yolo() -> Callable[[str], Any]:
    from ultralytics import YOLO

    return YOLO


def _normalize_ultralytics_results(results: Any) -> list[VehicleDetection]:
    detections: list[VehicleDetection] = []
    for result in _as_result_batches(results):
        boxes = getattr(result, "boxes", None)
        if boxes is None:
            continue
        xyxy = _plain_sequence(getattr(boxes, "xyxy"))
        conf = _plain_sequence(getattr(boxes, "conf"))
        cls = _plain_sequence(getattr(boxes, "cls"))
        names = getattr(result, "names", {})
        if not (len(xyxy) == len(conf) == len(cls)):
            raise ValueError("YOLO boxes xyxy/conf/cls lengths do not match")
        for bbox, confidence, class_id in zip(xyxy, conf, cls, strict=True):
            detections.append(
                VehicleDetection(
                    class_name=_class_name_for_id(names, class_id),
                    confidence=float(_scalar_value(confidence)),
                    bbox=tuple(float(_scalar_value(value)) for value in _plain_sequence(bbox)),
                )
            )
    return detections


def _as_result_batches(results: Any) -> list[Any]:
    if results is None:
        return []
    if isinstance(results, (list, tuple)):
        return list(results)
    return [results]


def _plain_sequence(value: Any) -> Any:
    value = _tensor_to_plain(value)
    if isinstance(value, tuple):
        return list(value)
    return value


def _tensor_to_plain(value: Any) -> Any:
    for method in ("detach", "cpu", "numpy"):
        if hasattr(value, method):
            value = getattr(value, method)()
    if hasattr(value, "tolist"):
        value = value.tolist()
    return value


def _scalar_value(value: Any) -> Any:
    value = _tensor_to_plain(value)
    if hasattr(value, "item"):
        return value.item()
    return value


def _class_name_for_id(names: Any, class_id: Any) -> str:
    numeric_class_id = int(float(_scalar_value(class_id)))
    if isinstance(names, Mapping):
        name = names.get(numeric_class_id, names.get(str(numeric_class_id)))
    elif isinstance(names, Sequence) and not isinstance(names, (str, bytes)):
        name = names[numeric_class_id] if 0 <= numeric_class_id < len(names) else None
    else:
        name = None
    return str(name) if name is not None else f"unknown_{numeric_class_id}"


def _detection_error_from_exception(
    exc: Exception,
    *,
    model_path: str,
    phase: str,
    frame_path: str | None = None,
) -> DetectionError:
    return DetectionError(
        str(exc) or exc.__class__.__name__,
        model_path=model_path,
        frame_path=frame_path,
        phase=phase,
        error_type=exc.__class__.__name__,
    )


def _sanitize_error_message(message: str | None) -> str:
    return redact_diagnostic_text(message)[:500]


def _candidate_sort_key(evaluated: _EvaluatedCandidate) -> tuple[float, float, BBoxTuple, str]:
    candidate = evaluated.candidate
    return (-candidate.confidence, -candidate.overlap_ratio, candidate.bbox, candidate.class_name)


def _normalize_bbox(bbox: Sequence[float]) -> BBoxTuple:
    # Reuse geometry validation so malformed detector output fails safely before
    # it can become an accepted candidate.
    bbox_area(bbox)
    return (float(bbox[0]), float(bbox[1]), float(bbox[2]), float(bbox[3]))


def _validate_thresholds(
    *,
    confidence_threshold: float,
    min_bbox_area_px: float,
    min_polygon_overlap_ratio: float,
) -> None:
    if not 0 <= confidence_threshold <= 1:
        raise ValueError("confidence_threshold must be between 0 and 1")
    if min_bbox_area_px <= 0:
        raise ValueError("min_bbox_area_px must be greater than 0")
    if not 0 <= min_polygon_overlap_ratio <= 1:
        raise ValueError("min_polygon_overlap_ratio must be between 0 and 1")
