"""Lean OpenVINO Runtime implementation of the exported YOLOv8 detector."""

from __future__ import annotations

from collections.abc import Callable
from os import PathLike
from pathlib import Path
import threading
from typing import Any

import numpy as np
from PIL import Image

from parking_spot_monitor.detection import DetectionError, VehicleDetection
from parking_spot_monitor.logging import StructuredLogger, redact_diagnostic_text

_COCO_NAMES = (
    "person", "bicycle", "car", "motorcycle", "airplane", "bus", "train", "truck", "boat",
    "traffic light", "fire hydrant", "stop sign", "parking meter", "bench", "bird", "cat",
    "dog", "horse", "sheep", "cow", "elephant", "bear", "zebra", "giraffe", "backpack",
    "umbrella", "handbag", "tie", "suitcase", "frisbee", "skis", "snowboard", "sports ball",
    "kite", "baseball bat", "baseball glove", "skateboard", "surfboard", "tennis racket",
    "bottle", "wine glass", "cup", "fork", "knife", "spoon", "bowl", "banana", "apple",
    "sandwich", "orange", "broccoli", "carrot", "hot dog", "pizza", "donut", "cake", "chair",
    "couch", "potted plant", "bed", "dining table", "toilet", "tv", "laptop", "mouse",
    "remote", "keyboard", "cell phone", "microwave", "oven", "toaster", "sink",
    "refrigerator", "book", "clock", "vase", "scissors", "teddy bear", "hair drier",
    "toothbrush",
)
_NMS_IOU_THRESHOLD = 0.7


class OpenVinoVehicleDetector:
    """Lazy direct OpenVINO detector with a one-way CPU-device fallback."""

    def __init__(
        self,
        model_path: str,
        *,
        device: str = "GPU",
        inference_image_size: int | None = None,
        core_factory: Callable[[], Any] | None = None,
        logger: StructuredLogger | None = None,
    ) -> None:
        self.model_path = str(model_path)
        self.device = device
        self._requested_device = device
        self._using_cpu_device = _openvino_device(device) == "CPU"
        self.inference_image_size = inference_image_size
        self._core_factory = core_factory
        self._logger = logger
        self._compiled_model: Any | None = None
        self._input_size: tuple[int, int] | None = None
        self._model_lock = threading.RLock()
        self._active_logged = False

    def detect(
        self,
        frame_path: str | PathLike[str],
        *,
        confidence_threshold: float | None = None,
        inference_image_size: int | None = None,
    ) -> list[VehicleDetection]:
        with Image.open(frame_path) as image:
            return self.detect_image(
                image,
                confidence_threshold=confidence_threshold,
                inference_image_size=inference_image_size,
            )

    def detect_image(
        self,
        image: object,
        *,
        confidence_threshold: float | None = None,
        inference_image_size: int | None = None,
    ) -> list[VehicleDetection]:
        threshold = 0.25 if confidence_threshold is None else confidence_threshold
        compiled_model, input_size = self._load_model()
        try:
            prepared, scale, padding = _prepare_image(image, input_size)
            output = _first_output(compiled_model([prepared]))
            detections = _decode_yolov8_output(
                output,
                threshold=threshold,
                scale=scale,
                padding=padding,
                original_size=_image_size(image),
            )
        except DetectionError:
            raise
        except Exception as exc:
            if not self._using_cpu_device and _is_openvino_device_failure(exc):
                self._activate_cpu_fallback(exc)
                return self.detect_image(
                    image,
                    confidence_threshold=confidence_threshold,
                    inference_image_size=inference_image_size,
                )
            raise _error(exc, self.model_path, "predict") from exc
        self._log_active()
        return detections

    def _load_model(self) -> tuple[Any, tuple[int, int]]:
        if self._compiled_model is not None and self._input_size is not None:
            return self._compiled_model, self._input_size
        with self._model_lock:
            if self._compiled_model is None:
                try:
                    core = self._core_factory() if self._core_factory else _openvino_core()
                    model = core.read_model(str(_ir_xml_path(self.model_path)))
                    input_shape = list(model.inputs[0].shape)
                    self._input_size = (int(input_shape[3]), int(input_shape[2]))
                    if self.inference_image_size is not None and self._input_size != (self.inference_image_size, self.inference_image_size):
                        raise ValueError(
                            "detection.inference_image_size must match the OpenVINO IR input dimensions "
                            f"{self._input_size}, got {self.inference_image_size}"
                        )
                    try:
                        self._compiled_model = core.compile_model(model, _openvino_device(self.device))
                    except Exception as exc:
                        if not self._using_cpu_device:
                            self._activate_cpu_fallback(exc)
                            return self._load_model()
                        raise _error(exc, self.model_path, "model_compile") from exc
                except Exception as exc:
                    raise _error(exc, self.model_path, "model_load") from exc
        return self._compiled_model, self._input_size

    def _activate_cpu_fallback(self, error: Exception) -> None:
        with self._model_lock:
            if self._using_cpu_device:
                return
            self._using_cpu_device = True
            self.device = "CPU"
            self._compiled_model = None
            self._input_size = None
        if self._logger:
            self._logger.warning(
                "detector-openvino-fallback",
                error_type=type(error).__name__,
                error_message=redact_diagnostic_text(error),
                requested_device=self._requested_device,
                active_device="CPU",
            )

    def _log_active(self) -> None:
        if self._using_cpu_device or self._active_logged:
            return
        self._active_logged = True
        if self._logger:
            self._logger.info(
                "detector-openvino-active",
                requested_device=self._requested_device,
                active_device=_openvino_device(self.device),
                device=self.device,
            )


def _ir_xml_path(model_path: str) -> Path:
    source = Path(model_path)
    if source.suffix == ".xml":
        xml = source
        binary = source.with_suffix(".bin")
        if not xml.is_file() or not binary.is_file():
            raise FileNotFoundError(f"OpenVINO IR is incomplete: {xml}")
        return xml
    directory = source.with_name(f"{source.stem}_openvino_model")
    xml = directory / f"{source.stem}.xml"
    binary = directory / f"{source.stem}.bin"
    if not xml.is_file() or not binary.is_file():
        raise FileNotFoundError(f"OpenVINO IR is missing beside configured model: {xml}")
    return xml


def _openvino_core() -> Any:
    from openvino import Core

    return Core()


def _openvino_device(device: str) -> str:
    normalized = device.strip().lower()
    if normalized in {"intel:gpu", "gpu", "gpu.0"}:
        return "GPU"
    if normalized in {"cpu", "intel:cpu"}:
        return "CPU"
    return device


def _is_openvino_device_failure(error: Exception) -> bool:
    """Keep invalid IR and decoder faults visible; only fail over device failures."""
    message = str(error).lower()
    return any(token in message for token in ("gpu", "device", "driver", "ze_", "opencl"))


def _image_size(image: object) -> tuple[int, int]:
    size = getattr(image, "size", None)
    if not isinstance(size, tuple) or len(size) != 2:
        raise ValueError("detector image must expose a width and height")
    return int(size[0]), int(size[1])


def _prepare_image(image: object, target_size: tuple[int, int]) -> tuple[np.ndarray, float, tuple[int, int]]:
    if not isinstance(image, Image.Image):
        raise ValueError("detector image must be a Pillow image")
    original_width, original_height = image.size
    target_width, target_height = target_size
    scale = min(target_width / original_width, target_height / original_height)
    resized = image.convert("RGB").resize((round(original_width * scale), round(original_height * scale)), Image.Resampling.BILINEAR)
    padding = ((target_width - resized.width) // 2, (target_height - resized.height) // 2)
    canvas = Image.new("RGB", target_size, (114, 114, 114))
    canvas.paste(resized, padding)
    array = np.asarray(canvas, dtype=np.float32).transpose(2, 0, 1)[None] / 255.0
    return np.ascontiguousarray(array), scale, padding


def _first_output(result: Any) -> np.ndarray:
    values = result.values() if hasattr(result, "values") else result
    output = next(iter(values))
    return np.asarray(output)


def _decode_yolov8_output(
    output: np.ndarray,
    *,
    threshold: float,
    scale: float,
    padding: tuple[int, int],
    original_size: tuple[int, int],
) -> list[VehicleDetection]:
    predictions = output[0].T if output.ndim == 3 and output.shape[1] == 84 else output
    class_scores = predictions[:, 4:]
    class_ids = class_scores.argmax(axis=1)
    confidences = class_scores[np.arange(len(predictions)), class_ids]
    selected_indices = np.flatnonzero(confidences >= threshold)
    selected_predictions = predictions[selected_indices, :4]
    selected_confidences = confidences[selected_indices]
    selected_class_ids = class_ids[selected_indices]
    boxes = _deletterbox_boxes(selected_predictions, scale=scale, padding=padding, original_size=original_size)
    candidates = [
        (float(confidence), int(class_id), tuple(float(value) for value in box))
        for confidence, class_id, box in zip(selected_confidences, selected_class_ids, boxes, strict=True)
    ]
    selected: list[tuple[float, int, tuple[float, float, float, float]]] = []
    for candidate in sorted(candidates, reverse=True):
        if all(_iou(candidate[2], existing[2]) < _NMS_IOU_THRESHOLD for existing in selected):
            selected.append(candidate)
    return [
        VehicleDetection(
            class_name=_COCO_NAMES[class_id] if class_id < len(_COCO_NAMES) else f"unknown_{class_id}",
            confidence=confidence,
            bbox=box,
        )
        for confidence, class_id, box in selected
    ]


def _deletterbox_boxes(
    xywh: np.ndarray,
    *,
    scale: float,
    padding: tuple[int, int],
    original_size: tuple[int, int],
) -> np.ndarray:
    x, y, width, height = xywh.T
    boxes = np.column_stack((
        (x - width / 2 - padding[0]) / scale,
        (y - height / 2 - padding[1]) / scale,
        (x + width / 2 - padding[0]) / scale,
        (y + height / 2 - padding[1]) / scale,
    ))
    maximum = np.array((original_size[0], original_size[1], original_size[0], original_size[1]), dtype=np.float32)
    return np.clip(boxes, 0.0, maximum)


def _clip_box(box: tuple[float, float, float, float], size: tuple[int, int]) -> tuple[float, float, float, float]:
    width, height = size
    x1, y1, x2, y2 = box
    return max(0.0, x1), max(0.0, y1), min(float(width), x2), min(float(height), y2)


def _iou(first: tuple[float, float, float, float], second: tuple[float, float, float, float]) -> float:
    left, top = max(first[0], second[0]), max(first[1], second[1])
    right, bottom = min(first[2], second[2]), min(first[3], second[3])
    intersection = max(0.0, right - left) * max(0.0, bottom - top)
    first_area = max(0.0, first[2] - first[0]) * max(0.0, first[3] - first[1])
    second_area = max(0.0, second[2] - second[0]) * max(0.0, second[3] - second[1])
    union = first_area + second_area - intersection
    return intersection / union if union else 0.0


def _error(exc: Exception, model_path: str, phase: str) -> DetectionError:
    return DetectionError(str(exc) or type(exc).__name__, model_path=model_path, phase=phase, error_type=type(exc).__name__)
