from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest
from PIL import Image

from parking_spot_monitor.openvino_detector import OpenVinoVehicleDetector


class FakeInput:
    shape = [1, 3, 640, 640]


class FakeModel:
    inputs = [FakeInput()]


class FakeCompiledModel:
    def __call__(self, inputs: list[np.ndarray]) -> object:
        assert inputs[0].shape == (1, 3, 640, 640)
        output = np.zeros((1, 84, 2), dtype=np.float32)
        output[0, :4, 0] = (320, 320, 320, 160)
        output[0, 6, 0] = 0.9
        output[0, :4, 1] = (320, 320, 320, 160)
        output[0, 6, 1] = 0.8
        return FakeOpenVinoResult(output)


class FakeOpenVinoResult:
    """Matches OpenVINO's OVDict: iterable keys, array values."""

    def __init__(self, output: np.ndarray) -> None:
        self._output = output

    def __iter__(self) -> object:
        return iter((object(),))

    def values(self) -> object:
        return (self._output,)


class FakeCore:
    def __init__(self) -> None:
        self.devices: list[str] = []

    def read_model(self, path: str) -> FakeModel:
        assert path.endswith("yolov8n.xml")
        return FakeModel()

    def compile_model(self, model: FakeModel, device: str) -> FakeCompiledModel:
        self.devices.append(device)
        return FakeCompiledModel()


def test_direct_openvino_detector_uses_sibling_ir_and_suppresses_overlapping_boxes(tmp_path: Path) -> None:
    model = tmp_path / "yolov8n.pt"
    model.write_bytes(b"weights")
    ir = tmp_path / "yolov8n_openvino_model"
    ir.mkdir()
    (ir / "yolov8n.xml").write_text("IR", encoding="utf-8")
    (ir / "yolov8n.bin").write_bytes(b"weights")
    frame = tmp_path / "frame.jpg"
    Image.new("RGB", (1280, 720)).save(frame)
    core = FakeCore()

    detector = OpenVinoVehicleDetector(str(model), device="intel:gpu", core_factory=lambda: core)

    detections = detector.detect(frame, confidence_threshold=0.35)
    assert detections[0].class_name == "car"
    assert detections[0].confidence == pytest.approx(0.9)
    assert detections[0].bbox == pytest.approx((320.0, 200.0, 960.0, 520.0))
    assert core.devices == ["GPU"]
