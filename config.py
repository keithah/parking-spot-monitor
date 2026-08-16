from __future__ import annotations

import os
import re
from dataclasses import dataclass
from os import PathLike
from pathlib import Path, PurePosixPath
from typing import Any, Literal, Mapping, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, SecretStr, ValidationError, field_validator, model_validator

from parking_spot_monitor.errors import ConfigError

MAX_CAPTURE_DIMENSION = 7_680
MAX_CAPTURE_PIXELS = 33_177_600


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


def sanitize_stream_profile_name(profile_name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "-", profile_name).strip("-._")


class ResolvedSecret(StrictModel):
    """Secret resolved from an environment variable with redacted serialization."""

    env_var: str
    _value: SecretStr = PrivateAttr()

    def __init__(self, *, env_var: str, value: str) -> None:
        super().__init__(env_var=env_var)
        self._value = SecretStr(value)

    @property
    def value(self) -> str:
        return self._value.get_secret_value()

    def __repr__(self) -> str:
        return f"ResolvedSecret(env_var={self.env_var!r}, value='**********')"

    def sanitized_summary(self) -> dict[str, str | bool]:
        return {"env_var": self.env_var, "present": bool(self.value), "value": "**********"}


class Point(StrictModel):
    x: int
    y: int

    @model_validator(mode="before")
    @classmethod
    def from_pair(cls, value: Any) -> Any:
        if isinstance(value, (list, tuple)) and len(value) == 2:
            return {"x": value[0], "y": value[1]}
        return value


class SpotConfig(StrictModel):
    name: str
    polygon: list[Point]

    @field_validator("polygon")
    @classmethod
    def polygon_has_area(cls, value: list[Point]) -> list[Point]:
        if len(value) < 3:
            raise ValueError("polygon must contain at least 3 points")
        return value


class SpotsConfig(StrictModel):
    left_spot: SpotConfig
    right_spot: SpotConfig


def _validate_stream_geometry(width: int, height: int) -> None:
    if (
        width > MAX_CAPTURE_DIMENSION
        or height > MAX_CAPTURE_DIMENSION
        or width * height > MAX_CAPTURE_PIXELS
    ):
        raise ValueError("stream geometry exceeds the 8K resource ceiling")


class CaptureGeometryConfig(StrictModel):
    frame_width: int = Field(gt=0)
    frame_height: int = Field(gt=0)

    @model_validator(mode="after")
    def capture_geometry_must_fit_resource_budget(self) -> Self:
        _validate_stream_geometry(self.frame_width, self.frame_height)
        return self


class StreamProfileConfig(CaptureGeometryConfig):
    rtsp_url: ResolvedSecret


@dataclass(frozen=True)
class ResolvedStreamProfile:
    name: str
    rtsp_url: ResolvedSecret
    frame_width: int
    frame_height: int


class StreamConfig(CaptureGeometryConfig):
    rtsp_url: ResolvedSecret
    capture_timeout_seconds: float = Field(default=15, gt=0, allow_inf_nan=False)
    reconnect_seconds: int = Field(default=5, gt=0)
    reconnect_max_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)
    reconnect_jitter_ratio: float = Field(default=0.2, ge=0, le=1, allow_inf_nan=False)
    profiles: dict[str, StreamProfileConfig] = Field(default_factory=dict)
    escalation_profile: str | None = None
    escalation_min_confidence: float = Field(default=0.75, ge=0, le=1)
    escalation_verification_seconds: float = Field(default=600, ge=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def reconnect_maximum_must_cover_initial_delay(self) -> Self:
        if self.reconnect_max_seconds < self.reconnect_seconds:
            raise ValueError(
                "stream.reconnect_max_seconds must be greater than or equal to stream.reconnect_seconds"
            )
        return self

    @model_validator(mode="after")
    def profile_capture_filenames_must_be_unique(self) -> Self:
        profile_by_filename: dict[str, str] = {}
        for profile_name in self.profiles:
            sanitized_name = sanitize_stream_profile_name(profile_name)
            if not sanitized_name:
                raise ValueError(f"stream profile name {profile_name!r} must contain a filename-safe character")
            existing_profile = profile_by_filename.get(sanitized_name)
            if existing_profile is not None:
                raise ValueError(
                    f"stream profile names {existing_profile!r} and {profile_name!r} resolve to the same capture filename"
                )
            profile_by_filename[sanitized_name] = profile_name
        return self

    @model_validator(mode="after")
    def escalation_profile_must_resolve(self) -> Self:
        if self.escalation_profile is None:
            return self
        if self.escalation_profile == "primary" or self.escalation_profile not in self.profiles:
            raise ValueError("stream.escalation_profile must reference a configured non-primary stream profile")
        return self

    @property
    def primary_profile(self) -> ResolvedStreamProfile:
        return ResolvedStreamProfile(
            name="primary",
            rtsp_url=self.rtsp_url,
            frame_width=self.frame_width,
            frame_height=self.frame_height,
        )

    def profile(self, name: str | None) -> ResolvedStreamProfile:
        profile_name = name or "primary"
        if profile_name == "primary":
            return self.primary_profile
        profile = self.profiles[profile_name]
        return ResolvedStreamProfile(
            name=profile_name,
            rtsp_url=profile.rtsp_url,
            frame_width=profile.frame_width,
            frame_height=profile.frame_height,
        )


class DetectionConfig(StrictModel):
    model: str = Field(min_length=1)
    openvino_device: str = Field(default="GPU", min_length=1)
    confidence_threshold: float = Field(ge=0, le=1)
    inference_image_size: int | None = Field(default=None, gt=0)
    spot_crop_inference: bool = False
    spot_crop_margin_px: int = Field(default=48, ge=0)
    open_suppression_min_confidence: float = Field(default=0.1, ge=0, le=1)
    open_suppression_classes: list[str] = Field(default_factory=lambda: ["car", "truck", "bus", "suitcase", "umbrella"])
    vehicle_classes: list[str] = Field(default_factory=list)
    min_bbox_area_px: float = Field(gt=0)
    min_polygon_overlap_ratio: float = Field(ge=0, le=1)

    @field_validator("model")
    @classmethod
    def model_must_be_local_without_traversal(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("detection.model must not be empty or whitespace only")
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", value):
            raise ValueError("detection.model must be a local model name or mounted file path, not a URL")
        path = PurePosixPath(value)
        if ".." in path.parts:
            raise ValueError("detection.model must not contain path traversal")
        return value


def validate_model_path(model: str) -> None:
    """Fail early for the explicit OpenVINO IR runtime artifact."""
    path = Path(model)
    is_explicit = "/" in model or "\\" in model or re.match(r"^[A-Za-z]:", model) is not None
    if is_explicit and not path.is_file():
        raise ConfigError(
            "configured model file does not exist",
            path=model,
            phase="model",
            fields=("detection.model",),
        )
    if path.suffix == ".xml" and not path.with_suffix(".bin").is_file():
        raise ConfigError(
            "configured OpenVINO IR binary does not exist",
            path=str(path.with_suffix(".bin")),
            phase="model",
            fields=("detection.model",),
        )


class OccupancyConfig(StrictModel):
    iou_threshold: float = Field(ge=0, le=1)
    confirm_frames: int = Field(gt=0)
    release_frames: int = Field(default=3, gt=0)


class MatrixConfig(StrictModel):
    homeserver: str
    room_id: str
    access_token: ResolvedSecret
    user_id: str | None = None
    command_prefix: str = Field(default="!parking", min_length=1, max_length=32)
    command_authorized_senders: list[str] = Field(default_factory=list)
    command_poll_interval_seconds: float = Field(
        default=60, ge=0, allow_inf_nan=False
    )
    command_failure_cooldown_seconds: float = Field(
        default=60, gt=0, allow_inf_nan=False
    )
    command_failure_max_cooldown_seconds: float = Field(
        default=900, gt=0, allow_inf_nan=False
    )
    command_request_timeout_seconds: float = Field(default=2, gt=0, allow_inf_nan=False)
    command_retry_attempts: int = Field(default=1, gt=0)
    timeout_seconds: float = Field(default=10, gt=0, allow_inf_nan=False)
    retry_attempts: int = Field(default=3, gt=0)
    retry_backoff_seconds: float = Field(default=1, ge=0, allow_inf_nan=False)
    retry_jitter_ratio: float = Field(default=0.2, ge=0, le=1, allow_inf_nan=False)
    outbox_retry_interval_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)
    outbox_retry_max_seconds: float = Field(default=900, gt=0, allow_inf_nan=False)
    unauthorized_reply_cooldown_seconds: float = Field(default=300, ge=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def command_failure_maximum_must_cover_initial_cooldown(self) -> Self:
        if (
            self.command_failure_max_cooldown_seconds
            < self.command_failure_cooldown_seconds
        ):
            raise ValueError(
                "matrix.command_failure_max_cooldown_seconds must be greater than "
                "or equal to matrix.command_failure_cooldown_seconds"
            )
        if self.outbox_retry_max_seconds < self.outbox_retry_interval_seconds:
            raise ValueError(
                "matrix.outbox_retry_max_seconds must be greater than or equal to "
                "matrix.outbox_retry_interval_seconds"
            )
        return self


WEEKDAYS = {"monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"}
TIME_PATTERN = re.compile(r"^(?:[01]\d|2[0-3]):[0-5]\d$")


class QuietWindowConfig(StrictModel):
    name: str
    timezone: str
    recurrence: Literal["monthly_weekday"]
    weekdays: list[str]
    ordinals: list[int]
    start: str
    end: str
    reminder_minutes_before: int | None = Field(default=None, gt=0)

    @field_validator("timezone")
    @classmethod
    def timezone_must_exist(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError("timezone must be a valid IANA timezone") from exc
        return value

    @field_validator("weekdays")
    @classmethod
    def weekdays_must_be_known_and_non_empty(cls, value: list[str]) -> list[str]:
        if not value:
            raise ValueError("weekdays must contain at least one weekday")
        invalid = [weekday for weekday in value if weekday not in WEEKDAYS]
        if invalid:
            raise ValueError("weekdays must use lowercase weekday names")
        return value

    @field_validator("ordinals")
    @classmethod
    def ordinals_must_be_supported_and_non_empty(cls, value: list[int]) -> list[int]:
        if not value:
            raise ValueError("ordinals must contain at least one month ordinal")
        invalid = [ordinal for ordinal in value if ordinal < 1 or ordinal > 5]
        if invalid:
            raise ValueError("ordinals must be between 1 and 5")
        return value

    @field_validator("start", "end")
    @classmethod
    def times_must_be_hhmm(cls, value: str) -> str:
        if not TIME_PATTERN.match(value):
            raise ValueError("time must use HH:MM 24-hour format")
        return value

    @model_validator(mode="after")
    def end_must_be_after_start(self) -> Self:
        if _minutes_since_midnight(self.end) <= _minutes_since_midnight(self.start):
            raise ValueError("end must be after start for daytime quiet windows")
        return self


class StorageConfig(StrictModel):
    data_dir: Path
    snapshots_dir: Path | None = None
    snapshot_retention_count: int = Field(default=50, gt=0)


class RuntimeConfig(StrictModel):
    health_file: Path
    log_level: str = "INFO"
    startup_timeout_seconds: int = Field(default=30, gt=0)
    frame_interval_seconds: float = Field(default=30, gt=0, allow_inf_nan=False)
    occupied_frame_interval_seconds: float = Field(default=30, gt=0, allow_inf_nan=False)
    adaptive_polling_enabled: bool = True
    stable_frame_interval_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)
    stable_settle_frames: int = Field(default=3, gt=0)
    debug_overlay_interval_seconds: float = Field(default=60, ge=0, allow_inf_nan=False)
    log_summary_interval_seconds: float = Field(default=900, gt=0, allow_inf_nan=False)
    decision_memory_checkpoint_interval_seconds: float = Field(default=300, gt=0, allow_inf_nan=False)
    decision_memory_checkpoint_max_pending_records: int = Field(default=50, gt=0)

    @model_validator(mode="before")
    @classmethod
    def resolve_omitted_runtime_intervals(cls, value: Any) -> Any:
        if not isinstance(value, Mapping):
            return value
        resolved = dict(value)
        try:
            active_interval = float(resolved.get("frame_interval_seconds", 30))
        except (TypeError, ValueError):
            return value
        resolved.setdefault("occupied_frame_interval_seconds", active_interval)
        resolved.setdefault("stable_frame_interval_seconds", max(60.0, active_interval))
        return resolved

    @model_validator(mode="after")
    def stable_interval_not_faster_than_active(self) -> Self:
        if self.stable_frame_interval_seconds < self.frame_interval_seconds:
            raise ValueError("stable_frame_interval_seconds must be greater than or equal to frame_interval_seconds")
        return self


class RuntimeSettings(StrictModel):
    stream: StreamConfig
    spots: SpotsConfig
    detection: DetectionConfig
    occupancy: OccupancyConfig
    matrix: MatrixConfig
    quiet_windows: list[QuietWindowConfig] = Field(default_factory=list)
    storage: StorageConfig
    runtime: RuntimeConfig

    @model_validator(mode="after")
    def validate_polygon_bounds(self) -> Self:
        width = self.stream.frame_width
        height = self.stream.frame_height
        errors: list[str] = []
        for spot_name, spot in (
            ("spots.left_spot.polygon", self.spots.left_spot),
            ("spots.right_spot.polygon", self.spots.right_spot),
        ):
            for index, point in enumerate(spot.polygon):
                if not (0 <= point.x <= width and 0 <= point.y <= height):
                    errors.append(f"{spot_name}.{index}")
        if errors:
            raise ValueError("polygon points out of frame bounds: " + ",".join(errors))
        return self

    def sanitized_summary(self) -> dict[str, Any]:
        return {
            "stream": {
                "rtsp_url": self.stream.rtsp_url.sanitized_summary(),
                "frame_width": self.stream.frame_width,
                "frame_height": self.stream.frame_height,
                "capture_timeout_seconds": self.stream.capture_timeout_seconds,
                "reconnect_seconds": self.stream.reconnect_seconds,
                "reconnect_max_seconds": self.stream.reconnect_max_seconds,
                "reconnect_jitter_ratio": self.stream.reconnect_jitter_ratio,
                "escalation_profile": self.stream.escalation_profile,
                "escalation_min_confidence": self.stream.escalation_min_confidence,
                "escalation_verification_seconds": self.stream.escalation_verification_seconds,
                "profiles": {
                    name: {
                        "rtsp_url": profile.rtsp_url.sanitized_summary(),
                        "frame_width": profile.frame_width,
                        "frame_height": profile.frame_height,
                    }
                    for name, profile in self.stream.profiles.items()
                },
            },
            "spots": {
                "left_spot": {"name": self.spots.left_spot.name, "points": len(self.spots.left_spot.polygon)},
                "right_spot": {"name": self.spots.right_spot.name, "points": len(self.spots.right_spot.polygon)},
            },
            "detection": {
                "model": self.detection.model,
                "confidence_threshold": self.detection.confidence_threshold,
                "inference_image_size": self.detection.inference_image_size,
                "spot_crop_inference": self.detection.spot_crop_inference,
                "spot_crop_margin_px": self.detection.spot_crop_margin_px,
                "open_suppression_min_confidence": self.detection.open_suppression_min_confidence,
                "open_suppression_classes": list(self.detection.open_suppression_classes),
                "vehicle_classes": list(self.detection.vehicle_classes),
                "min_bbox_area_px": self.detection.min_bbox_area_px,
                "min_polygon_overlap_ratio": self.detection.min_polygon_overlap_ratio,
            },
            "occupancy": {
                "iou_threshold": self.occupancy.iou_threshold,
                "confirm_frames": self.occupancy.confirm_frames,
                "release_frames": self.occupancy.release_frames,
            },
            "matrix": {
                "homeserver": self.matrix.homeserver,
                "room_id": self.matrix.room_id,
                "matrix_token": {
                    "env_var": "Matrix token env key",
                    "present": bool(self.matrix.access_token.value),
                    "value": "**********",
                },
                "user_id": self.matrix.user_id,
                "command_prefix": self.matrix.command_prefix,
                "command_authorized_senders_count": len(self.matrix.command_authorized_senders),
                "command_poll_interval_seconds": self.matrix.command_poll_interval_seconds,
                "command_failure_cooldown_seconds": self.matrix.command_failure_cooldown_seconds,
                "command_failure_max_cooldown_seconds": self.matrix.command_failure_max_cooldown_seconds,
                "command_request_timeout_seconds": self.matrix.command_request_timeout_seconds,
                "command_retry_attempts": self.matrix.command_retry_attempts,
                "timeout_seconds": self.matrix.timeout_seconds,
                "retry_attempts": self.matrix.retry_attempts,
                "retry_backoff_seconds": self.matrix.retry_backoff_seconds,
                "retry_jitter_ratio": self.matrix.retry_jitter_ratio,
                "outbox_retry_interval_seconds": self.matrix.outbox_retry_interval_seconds,
                "outbox_retry_max_seconds": self.matrix.outbox_retry_max_seconds,
                "unauthorized_reply_cooldown_seconds": self.matrix.unauthorized_reply_cooldown_seconds,
            },
            "quiet_windows": [window.model_dump() for window in self.quiet_windows],
            "storage": {
                "data_dir": str(self.storage.data_dir),
                "snapshots_dir": str(self.storage.snapshots_dir) if self.storage.snapshots_dir else None,
                "snapshot_retention_count": self.storage.snapshot_retention_count,
            },
            "runtime": {
                "health_file": str(self.runtime.health_file),
                "log_level": self.runtime.log_level,
                "startup_timeout_seconds": self.runtime.startup_timeout_seconds,
                "frame_interval_seconds": self.runtime.frame_interval_seconds,
                "occupied_frame_interval_seconds": self.runtime.occupied_frame_interval_seconds,
                "adaptive_polling_enabled": self.runtime.adaptive_polling_enabled,
                "stable_frame_interval_seconds": self.runtime.stable_frame_interval_seconds,
                "stable_settle_frames": self.runtime.stable_settle_frames,
                "debug_overlay_interval_seconds": self.runtime.debug_overlay_interval_seconds,
                "log_summary_interval_seconds": self.runtime.log_summary_interval_seconds,
                "decision_memory_checkpoint_interval_seconds": self.runtime.decision_memory_checkpoint_interval_seconds,
                "decision_memory_checkpoint_max_pending_records": self.runtime.decision_memory_checkpoint_max_pending_records,
            },
        }


def load_settings(path: str | PathLike[str], environ: Mapping[str, str] | None = None) -> RuntimeSettings:
    config_path = Path(path)
    source_environ = os.environ if environ is None else environ

    try:
        raw_text = config_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError("config file could not be read", path=str(config_path), phase="read") from exc

    try:
        raw_config = yaml.safe_load(raw_text)
    except yaml.YAMLError as exc:
        raise ConfigError("config yaml could not be parsed", path=str(config_path), phase="yaml") from exc

    if not isinstance(raw_config, dict):
        raise ConfigError("config yaml root must be a mapping", path=str(config_path), phase="yaml")

    try:
        prepared = _resolve_secret_references(raw_config, source_environ)
    except ConfigError as exc:
        if exc.path is None:
            exc.path = str(config_path)
        raise

    try:
        return RuntimeSettings.model_validate(prepared)
    except ValidationError as exc:
        fields = tuple(_format_validation_error(error) for error in exc.errors(include_input=False))
        raise ConfigError("config schema validation failed", path=str(config_path), phase="schema", fields=fields) from exc
    except ValueError as exc:
        raise ConfigError("config schema validation failed", path=str(config_path), phase="schema", fields=(str(exc),)) from exc


def _minutes_since_midnight(value: str) -> int:
    hours, minutes = value.split(":", 1)
    return int(hours) * 60 + int(minutes)


def _resolve_secret_references(raw_config: dict[str, Any], environ: Mapping[str, str]) -> dict[str, Any]:
    config = _deep_copy(raw_config)
    missing: list[str] = []

    stream = config.get("stream")
    if isinstance(stream, dict):
        stream["rtsp_url"] = _resolve_env_secret(stream.pop("rtsp_url_env", None), environ, missing)
        profiles = stream.get("profiles")
        if isinstance(profiles, dict):
            resolved_profiles: dict[str, Any] = {}
            for name, profile in profiles.items():
                if isinstance(profile, dict):
                    profile_secret = _resolve_env_secret(profile.pop("rtsp_url_env", None), environ, missing)
                    profile["rtsp_url"] = profile_secret
                resolved_profiles[str(name)] = profile
            stream["profiles"] = resolved_profiles

    matrix = config.get("matrix")
    if isinstance(matrix, dict):
        matrix["access_token"] = _resolve_env_secret(matrix.pop("access_token_env", None), environ, missing)

    if missing:
        raise ConfigError("required environment variables are missing or empty", phase="env", missing_env=tuple(sorted(set(missing))))

    return config


def _resolve_env_secret(env_var: Any, environ: Mapping[str, str], missing: list[str]) -> ResolvedSecret | Any:
    if not isinstance(env_var, str) or not env_var:
        return env_var
    value = environ.get(env_var)
    if value is None or value == "":
        missing.append(env_var)
        value = ""
    return ResolvedSecret(env_var=env_var, value=value)


def _deep_copy(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _deep_copy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_deep_copy(item) for item in value]
    return value


def _format_validation_error(error: dict[str, Any]) -> str:
    location = _format_error_location(tuple(error.get("loc", ())))
    message = str(error.get("msg", "validation failed"))
    return f"{location}:{message}"


def _format_error_location(location: tuple[Any, ...]) -> str:
    return ".".join(str(part) for part in location) if location else "<root>"
