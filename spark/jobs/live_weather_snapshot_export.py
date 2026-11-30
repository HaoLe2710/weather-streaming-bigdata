from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import sys
from threading import RLock
import uuid
from typing import Any, Iterable, Mapping

from ml.streaming_inference.t2h_contract import (
    FEATURE_COUNT,
    FEATURE_LIST_SHA256,
    FEATURE_SET_ID,
    FORECAST_HORIZON_HOURS,
    LIVE_ENDPOINT,
    LIVE_SOURCE,
    MODEL_ID,
    MODEL_SHA256,
    PROVIDER_MODEL,
    PROVIDER_NAME,
)
from ml.streaming_inference.t2h_runtime import deterministic_t2h_forecast_id


RUN_ID = "20261128T184335Z-dashboard-live-t2h"
INPUT_TOPIC = "weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1"
DEFAULT_FORECAST_DELTA = f"/opt/project/data/streaming/t2h_v1_1/{RUN_ID}/forecasts"
DEFAULT_RECEIPTS = (
    f"/opt/project/results/streaming-inference-t2h/{RUN_ID}/spark_live/forecast_persistence_receipts.jsonl"
)
DEFAULT_OUTPUT_ROOT = "/opt/project/results/dashboard-live-weather"
FRESHNESS_LIMIT_SECONDS = 5_400
SNAPSHOT_SCHEMA_VERSION = "weather-live-forecast-snapshot/v1"
MANIFEST_SCHEMA_VERSION = "weather-live-forecast-manifest/v1"
POINTER_SCHEMA_VERSION = "weather-live-forecast-pointer/v1"
SNAPSHOT_ID_RE = re.compile(r"^delta-v(?P<version>\d+)-[a-f0-9]{20}$")
SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
PROCESS_PUBLISH_LOCK = RLock()

HASH_FIELDS = (
    "forecast_id",
    "location_id",
    "feature_time",
    "target_time",
    "inference_time",
    "prediction_temperature_c",
    "model_id",
    "model_sha256",
    "feature_set_id",
    "feature_list_sha256",
    "feature_count",
    "forecast_horizon_hours",
    "execution_origin",
    "provider",
    "provider_endpoint",
    "provider_model",
    "source",
    "source_event_id",
    "source_timestamp",
    "source_retrieved_at",
    "forecast_lead_seconds",
)
HASH_TIMESTAMP_FIELDS = {
    "feature_time",
    "target_time",
    "inference_time",
    "source_timestamp",
    "source_retrieved_at",
}
REQUIRED_FORECAST_FIELDS = set(HASH_FIELDS)


class SnapshotExportError(ValueError):
    """The Delta snapshot or its persistence evidence failed validation."""


def _mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    as_dict = getattr(value, "asDict", None)
    if callable(as_dict):
        return dict(as_dict(recursive=True))
    raise SnapshotExportError("forecast/receipt row is not a mapping")


def as_utc_datetime(value: Any, *, field: str) -> datetime:
    """Interpret Spark's naive TimestampType values as UTC (session is pinned to UTC)."""
    if isinstance(value, datetime):
        instant = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            instant = datetime.fromisoformat(text)
        except ValueError as exc:
            raise SnapshotExportError(f"{field} is not an ISO timestamp") from exc
    else:
        raise SnapshotExportError(f"{field} is not a timestamp")

    if instant.tzinfo is None or instant.utcoffset() is None:
        instant = instant.replace(tzinfo=timezone.utc)
    return instant.astimezone(timezone.utc)


def iso_utc(value: Any, *, field: str) -> str:
    return as_utc_datetime(value, field=field).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _primitive(value: Any) -> Any:
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return item()
        except (TypeError, ValueError):
            pass
    if isinstance(value, float) and not math.isfinite(value):
        raise SnapshotExportError("forecast contains a non-finite number")
    return value


def forecast_record_sha256(forecast: Mapping[str, Any]) -> str:
    """Match validation.prospective_t2h._forecast_record_sha256 exactly."""
    body: dict[str, Any] = {}
    for field in HASH_FIELDS:
        value = forecast.get(field)
        if field in HASH_TIMESTAMP_FIELDS and value is not None:
            value = iso_utc(value, field=field)
        else:
            value = _primitive(value)
        body[field] = value
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def load_receipts(path: str | Path) -> dict[str, dict[str, Any]]:
    receipt_path = Path(path)
    try:
        info = receipt_path.lstat()
    except FileNotFoundError:
        return {}
    if not stat.S_ISREG(info.st_mode) or receipt_path.is_symlink():
        raise SnapshotExportError("persistence receipt path is not a regular file")

    receipts: dict[str, dict[str, Any]] = {}
    try:
        with receipt_path.open("r", encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, start=1):
                if not line.strip():
                    continue
                try:
                    receipt = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise SnapshotExportError(f"malformed persistence receipt at line {line_number}") from exc
                if not isinstance(receipt, dict):
                    raise SnapshotExportError(f"persistence receipt at line {line_number} is not an object")
                forecast_id = str(receipt.get("forecast_id") or "")
                if not SHA256_RE.fullmatch(forecast_id) or forecast_id in receipts:
                    raise SnapshotExportError(f"duplicate or missing persistence receipt forecast_id at line {line_number}")
                if receipt.get("run_id") not in (None, RUN_ID):
                    raise SnapshotExportError("persistence receipt belongs to another run")
                if not SHA256_RE.fullmatch(str(receipt.get("record_sha256") or "")):
                    raise SnapshotExportError(f"invalid persistence receipt hash at line {line_number}")
                if receipt.get("persistence_receipt_kind") not in {
                    "NEW_DELTA_WRITE",
                    "RECOVERED_POST_MERGE_CONFIRMATION",
                }:
                    raise SnapshotExportError(f"invalid persistence receipt kind at line {line_number}")
                receipts[forecast_id] = receipt
    except OSError as exc:
        raise SnapshotExportError("persistence receipt file could not be read") from exc
    return receipts


def _finite_number(value: Any, *, field: str) -> float:
    value = _primitive(value)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
        raise SnapshotExportError(f"{field} must be a finite number")
    return float(value)


def _validate_and_project_forecast(
    row_value: Any,
    receipt: Mapping[str, Any] | None,
    *,
    run_id: str,
) -> dict[str, Any]:
    row = _mapping(row_value)
    missing = sorted(REQUIRED_FORECAST_FIELDS - row.keys())
    if missing:
        raise SnapshotExportError(f"forecast row is missing required fields: {', '.join(missing)}")
    if row.get("run_id") not in (None, run_id) or run_id != RUN_ID:
        raise SnapshotExportError("forecast row belongs to another run")
    if row.get("execution_origin") != "LIVE_PROSPECTIVE":
        raise SnapshotExportError("forecast is not LIVE_PROSPECTIVE")
    expected_contract = {
        "model_id": MODEL_ID,
        "model_sha256": MODEL_SHA256,
        "feature_set_id": FEATURE_SET_ID,
        "feature_list_sha256": FEATURE_LIST_SHA256,
        "feature_count": FEATURE_COUNT,
        "forecast_horizon_hours": FORECAST_HORIZON_HOURS,
        "provider": PROVIDER_NAME,
        "provider_model": PROVIDER_MODEL,
        "provider_endpoint": LIVE_ENDPOINT,
        "source": LIVE_SOURCE,
    }
    for field, expected in expected_contract.items():
        if _primitive(row.get(field)) != expected:
            raise SnapshotExportError(f"forecast contract mismatch: {field}")

    forecast_id = str(row.get("forecast_id") or "")
    location_id = str(row.get("location_id") or "")
    source_event_id = str(row.get("source_event_id") or "")
    if (
        not SHA256_RE.fullmatch(forecast_id)
        or not location_id
        or len(location_id) > 128
        or not source_event_id
        or len(source_event_id) > 256
        or any(ord(char) < 0x20 or ord(char) == 0x7F for char in location_id + source_event_id)
    ):
        raise SnapshotExportError("forecast identity, location, or source event id is invalid")

    feature_time = as_utc_datetime(row["feature_time"], field="feature_time")
    target_time = as_utc_datetime(row["target_time"], field="target_time")
    inference_time = as_utc_datetime(row["inference_time"], field="inference_time")
    source_timestamp = as_utc_datetime(row["source_timestamp"], field="source_timestamp")
    source_retrieved_at = as_utc_datetime(row["source_retrieved_at"], field="source_retrieved_at")
    if (target_time - feature_time).total_seconds() != 7_200:
        raise SnapshotExportError("forecast target is not exactly T+2h from feature_time")
    if source_timestamp != feature_time:
        raise SnapshotExportError("source_timestamp does not match the forecast feature hour")
    if inference_time >= target_time:
        raise SnapshotExportError("forecast target is not after inference_time")
    if source_retrieved_at > inference_time:
        raise SnapshotExportError("source was retrieved after inference_time")
    expected_forecast_id = deterministic_t2h_forecast_id(location_id, feature_time, target_time)
    if forecast_id != expected_forecast_id:
        raise SnapshotExportError("forecast_id does not match the frozen T+2h identity rule")

    lead_seconds = _finite_number(row["forecast_lead_seconds"], field="forecast_lead_seconds")
    computed_lead_seconds = (target_time - inference_time).total_seconds()
    if lead_seconds <= 0 or abs(lead_seconds - computed_lead_seconds) > 1e-6:
        raise SnapshotExportError("forecast lead does not match target_time minus inference_time")
    prediction = _finite_number(row["prediction_temperature_c"], field="prediction_temperature_c")
    feature_count = _primitive(row["feature_count"])
    if isinstance(feature_count, bool) or not isinstance(feature_count, int) or feature_count != FEATURE_COUNT:
        raise SnapshotExportError("feature_count does not match the frozen model contract")
    forecast_horizon = _primitive(row["forecast_horizon_hours"])
    if (
        isinstance(forecast_horizon, bool)
        or not isinstance(forecast_horizon, int)
        or forecast_horizon != FORECAST_HORIZON_HOURS
    ):
        raise SnapshotExportError("forecast horizon does not match T+2h")

    minimum_useful_lead = _primitive(row.get("minimum_useful_lead_seconds"))
    if minimum_useful_lead is not None and (
        isinstance(minimum_useful_lead, bool)
        or not isinstance(minimum_useful_lead, int)
        or minimum_useful_lead < 0
    ):
        raise SnapshotExportError("minimum_useful_lead_seconds must be a nonnegative integer or null")
    minimum_useful_lead_met = _primitive(row.get("minimum_useful_lead_met"))
    if minimum_useful_lead_met is not None and not isinstance(minimum_useful_lead_met, bool):
        raise SnapshotExportError("minimum_useful_lead_met must be boolean or null")

    if receipt is None:
        raise SnapshotExportError(f"persistence receipt is missing for forecast {forecast_id}")
    if str(receipt.get("location_id") or "") != location_id:
        raise SnapshotExportError(f"persistence receipt location mismatch for forecast {forecast_id}")
    receipt_target = as_utc_datetime(receipt.get("target_time"), field="receipt.target_time")
    if receipt_target != target_time:
        raise SnapshotExportError(f"persistence receipt target mismatch for forecast {forecast_id}")
    if str(receipt.get("record_sha256") or "") != forecast_record_sha256(row):
        raise SnapshotExportError(f"persistence receipt hash mismatch for forecast {forecast_id}")
    persisted_at = as_utc_datetime(receipt.get("forecast_persisted_at"), field="forecast_persisted_at")
    if persisted_at < inference_time:
        raise SnapshotExportError(f"persistence receipt predates inference for forecast {forecast_id}")

    return {
        "forecast_id": forecast_id,
        "run_id": run_id,
        "location_id": location_id,
        "feature_time_utc": iso_utc(feature_time, field="feature_time"),
        "target_time_utc": iso_utc(target_time, field="target_time"),
        "inference_time_utc": iso_utc(inference_time, field="inference_time"),
        "forecast_persisted_at_utc": iso_utc(persisted_at, field="forecast_persisted_at"),
        "source_timestamp_utc": iso_utc(source_timestamp, field="source_timestamp"),
        "source_retrieved_at_utc": iso_utc(source_retrieved_at, field="source_retrieved_at"),
        "prediction_temperature_c": prediction,
        "forecast_horizon_hours": FORECAST_HORIZON_HOURS,
        "forecast_horizon_seconds": 7_200,
        "forecast_lead_seconds": lead_seconds,
        "model_id": MODEL_ID,
        "model_sha256": MODEL_SHA256,
        "feature_set_id": FEATURE_SET_ID,
        "feature_list_sha256": FEATURE_LIST_SHA256,
        "feature_count": FEATURE_COUNT,
        "provider": PROVIDER_NAME,
        "provider_endpoint": LIVE_ENDPOINT,
        "provider_model": PROVIDER_MODEL,
        "source": LIVE_SOURCE,
        "source_event_id": source_event_id,
        "persistence_receipt_kind": str(receipt["persistence_receipt_kind"]),
        "persistence_record_sha256": str(receipt["record_sha256"]),
        "minimum_useful_lead_seconds": (
            None
            if minimum_useful_lead is None
            else minimum_useful_lead
        ),
        "minimum_useful_lead_met": minimum_useful_lead_met,
    }


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def build_snapshot(
    forecast_rows: Iterable[Any],
    receipts: Mapping[str, Mapping[str, Any]],
    *,
    run_id: str,
    delta_table_version: int,
    delta_commit_at: Any,
    exported_at: Any | None = None,
) -> dict[str, Any]:
    if run_id != RUN_ID:
        raise SnapshotExportError("run_id is not the approved live dashboard run")
    delta_table_version = _primitive(delta_table_version)
    if (
        isinstance(delta_table_version, bool)
        or not isinstance(delta_table_version, int)
        or delta_table_version < 0
    ):
        raise SnapshotExportError("Delta table version must be a nonnegative integer")
    commit_time = as_utc_datetime(delta_commit_at, field="delta_commit_at")
    exported_time = as_utc_datetime(exported_at or datetime.now(timezone.utc), field="exported_at")
    if commit_time > exported_time:
        raise SnapshotExportError("Delta commit timestamp is after snapshot export time")

    projected: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    seen_slots: set[tuple[str, str]] = set()
    for row_value in forecast_rows:
        row = _mapping(row_value)
        forecast_id = str(row.get("forecast_id") or "")
        if not forecast_id or forecast_id in seen_ids:
            raise SnapshotExportError("duplicate or missing forecast_id in the pinned Delta version")
        seen_ids.add(forecast_id)
        location_id = str(row.get("location_id") or "")
        target_time = iso_utc(row.get("target_time"), field="target_time")
        slot = (location_id, target_time)
        if not location_id or slot in seen_slots:
            raise SnapshotExportError("duplicate or missing location/target slot in the pinned Delta version")
        seen_slots.add(slot)
        projected.append(_validate_and_project_forecast(row, receipts.get(forecast_id), run_id=run_id))

    projected.sort(key=lambda row: (row["target_time_utc"], row["location_id"], row["forecast_id"]))
    if projected:
        latest_forecast = max(projected, key=lambda row: row["source_timestamp_utc"])
        latest_source = latest_forecast["source_timestamp_utc"]
        latest_retrieved = latest_forecast["source_retrieved_at_utc"]
        latest_source_age = (
            exported_time - as_utc_datetime(latest_source, field="latest_source_timestamp_utc")
        ).total_seconds()
        latest_retrieval_age = (
            exported_time - as_utc_datetime(latest_retrieved, field="latest_source_retrieved_at_utc")
        ).total_seconds()
        if latest_source_age < 0 or latest_retrieval_age < 0:
            raise SnapshotExportError("latest source timestamp is after snapshot export time")
    else:
        latest_source = None
        latest_retrieved = None
        latest_source_age = None
        latest_retrieval_age = None

    freshness_at_export = (
        "UNKNOWN"
        if latest_source_age is None
        else "STALE"
        if max(latest_source_age, latest_retrieval_age) > FRESHNESS_LIMIT_SECONDS
        else "FRESH"
    )
    payload: dict[str, Any] = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "run_id": run_id,
        "snapshot_exported_at_utc": iso_utc(exported_time, field="exported_at"),
        "delta_table_version": delta_table_version,
        "delta_commit_at_utc": iso_utc(commit_time, field="delta_commit_at"),
        "record_count": len(projected),
        "latest_source_timestamp_utc": latest_source,
        "latest_source_retrieved_at_utc": latest_retrieved,
        "freshness": {
            "max_age_seconds": FRESHNESS_LIMIT_SECONDS,
            "source_age_seconds_at_export": latest_source_age,
            "source_retrieval_age_seconds_at_export": latest_retrieval_age,
            "state_at_export": freshness_at_export,
        },
        "source": {
            "snapshot_origin": "AZURE_READ_ONLY_DELTA_EXPORT",
            "execution_origin": "LIVE_PROSPECTIVE",
            "topic": INPUT_TOPIC,
            "provider": PROVIDER_NAME,
            "provider_endpoint": LIVE_ENDPOINT,
            "provider_model": PROVIDER_MODEL,
            "reference_semantics": "modeled provider forecast; not station observations",
        },
        "model_contract": {
            "model_id": MODEL_ID,
            "model_sha256": MODEL_SHA256,
            "feature_set_id": FEATURE_SET_ID,
            "feature_list_sha256": FEATURE_LIST_SHA256,
            "feature_count": FEATURE_COUNT,
            "forecast_horizon_hours": FORECAST_HORIZON_HOURS,
        },
        "forecasts": projected,
    }
    identity_sha = hashlib.sha256(canonical_json_bytes(payload)).hexdigest()[:20]
    payload["snapshot_id"] = f"delta-v{int(delta_table_version)}-{identity_sha}"
    return payload


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write_fsynced(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def _fsync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def _exclusive_publish_lock(root: Path):
    lock_path = root / ".publish.lock"
    try:
        lock_info = lock_path.lstat()
    except FileNotFoundError:
        lock_info = None
    if lock_info is not None and (not stat.S_ISREG(lock_info.st_mode) or lock_path.is_symlink()):
        raise SnapshotExportError("publisher lock path is not a regular file")
    with PROCESS_PUBLISH_LOCK:
        with lock_path.open("a+b") as stream:
            if os.name == "nt":
                import msvcrt

                stream.seek(0, os.SEEK_END)
                if stream.tell() == 0:
                    stream.write(b"\0")
                    stream.flush()
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK, 1)
                try:
                    yield
                finally:
                    stream.seek(0)
                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def _read_current_pointer(root: Path) -> dict[str, Any] | None:
    pointer_path = root / "current.json"
    try:
        info = pointer_path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or pointer_path.is_symlink():
        raise SnapshotExportError("current pointer is not a regular file")
    try:
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SnapshotExportError("current pointer is unreadable or malformed") from exc
    if (
        not isinstance(pointer, dict)
        or pointer.get("schema_version") != POINTER_SCHEMA_VERSION
        or pointer.get("run_id") != RUN_ID
        or not SNAPSHOT_ID_RE.fullmatch(str(pointer.get("snapshot_id") or ""))
        or not SHA256_RE.fullmatch(str(pointer.get("manifest_sha256") or ""))
        or isinstance(pointer.get("delta_table_version"), bool)
        or not isinstance(pointer.get("delta_table_version"), int)
        or pointer.get("delta_table_version", -1) < 0
        or not isinstance(pointer.get("snapshot_exported_at_utc"), str)
    ):
        raise SnapshotExportError("current pointer contract is invalid")
    match = SNAPSHOT_ID_RE.fullmatch(str(pointer["snapshot_id"]))
    if int(match.group("version")) != pointer["delta_table_version"]:
        raise SnapshotExportError("current pointer Delta version does not match snapshot identity")
    try:
        as_utc_datetime(pointer["snapshot_exported_at_utc"], field="current.snapshot_exported_at_utc")
    except SnapshotExportError as exc:
        raise SnapshotExportError("current pointer timestamp is invalid") from exc
    return pointer


def delta_version_needs_export(current_pointer: Mapping[str, Any] | None, delta_version: int) -> bool:
    """Return whether a newer Delta version needs a local snapshot publication."""
    if isinstance(delta_version, bool) or not isinstance(delta_version, int) or delta_version < 0:
        raise SnapshotExportError("Delta history returned an invalid table version")
    if current_pointer is None:
        return True
    current_version = current_pointer.get("delta_table_version")
    if isinstance(current_version, bool) or not isinstance(current_version, int) or current_version < 0:
        raise SnapshotExportError("current pointer Delta version is invalid")
    if current_version > delta_version:
        raise SnapshotExportError("local snapshot version is ahead of the current Delta history")
    return current_version < delta_version


def publish_snapshot(run_root: str | Path, snapshot: Mapping[str, Any]) -> dict[str, Any]:
    root = Path(run_root)
    run_id = str(snapshot.get("run_id") or "")
    if run_id != RUN_ID or root.name != RUN_ID:
        raise SnapshotExportError("output root and snapshot must be isolated to the approved run_id")
    if root.is_symlink():
        raise SnapshotExportError("output root cannot be a symlink")
    root.mkdir(parents=True, exist_ok=True)
    snapshots_dir = root / "snapshots"
    if snapshots_dir.is_symlink():
        raise SnapshotExportError("snapshots directory cannot be a symlink")
    snapshots_dir.mkdir(exist_ok=True)

    snapshot_id = str(snapshot.get("snapshot_id") or "")
    match = SNAPSHOT_ID_RE.fullmatch(snapshot_id)
    delta_table_version = snapshot.get("delta_table_version")
    if (
        not match
        or isinstance(delta_table_version, bool)
        or not isinstance(delta_table_version, int)
        or int(match.group("version")) != delta_table_version
    ):
        raise SnapshotExportError("snapshot_id does not match its Delta table version")
    snapshot_bytes = canonical_json_bytes(snapshot)
    snapshot_sha = _sha256(snapshot_bytes)
    manifest = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "run_id": run_id,
        "snapshot_id": snapshot_id,
        "delta_table_version": int(snapshot["delta_table_version"]),
        "snapshot_exported_at_utc": str(snapshot["snapshot_exported_at_utc"]),
        "record_count": int(snapshot["record_count"]),
        "snapshot_bytes": len(snapshot_bytes),
        "snapshot_sha256": snapshot_sha,
    }
    manifest_bytes = canonical_json_bytes(manifest)
    manifest_sha = _sha256(manifest_bytes)
    final_dir = snapshots_dir / snapshot_id
    published_dir: Path

    with _exclusive_publish_lock(root):
        current = _read_current_pointer(root)
        if current:
            current_version = int(current["delta_table_version"])
            new_version = int(snapshot["delta_table_version"])
            if current_version > new_version:
                raise SnapshotExportError("refusing to publish an older Delta version over the current snapshot")
            if current_version == new_version and str(current["snapshot_exported_at_utc"]) > str(
                snapshot["snapshot_exported_at_utc"]
            ):
                raise SnapshotExportError("refusing to regress the current snapshot export timestamp")

        if final_dir.exists():
            if final_dir.is_symlink() or not final_dir.is_dir():
                raise SnapshotExportError("snapshot version path is not a regular directory")
            existing_snapshot = final_dir / "snapshot.json"
            existing_manifest = final_dir / "manifest.json"
            if (
                not existing_snapshot.is_file()
                or existing_snapshot.is_symlink()
                or existing_snapshot.read_bytes() != snapshot_bytes
                or not existing_manifest.is_file()
                or existing_manifest.is_symlink()
                or existing_manifest.read_bytes() != manifest_bytes
            ):
                raise SnapshotExportError("immutable snapshot id already exists with different content")
            published_dir = final_dir
        else:
            staging = snapshots_dir / f".staging-{uuid.uuid4().hex}"
            staging.mkdir()
            try:
                _write_fsynced(staging / "snapshot.json", snapshot_bytes)
                _write_fsynced(staging / "manifest.json", manifest_bytes)
                _fsync_directory(staging)
                os.replace(staging, final_dir)
                _fsync_directory(snapshots_dir)
                published_dir = final_dir
            finally:
                if staging.exists():
                    shutil.rmtree(staging)

        pointer = {
            "schema_version": POINTER_SCHEMA_VERSION,
            "run_id": run_id,
            "snapshot_id": snapshot_id,
            "delta_table_version": int(snapshot["delta_table_version"]),
            "snapshot_exported_at_utc": str(snapshot["snapshot_exported_at_utc"]),
            "manifest_sha256": manifest_sha,
        }
        pointer_temp = root / f".current-{uuid.uuid4().hex}.tmp"
        try:
            _write_fsynced(pointer_temp, canonical_json_bytes(pointer))
            os.replace(pointer_temp, root / "current.json")
            _fsync_directory(root)
        finally:
            if pointer_temp.exists():
                pointer_temp.unlink()

    return {
        **pointer,
        "manifest_sha256": manifest_sha,
        "snapshot_sha256": snapshot_sha,
        "snapshot_directory": str(published_dir),
    }


def validate_input_paths(run_id: str, forecast_delta_path: str | Path, receipt_path: str | Path) -> None:
    if run_id != RUN_ID:
        raise SnapshotExportError("only the approved live run may be exported")
    forecast_path = Path(forecast_delta_path)
    if forecast_path.name != "forecasts" or forecast_path.parent.name != run_id:
        raise SnapshotExportError("forecast Delta path must be the forecasts table for the requested run")
    receipts = Path(receipt_path)
    if receipts.name != "forecast_persistence_receipts.jsonl" or run_id not in receipts.parts:
        raise SnapshotExportError("receipt path must be inside the requested run's Spark evidence directory")


def read_delta_history_head(
    spark: Any,
    delta_table_api: Any,
    forecast_delta_path: str | Path,
) -> tuple[int, datetime]:
    """Read the Delta transaction-log head without collecting forecast rows."""
    path = str(forecast_delta_path)
    history_rows = (
        delta_table_api.forPath(spark, path)
        .history(1)
        .select("version", "timestamp")
        .collect()
    )
    if len(history_rows) != 1:
        raise SnapshotExportError("Delta history did not return one current version")
    history = _mapping(history_rows[0])
    version = int(history["version"])
    if version < 0:
        raise SnapshotExportError("Delta history returned a negative table version")
    committed_at = as_utc_datetime(history["timestamp"], field="delta_commit_at")
    return version, committed_at


def read_consistent_delta_version(
    spark: Any,
    delta_table_api: Any,
    forecast_delta_path: str | Path,
    *,
    pinned_version: int | None = None,
    pinned_commit_at: datetime | None = None,
) -> tuple[int, datetime, list[dict[str, Any]]]:
    """Read forecast rows from a pinned Delta transaction-log version."""
    path = str(forecast_delta_path)
    if (pinned_version is None) != (pinned_commit_at is None):
        raise SnapshotExportError("pinned Delta version and commit timestamp must be provided together")
    if pinned_version is None:
        version, committed_at = read_delta_history_head(spark, delta_table_api, forecast_delta_path)
    else:
        if isinstance(pinned_version, bool) or pinned_version < 0:
            raise SnapshotExportError("pinned Delta version must be a nonnegative integer")
        version = pinned_version
        committed_at = as_utc_datetime(pinned_commit_at, field="delta_commit_at")
    data_frame = spark.read.format("delta").option("versionAsOf", version).load(path)
    rows = [_mapping(row) for row in data_frame.collect()]
    return version, committed_at, rows


def export_snapshot(
    spark: Any,
    delta_table_api: Any,
    *,
    run_id: str,
    forecast_delta_path: str | Path,
    receipt_path: str | Path,
    output_root: str | Path,
    exported_at: Any | None = None,
    pinned_delta: tuple[int, datetime] | None = None,
) -> dict[str, Any]:
    validate_input_paths(run_id, forecast_delta_path, receipt_path)
    version, commit_time, rows = read_consistent_delta_version(
        spark,
        delta_table_api,
        forecast_delta_path,
        pinned_version=pinned_delta[0] if pinned_delta else None,
        pinned_commit_at=pinned_delta[1] if pinned_delta else None,
    )
    receipts = load_receipts(receipt_path)
    snapshot = build_snapshot(
        rows,
        receipts,
        run_id=run_id,
        delta_table_version=version,
        delta_commit_at=commit_time,
        exported_at=exported_at,
    )
    return publish_snapshot(Path(output_root) / run_id, snapshot)


def _spark_cli(args: argparse.Namespace) -> dict[str, Any]:
    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("weather-live-dashboard-snapshot-export")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.cores.max", "1")
        .getOrCreate()
    )
    try:
        if args.only_if_newer:
            version, committed_at = read_delta_history_head(spark, DeltaTable, args.forecast_delta)
            current = _read_current_pointer(Path(args.output_root) / args.run_id)
            if not delta_version_needs_export(current, version):
                return {
                    "status": "NO_CHANGE",
                    "delta_table_version": version,
                    "snapshot_id": current["snapshot_id"] if current else None,
                }
        return export_snapshot(
            spark,
            DeltaTable,
            run_id=args.run_id,
            forecast_delta_path=args.forecast_delta,
            receipt_path=args.receipts,
            output_root=args.output_root,
            pinned_delta=(version, committed_at) if args.only_if_newer else None,
        )
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read one pinned Delta version and atomically publish a sanitized live forecast snapshot."
    )
    parser.add_argument("--run-id", default=RUN_ID)
    parser.add_argument("--forecast-delta", default=DEFAULT_FORECAST_DELTA)
    parser.add_argument("--receipts", default=DEFAULT_RECEIPTS)
    parser.add_argument("--output-root", default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument(
        "--only-if-newer",
        action="store_true",
        help="skip snapshot materialization when the current local pointer already has the Delta head version",
    )
    args = parser.parse_args(argv)
    try:
        validate_input_paths(args.run_id, args.forecast_delta, args.receipts)
        result = _spark_cli(args)
    except Exception as exc:
        print(json.dumps({"status": "UNAVAILABLE", "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    status = str(result.pop("status", "PASS"))
    print(json.dumps({"status": status, **result}, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
