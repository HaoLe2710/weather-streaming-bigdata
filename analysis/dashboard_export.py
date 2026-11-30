"""Build a read-only, versioned analytics package from the official T2H cohort.

The source archive is never extracted or modified.  Publication fails closed on
archive, cohort, slot-grid, Parquet/state, provenance, or metric drift.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import math
import os
import re
import shutil
import sys
import tarfile
import tempfile
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Mapping, Sequence

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from monitoring.metrics import calculate_metrics  # noqa: E402

try:  # The exporter only needs PyArrow when it reads the evidence package.
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError as exc:  # pragma: no cover - exercised on minimal installs
    pa = None
    pq = None
    _PYARROW_IMPORT_ERROR: Exception | None = exc
else:
    _PYARROW_IMPORT_ERROR = None


EXPECTED_ARCHIVE_SHA256 = "5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768"
EXPECTED_RUN_ID = "20261010T111433Z-prospective-live-t2h-v1"
EXPECTED_COHORT_ID = "prospective-t2h-20261010T120000Z"
EXPECTED_PROTOCOL = "T2H_LIVE_PROSPECTIVE_168H_V1"
EXPECTED_MODEL_ID = "WEATHER_XGBOOST_GLOBAL_T2H_V1_1"
EXPECTED_MODEL_SHA256 = "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a"
EXPECTED_FEATURE_SHA256 = "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2"
EXPECTED_FEATURE_COUNT = 73
EXPECTED_PROVIDER_MODEL = "ecmwf_ifs"
EXPECTED_HORIZON_HOURS = 2
EXPECTED_TARGET_START = "2026-10-10T12:00:00Z"
EXPECTED_TARGET_END = "2026-10-17T11:00:00Z"
EXPECTED_TARGET_HOURS = 168
EXPECTED_LOCATION_COUNT = 63
EXPECTED_SLOT_COUNT = EXPECTED_TARGET_HOURS * EXPECTED_LOCATION_COUNT
EXPECTED_CHECKSUM_COUNT = 204
EXPECTED_CHECKSUM_PASS_COUNT = 202
KNOWN_RUNTIME_CHECKSUM_EXCEPTIONS = frozenset(
    {
        "runtime/producer_cache/published_hours.json",
        "runtime/producer_runtime.json",
    }
)
DEFAULT_ARCHIVE = Path(
    r"D:\HK1-2026-2027\Nhom11_BigData\weather-evidence-archive\cohort-evidence-cold.tar.gz"
)
DEFAULT_OUTPUT_ROOT = REPOSITORY_ROOT / "data" / "runtime" / "dashboard-export"
COHORT_RESULTS_PREFIX = (
    f"results/prospective-live-t2h/{EXPECTED_RUN_ID}/"
)
COHORT_STATE_MEMBER = (
    f"data/runtime/prospective-live-t2h-168h-v1/{EXPECTED_RUN_ID}/cohort_state.json"
)
MAX_ARCHIVE_EXPANDED_BYTES = 256 * 1024 * 1024
METRIC_ABS_TOLERANCE = 1e-9


class EvidenceError(RuntimeError):
    """Raised when the evidence package cannot safely produce analytics."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_member_name(name: str) -> bool:
    path = PurePosixPath(name)
    return (
        bool(name)
        and not path.is_absolute()
        and ".." not in path.parts
        and "\\" not in name
        and not re.match(r"^[A-Za-z]:", name)
    )


def _json_object(raw: bytes, label: str) -> dict[str, Any]:
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EvidenceError(f"Invalid JSON in {label}: {exc}") from exc
    if not isinstance(value, dict):
        raise EvidenceError(f"Expected a JSON object in {label}.")
    return value


def _read_json_member(archive: Path, member_name: str) -> dict[str, Any]:
    try:
        with tarfile.open(archive, "r:gz") as tar:
            member = tar.getmember(member_name)
            if not member.isfile():
                raise EvidenceError(f"Evidence member is not a regular file: {member_name}")
            stream = tar.extractfile(member)
            if stream is None:
                raise EvidenceError(f"Cannot read evidence member: {member_name}")
            return _json_object(stream.read(), member_name)
    except (KeyError, tarfile.TarError, OSError) as exc:
        raise EvidenceError(f"Missing or unreadable evidence member {member_name}: {exc}") from exc


def _parse_timestamp(value: Any, *, label: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise EvidenceError(f"Invalid UTC timestamp for {label}: {value!r}") from exc
    else:
        raise EvidenceError(f"Invalid UTC timestamp type for {label}: {type(value).__name__}")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _iso_utc(value: Any, *, label: str) -> str:
    parsed = _parse_timestamp(value, label=label)
    if parsed.microsecond:
        return parsed.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return parsed.isoformat(timespec="seconds").replace("+00:00", "Z")


def _slot_key(location_id: Any, target_time: Any) -> tuple[str, str]:
    return str(location_id), _iso_utc(target_time, label="target_time")


def _finite_number(value: Any, *, label: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise EvidenceError(f"Missing or non-numeric value for {label}.") from exc
    if not math.isfinite(number):
        raise EvidenceError(f"Non-finite value for {label}.")
    return number


def _same_value(actual: Any, expected: Any, *, field: str) -> bool:
    if actual is None or expected is None:
        return actual is None and expected is None
    if field in {
        "feature_time",
        "target_time",
        "inference_time",
        "forecast_persisted_at",
        "issuance_boundary",
        "reference_ingestion_time",
        "evaluation_time",
    }:
        return _iso_utc(actual, label=f"Parquet {field}") == _iso_utc(
            expected, label=f"state {field}"
        )
    if isinstance(actual, (int, float)) and not isinstance(actual, bool):
        try:
            return math.isclose(
                float(actual),
                float(expected),
                rel_tol=1e-12,
                abs_tol=1e-12,
            )
        except (TypeError, ValueError):
            return False
    return actual == expected


def validate_slot_grid(
    expected_target_times: Sequence[str],
    expected_location_ids: Sequence[str],
    rows: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str], Mapping[str, Any]]:
    """Validate a complete, unique slot grid and return rows keyed by location/time."""
    expected_locations = set(map(str, expected_location_ids))
    expected_times = {
        _iso_utc(value, label="manifest target time") for value in expected_target_times
    }
    if len(expected_locations) != len(expected_location_ids):
        raise EvidenceError("Manifest contains duplicate canonical location IDs.")
    if len(expected_times) != len(expected_target_times):
        raise EvidenceError("Manifest contains duplicate target timestamps.")

    indexed: dict[tuple[str, str], Mapping[str, Any]] = {}
    for row in rows:
        key = _slot_key(row.get("location_id"), row.get("target_time"))
        if key in indexed:
            raise EvidenceError(f"Duplicate logical forecast slot: {key[0]} at {key[1]}.")
        if key[0] not in expected_locations:
            raise EvidenceError(f"Unknown location in evidence slot: {key[0]}.")
        if key[1] not in expected_times:
            raise EvidenceError(f"Unexpected target time in evidence slot: {key[1]}.")
        indexed[key] = row

    expected_count = len(expected_locations) * len(expected_times)
    expected_keys = {
        (location_id, target_time)
        for target_time in expected_times
        for location_id in expected_locations
    }
    missing = expected_keys.difference(indexed)
    if missing:
        first = sorted(missing)[:3]
        raise EvidenceError(
            f"Missing {len(missing)} logical slots; first missing: {first}."
        )
    if len(indexed) != expected_count:
        raise EvidenceError(
            f"Slot count mismatch: expected {expected_count}, received {len(indexed)}."
        )
    return indexed


def _validate_archive_members(archive: Path) -> tuple[dict[str, tarfile.TarInfo], int]:
    try:
        with tarfile.open(archive, "r:gz") as tar:
            members = tar.getmembers()
    except (tarfile.TarError, OSError) as exc:
        raise EvidenceError(f"Cannot open source archive: {exc}") from exc
    total_bytes = 0
    indexed: dict[str, tarfile.TarInfo] = {}
    for member in members:
        if not _safe_member_name(member.name):
            raise EvidenceError(f"Unsafe archive member path: {member.name!r}")
        if not (member.isfile() or member.isdir()):
            raise EvidenceError(f"Unsafe archive member type: {member.name!r}")
        if member.isfile():
            total_bytes += member.size
            indexed[member.name] = member
    if total_bytes > MAX_ARCHIVE_EXPANDED_BYTES:
        raise EvidenceError(
            f"Archive expanded size exceeds limit ({total_bytes} bytes)."
        )
    return indexed, total_bytes


def _verify_checksums_and_capture(
    archive: Path,
    archive_members: Mapping[str, tarfile.TarInfo],
    checksum_manifest: Mapping[str, Any],
    required_capture_members: set[str],
) -> tuple[dict[str, bytes], dict[str, Any]]:
    if checksum_manifest.get("algorithm") != "sha256":
        raise EvidenceError("Unsupported checksum algorithm; expected sha256.")
    entries = checksum_manifest.get("files")
    if not isinstance(entries, list) or len(entries) != EXPECTED_CHECKSUM_COUNT:
        raise EvidenceError("Checksum manifest must declare exactly 204 file entries.")
    if checksum_manifest.get("file_count") != EXPECTED_CHECKSUM_COUNT:
        raise EvidenceError("Checksum manifest file_count does not match its entries.")

    expected_by_member: dict[str, Mapping[str, Any]] = {}
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            raise EvidenceError("Malformed checksum manifest entry.")
        relative = entry["path"]
        if not _safe_member_name(relative):
            raise EvidenceError(f"Unsafe checksum path: {relative!r}")
        member_name = COHORT_RESULTS_PREFIX + relative
        if member_name in expected_by_member:
            raise EvidenceError(f"Duplicate checksum manifest path: {relative}")
        expected_by_member[member_name] = entry
        if member_name not in archive_members:
            raise EvidenceError(f"Checksum entry is missing from the archive: {relative}")

    capture = set(required_capture_members)
    if not capture.issubset(archive_members):
        missing = sorted(capture.difference(archive_members))
        raise EvidenceError(f"Required evidence members are missing: {missing[:5]}")

    hashes: dict[str, str] = {}
    sizes: dict[str, int] = {}
    captured: dict[str, bytes] = {}
    try:
        with tarfile.open(archive, "r|gz") as tar:
            for member in tar:
                if not member.isfile():
                    continue
                expected = expected_by_member.get(member.name)
                should_capture = member.name in capture
                if expected is None and not should_capture:
                    continue
                stream = tar.extractfile(member)
                if stream is None:
                    raise EvidenceError(f"Cannot read archive member: {member.name}")
                digest = hashlib.sha256()
                saved = bytearray() if should_capture else None
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
                    if saved is not None:
                        saved.extend(chunk)
                hashes[member.name] = digest.hexdigest()
                sizes[member.name] = member.size
                if saved is not None:
                    captured[member.name] = bytes(saved)
    except (tarfile.TarError, OSError) as exc:
        raise EvidenceError(f"Could not stream source archive: {exc}") from exc

    mismatches: list[dict[str, Any]] = []
    passed = 0
    core_mismatches: list[str] = []
    for member_name, entry in expected_by_member.items():
        expected_hash = str(entry.get("sha256", ""))
        expected_bytes = entry.get("bytes")
        actual_hash = hashes.get(member_name)
        actual_bytes = sizes.get(member_name)
        if actual_hash is None:
            raise EvidenceError(f"Checksum file was not read: {member_name}")
        if actual_hash == expected_hash and actual_bytes == expected_bytes:
            passed += 1
            continue
        relative = member_name[len(COHORT_RESULTS_PREFIX) :]
        mismatch = {
            "path": relative,
            "expected_bytes": expected_bytes,
            "actual_bytes": actual_bytes,
            "expected_sha256": expected_hash,
            "actual_sha256": actual_hash,
            "classification": (
                "KNOWN_RUNTIME_EXCEPTION"
                if relative in KNOWN_RUNTIME_CHECKSUM_EXCEPTIONS
                else "UNEXPECTED_MISMATCH"
            ),
        }
        mismatches.append(mismatch)
        if relative not in KNOWN_RUNTIME_CHECKSUM_EXCEPTIONS:
            core_mismatches.append(relative)

    mismatch_paths = {entry["path"] for entry in mismatches}
    if mismatch_paths != set(KNOWN_RUNTIME_CHECKSUM_EXCEPTIONS):
        raise EvidenceError(
            "Checksum mismatch set differs from the two documented runtime exceptions: "
            f"{sorted(mismatch_paths)}"
        )
    if core_mismatches:
        raise EvidenceError(f"Core scientific evidence checksum failure: {core_mismatches}")
    if passed != EXPECTED_CHECKSUM_PASS_COUNT:
        raise EvidenceError(
            f"Expected exactly 202 passing checksums, got {passed}/{EXPECTED_CHECKSUM_COUNT}."
        )

    return captured, {
        "algorithm": "sha256",
        "declared_count": EXPECTED_CHECKSUM_COUNT,
        "passed_count": passed,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches,
        "status": "SCIENTIFIC_CORE_VERIFIED_WITH_KNOWN_RUNTIME_EXCEPTIONS",
    }


def _validate_manifest(manifest: Mapping[str, Any], status: Mapping[str, Any]) -> list[str]:
    expected = {
        "run_id": EXPECTED_RUN_ID,
        "cohort_id": EXPECTED_COHORT_ID,
        "cohort_protocol_id": EXPECTED_PROTOCOL,
        "cohort_start_target_time": EXPECTED_TARGET_START,
        "cohort_end_target_time": EXPECTED_TARGET_END,
        "expected_target_hours": EXPECTED_TARGET_HOURS,
        "expected_locations": EXPECTED_LOCATION_COUNT,
        "expected_slots": EXPECTED_SLOT_COUNT,
        "model_id": EXPECTED_MODEL_ID,
        "model_sha256": EXPECTED_MODEL_SHA256,
        "feature_list_sha256": EXPECTED_FEATURE_SHA256,
        "feature_count": EXPECTED_FEATURE_COUNT,
        "provider_model": EXPECTED_PROVIDER_MODEL,
        "forecast_horizon_hours": EXPECTED_HORIZON_HOURS,
        "execution_origin": "LIVE_PROSPECTIVE",
    }
    mismatches = [
        f"manifest.{field}: expected {value!r}, received {manifest.get(field)!r}"
        for field, value in expected.items()
        if manifest.get(field) != value
    ]
    target_times = manifest.get("target_times")
    locations = manifest.get("canonical_locations")
    if not isinstance(target_times, list) or len(target_times) != EXPECTED_TARGET_HOURS:
        mismatches.append("manifest.target_times must contain exactly 168 UTC hours")
    else:
        parsed = [_parse_timestamp(value, label="manifest target time") for value in target_times]
        if any(value.minute or value.second or value.microsecond for value in parsed):
            mismatches.append("manifest.target_times contain a non-hour UTC timestamp")
        if any(b - a != timedelta(hours=1) for a, b in zip(parsed, parsed[1:])):
            mismatches.append("manifest.target_times are not consecutive UTC hours")
        if _iso_utc(parsed[0], label="first target") != EXPECTED_TARGET_START:
            mismatches.append("manifest target start differs from the frozen interval")
        if _iso_utc(parsed[-1], label="last target") != EXPECTED_TARGET_END:
            mismatches.append("manifest target end differs from the frozen interval")
    if not isinstance(locations, list) or len(locations) != EXPECTED_LOCATION_COUNT:
        mismatches.append("manifest.canonical_locations must contain exactly 63 IDs")
    elif len(set(map(str, locations))) != EXPECTED_LOCATION_COUNT:
        mismatches.append("manifest.canonical_locations contains duplicate IDs")

    status_expected = {
        "run_id": EXPECTED_RUN_ID,
        "cohort_id": EXPECTED_COHORT_ID,
        "status": "FINALIZED",
        "finalization_allowed": True,
        "cohort_completeness_classification": "COMPLETE_10584",
        "completed_target_hours": EXPECTED_TARGET_HOURS,
        "expected_target_hours": EXPECTED_TARGET_HOURS,
        "expected_locations": EXPECTED_LOCATION_COUNT,
        "expected_slots": EXPECTED_SLOT_COUNT,
        "terminal_slots": EXPECTED_SLOT_COUNT,
        "prospective_forecast_count": EXPECTED_SLOT_COUNT,
        "valid_evaluation_count": EXPECTED_SLOT_COUNT,
        "missing_forecasts": 0,
        "missing_references": 0,
        "reference_conflicts": 0,
        "invalid_provenance": 0,
        "pending_reference": 0,
        "pending_target": 0,
        "restart_count": 0,
    }
    for field, value in status_expected.items():
        if status.get(field) != value:
            mismatches.append(
                f"status.{field}: expected {value!r}, received {status.get(field)!r}"
            )
    if status.get("slot_status_counts") != {"EVALUATED": EXPECTED_SLOT_COUNT}:
        mismatches.append("status.slot_status_counts is not exactly 10,584 EVALUATED")
    duplicate = status.get("duplicate_validation")
    if not isinstance(duplicate, dict) or duplicate.get("status") != "PASS":
        mismatches.append("status duplicate validation is not PASS")
    elif any(
        value != 0
        for key, value in duplicate.items()
        if key.startswith("duplicate_")
    ):
        mismatches.append("status duplicate validation contains non-zero counts")
    if mismatches:
        raise EvidenceError("Frozen cohort contract validation failed: " + "; ".join(mismatches))
    return [_iso_utc(value, label="target time") for value in target_times]


def _validate_model_contract(contract: Mapping[str, Any]) -> None:
    expected = {
        "status": "PASS",
        "model_id": EXPECTED_MODEL_ID,
        "model_sha256": EXPECTED_MODEL_SHA256,
        "feature_list_sha256": EXPECTED_FEATURE_SHA256,
        "feature_count": EXPECTED_FEATURE_COUNT,
        "provider_model": EXPECTED_PROVIDER_MODEL,
        "forecast_horizon_hours": EXPECTED_HORIZON_HOURS,
        "training_performed": False,
    }
    failures = [
        f"{key}={contract.get(key)!r} (expected {value!r})"
        for key, value in expected.items()
        if contract.get(key) != value
    ]
    if contract.get("problems") != []:
        failures.append("model contract problems list is not empty")
    if failures:
        raise EvidenceError("Frozen model contract validation failed: " + "; ".join(failures))


def _validate_forecast_state(
    parquet_row: Mapping[str, Any],
    state_slot: Mapping[str, Any],
) -> None:
    evaluation = state_slot.get("evaluation")
    forecast = state_slot.get("forecast")
    if not isinstance(evaluation, dict) or not isinstance(forecast, dict):
        raise EvidenceError("A Parquet slot has no corresponding forecast/evaluation state.")
    expected_values = {
        "cohort_id": evaluation.get("cohort_id"),
        "forecast_id": evaluation.get("forecast_id"),
        "evaluation_id": evaluation.get("evaluation_id"),
        "location_id": state_slot.get("location_id"),
        "feature_time": evaluation.get("feature_time"),
        "target_time": evaluation.get("target_time"),
        "inference_time": evaluation.get("forecast_inference_time"),
        "forecast_persisted_at": state_slot.get("forecast_persisted_at"),
        "issuance_boundary": state_slot.get("issuance_boundary"),
        "issuance_latency_seconds": state_slot.get("issuance_latency_seconds"),
        "forecast_lead_seconds": forecast.get("forecast_lead_seconds"),
        "model_prediction_temperature_c": evaluation.get("model_prediction_temperature_c"),
        "persistence_prediction_temperature_c": evaluation.get("persistence_prediction_temperature_c"),
        "reference_temperature_c": evaluation.get("reference_temperature_c"),
        "model_error_c": evaluation.get("model_error_c"),
        "persistence_error_c": evaluation.get("persistence_error_c"),
        "model_absolute_error_c": evaluation.get("model_absolute_error_c"),
        "persistence_absolute_error_c": evaluation.get("persistence_absolute_error_c"),
        "model_squared_error_c2": evaluation.get("model_squared_error_c2"),
        "persistence_squared_error_c2": evaluation.get("persistence_squared_error_c2"),
        "model_id": evaluation.get("model_id"),
        "model_sha256": evaluation.get("model_sha256"),
        "feature_set_id": evaluation.get("feature_set_id"),
        "feature_list_sha256": evaluation.get("feature_list_sha256"),
        "feature_count": forecast.get("feature_count"),
        "provider": forecast.get("provider"),
        "provider_model": forecast.get("provider_model"),
        "execution_origin": forecast.get("execution_origin"),
        "evaluation_mode": evaluation.get("evaluation_mode"),
        "reference_event_id": evaluation.get("target_reference_event_id"),
        "reference_ingestion_time": evaluation.get("reference_ingestion_time"),
        "reference_arrival_lag_seconds": evaluation.get("reference_arrival_lag_seconds"),
        "evaluation_time": evaluation.get("evaluation_time"),
        "evaluation_lag_seconds": evaluation.get("evaluation_lag_seconds"),
        "status": evaluation.get("status"),
        "invalid_reason": evaluation.get("invalid_reason"),
    }
    for field, expected in expected_values.items():
        if not _same_value(parquet_row.get(field), expected, field=field):
            raise EvidenceError(
                f"Parquet/state reconciliation failed for {field} at "
                f"{parquet_row.get('location_id')} / {parquet_row.get('target_time')}."
            )


def _make_dashboard_row(
    parquet_row: Mapping[str, Any], state_slot: Mapping[str, Any]
) -> dict[str, Any]:
    evaluation = state_slot["evaluation"]
    forecast = state_slot["forecast"]
    model_prediction = _finite_number(
        evaluation.get("model_prediction_temperature_c"),
        label="model prediction",
    )
    persistence_prediction = _finite_number(
        evaluation.get("persistence_prediction_temperature_c"),
        label="persistence prediction",
    )
    reference = _finite_number(
        evaluation.get("reference_temperature_c"), label="reference temperature"
    )
    model_error = _finite_number(evaluation.get("model_error_c"), label="model error")
    persistence_error = _finite_number(
        evaluation.get("persistence_error_c"), label="persistence error"
    )
    if not math.isclose(model_error, model_prediction - reference, abs_tol=1e-9):
        raise EvidenceError("Model signed error does not equal prediction minus reference.")
    if not math.isclose(
        persistence_error, persistence_prediction - reference, abs_tol=1e-9
    ):
        raise EvidenceError("Persistence signed error does not equal prediction minus reference.")

    feature_time = _iso_utc(evaluation.get("feature_time"), label="feature_time")
    source_retrieved_at = _iso_utc(
        forecast.get("source_retrieved_at"), label="source_retrieved_at"
    )
    inference_time = _iso_utc(
        evaluation.get("forecast_inference_time"), label="inference_time"
    )
    persisted_at = _iso_utc(
        state_slot.get("forecast_persisted_at"), label="forecast_persisted_at"
    )
    reference_arrival = _iso_utc(
        evaluation.get("reference_ingestion_time"), label="reference_ingestion_time"
    )
    evaluation_time = _iso_utc(
        evaluation.get("evaluation_time"), label="evaluation_time"
    )
    return {
        "cohort_id": EXPECTED_COHORT_ID,
        "location_id": str(state_slot.get("location_id")),
        "target_time": _iso_utc(parquet_row.get("target_time"), label="target_time"),
        "status": str(parquet_row.get("status")),
        "feature_time": feature_time,
        "source_retrieved_at": source_retrieved_at,
        "inference_time": inference_time,
        "persisted_at": persisted_at,
        "reference_arrival_time": reference_arrival,
        "evaluation_time": evaluation_time,
        "issuance_latency_s": _finite_number(
            state_slot.get("issuance_latency_seconds"), label="issuance_latency_seconds"
        ),
        "lead_time_s": _finite_number(
            forecast.get("forecast_lead_seconds"), label="forecast_lead_seconds"
        ),
        "reference_arrival_lag_s": _finite_number(
            evaluation.get("reference_arrival_lag_seconds"),
            label="reference_arrival_lag_seconds",
        ),
        "evaluation_lag_s": _finite_number(
            evaluation.get("evaluation_lag_seconds"), label="evaluation_lag_seconds"
        ),
        "source_to_inference_s": (
            _parse_timestamp(inference_time, label="inference_time")
            - _parse_timestamp(source_retrieved_at, label="source_retrieved_at")
        ).total_seconds(),
        "inference_to_persist_s": (
            _parse_timestamp(persisted_at, label="persisted_at")
            - _parse_timestamp(inference_time, label="inference_time")
        ).total_seconds(),
        "model_prediction_c": model_prediction,
        "persistence_prediction_c": persistence_prediction,
        "reference_c": reference,
        "model_error_c": model_error,
        "model_abs_error_c": _finite_number(
            evaluation.get("model_absolute_error_c"), label="model_absolute_error_c"
        ),
        "persistence_error_c": persistence_error,
        "persistence_abs_error_c": _finite_number(
            evaluation.get("persistence_absolute_error_c"),
            label="persistence_absolute_error_c",
        ),
        "humidity_pct": evaluation.get("humidity_pct"),
        "precipitation_mm": evaluation.get("precipitation_mm"),
        "pressure_hpa": evaluation.get("pressure_hpa"),
        "wind_speed_kmh": evaluation.get("wind_speed_kmh"),
        "wind_gust_kmh": evaluation.get("wind_gust_kmh"),
        "weather_code": evaluation.get("weather_code"),
        "provider_model": str(forecast.get("provider_model")),
        "model_sha256": str(evaluation.get("model_sha256")),
        "feature_list_sha256": str(evaluation.get("feature_list_sha256")),
        "evaluation_id": str(evaluation.get("evaluation_id")),
        "forecast_id": str(evaluation.get("forecast_id")),
        "reference_event_id": str(evaluation.get("target_reference_event_id")),
    }


def _metric_summary(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    source_rows = [
        {
            **row,
            "model_prediction_temperature_c": row["model_prediction_c"],
            "persistence_prediction_temperature_c": row["persistence_prediction_c"],
            "reference_temperature_c": row["reference_c"],
        }
        for row in rows
    ]
    calculated = calculate_metrics(source_rows)
    return {
        "n": calculated["sample_count"],
        "model": {
            "mae_c": calculated["model_mae"],
            "rmse_c": calculated["model_rmse"],
            "bias_c": calculated["model_bias"],
            "r2": calculated["model_r2"],
        },
        "persistence": {
            "mae_c": calculated["persistence_mae"],
            "rmse_c": calculated["persistence_rmse"],
            "bias_c": calculated["persistence_bias"],
            "r2": calculated["persistence_r2"],
        },
        "improvement": {
            "mae_c": calculated["mae_improvement_c"],
            "mae_pct": calculated["mae_improvement_pct"],
            "rmse_c": calculated["rmse_improvement_c"],
            "rmse_pct": calculated["rmse_improvement_pct"],
            "mae_skill": calculated["mae_skill"],
        },
        "distributions": calculated["distributions"],
    }


def _assert_metric_close(actual: Any, expected: Any, *, label: str) -> None:
    if actual is None or expected is None:
        if actual is not None or expected is not None:
            raise EvidenceError(f"Metric parity failed for {label}: {actual!r} != {expected!r}")
        return
    if not math.isclose(
        float(actual), float(expected), rel_tol=1e-10, abs_tol=METRIC_ABS_TOLERANCE
    ):
        raise EvidenceError(f"Metric parity failed for {label}: {actual!r} != {expected!r}")


def _verify_published_metrics(
    summary: Mapping[str, Any],
    published: Mapping[str, Any],
    official_locations: Mapping[str, Any],
    official_hours: Mapping[str, Any],
) -> None:
    expected_n = published.get("valid_evaluations")
    if summary["n"] != expected_n or summary["n"] != EXPECTED_SLOT_COUNT:
        raise EvidenceError("Recomputed metric denominator does not match the official cohort.")
    for model_key, export_key in (("xgboost", "model"), ("persistence", "persistence")):
        original = published.get(model_key)
        calculated = summary.get(export_key)
        if not isinstance(original, dict) or not isinstance(calculated, dict):
            raise EvidenceError(f"Published metric group is missing: {model_key}")
        for source_field, target_field in (
            ("mae_c", "mae_c"),
            ("rmse_c", "rmse_c"),
            ("bias_c", "bias_c"),
            ("r2", "r2"),
        ):
            _assert_metric_close(
                calculated[target_field],
                original.get(source_field),
                label=f"{model_key}.{source_field}",
            )
    skill = published.get("skill_vs_persistence", {})
    for source_field, target_field in (
        ("mae_improvement_c", "mae_c"),
        ("mae_improvement_pct", "mae_pct"),
        ("rmse_reduction_c", "rmse_c"),
        ("rmse_reduction_pct", "rmse_pct"),
    ):
        _assert_metric_close(
            summary["improvement"][target_field],
            skill.get(source_field),
            label=f"skill_vs_persistence.{source_field}",
        )
    if len(official_locations) != EXPECTED_LOCATION_COUNT:
        raise EvidenceError("Official per-location metrics do not contain 63 locations.")
    if len(official_hours) != EXPECTED_TARGET_HOURS:
        raise EvidenceError("Official per-hour metrics do not contain 168 target hours.")


def _load_parquet_parts(
    captured: Mapping[str, bytes],
    checksum_manifest: Mapping[str, Any],
) -> list[dict[str, Any]]:
    if pa is None or pq is None:
        raise EvidenceError(
            "PyArrow is required to reconcile the official Parquet evidence."
        ) from _PYARROW_IMPORT_ERROR
    part_paths = [
        str(entry["path"])
        for entry in checksum_manifest["files"]
        if str(entry.get("path", "")).startswith("prospective_evaluations.parquet/part-")
        and str(entry.get("path", "")).endswith(".parquet")
    ]
    if not part_paths:
        raise EvidenceError("No Parquet data parts are declared by checksums.json.")
    tables = []
    for relative in sorted(part_paths):
        member_name = COHORT_RESULTS_PREFIX + relative
        raw = captured.get(member_name)
        if raw is None:
            raise EvidenceError(f"A checksummed Parquet part was not captured: {relative}")
        try:
            tables.append(pq.read_table(io.BytesIO(raw)))
        except Exception as exc:
            raise EvidenceError(f"Cannot decode Parquet part {relative}: {exc}") from exc
    table = pa.concat_tables(tables, promote_options="default")
    required_fields = {
        "cohort_id",
        "forecast_id",
        "evaluation_id",
        "location_id",
        "feature_time",
        "target_time",
        "inference_time",
        "forecast_persisted_at",
        "issuance_boundary",
        "issuance_latency_seconds",
        "forecast_lead_seconds",
        "model_prediction_temperature_c",
        "persistence_prediction_temperature_c",
        "reference_temperature_c",
        "model_error_c",
        "persistence_error_c",
        "model_absolute_error_c",
        "persistence_absolute_error_c",
        "model_squared_error_c2",
        "persistence_squared_error_c2",
        "model_id",
        "model_sha256",
        "feature_set_id",
        "feature_list_sha256",
        "feature_count",
        "provider",
        "provider_model",
        "execution_origin",
        "evaluation_mode",
        "reference_event_id",
        "reference_ingestion_time",
        "reference_arrival_lag_seconds",
        "evaluation_time",
        "evaluation_lag_seconds",
        "status",
        "invalid_reason",
    }
    missing_fields = required_fields.difference(table.column_names)
    if missing_fields:
        raise EvidenceError(f"Parquet schema is missing required columns: {sorted(missing_fields)}")
    if table.num_rows != EXPECTED_SLOT_COUNT:
        raise EvidenceError(
            f"Parquet has {table.num_rows} rows; expected {EXPECTED_SLOT_COUNT}."
        )
    return table.to_pylist()


def _load_location_catalog(location_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
    path = REPOSITORY_ROOT / "historical" / "locations.json"
    try:
        entries = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise EvidenceError(f"Cannot load verified location catalog: {exc}") from exc
    requested = set(map(str, location_ids))
    catalog: dict[str, dict[str, Any]] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        location_id = str(entry.get("location_id", ""))
        memberships = entry.get("dataset_memberships", [])
        if location_id not in requested or "NATIONWIDE_63" not in memberships:
            continue
        lat = _finite_number(entry.get("latitude"), label=f"{location_id}.latitude")
        lon = _finite_number(entry.get("longitude"), label=f"{location_id}.longitude")
        if not -90 <= lat <= 90 or not -180 <= lon <= 180:
            raise EvidenceError(f"Invalid coordinates for location {location_id}.")
        catalog[location_id] = {
            "location_id": location_id,
            "name": str(entry.get("name") or location_id),
            "province_name": str(entry.get("province_name") or entry.get("name") or location_id),
            "latitude": lat,
            "longitude": lon,
            "timezone": str(entry.get("timezone") or "UTC"),
            "coordinate_source": str(entry.get("coordinate_source") or "unknown"),
        }
    if set(catalog) != requested:
        raise EvidenceError(
            "Location catalog does not exactly match frozen cohort IDs; "
            f"missing={sorted(requested.difference(catalog))[:5]}, "
            f"extra={sorted(set(catalog).difference(requested))[:5]}"
        )
    return catalog


def _metric_fields(metric: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "n": metric["n"],
        "xgboost_mae_c": metric["model"]["mae_c"],
        "xgboost_rmse_c": metric["model"]["rmse_c"],
        "xgboost_bias_c": metric["model"]["bias_c"],
        "xgboost_r2": metric["model"]["r2"],
        "persistence_mae_c": metric["persistence"]["mae_c"],
        "persistence_rmse_c": metric["persistence"]["rmse_c"],
        "persistence_bias_c": metric["persistence"]["bias_c"],
        "persistence_r2": metric["persistence"]["r2"],
        "mae_improvement_c": metric["improvement"]["mae_c"],
        "mae_improvement_pct": metric["improvement"]["mae_pct"],
        "rmse_improvement_c": metric["improvement"]["rmse_c"],
        "rmse_improvement_pct": metric["improvement"]["rmse_pct"],
    }


def _build_summaries(
    rows: Sequence[Mapping[str, Any]],
    manifest: Mapping[str, Any],
    cohort_status: Mapping[str, Any],
    published_metrics: Mapping[str, Any],
    issuance_slo: Mapping[str, Any],
    official_location_metrics: Mapping[str, Any],
    official_hour_metrics: Mapping[str, Any],
    location_catalog: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    target_times = [_iso_utc(value, label="target time") for value in manifest["target_times"]]
    location_ids = [str(value) for value in manifest["canonical_locations"]]
    by_hour: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    by_location: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    status_counts = Counter()
    for row in rows:
        by_hour[row["target_time"]].append(row)
        by_location[row["location_id"]].append(row)
        status_counts[row["status"]] += 1

    overall_metric = _metric_summary(rows)
    if overall_metric["n"] != EXPECTED_SLOT_COUNT:
        raise EvidenceError("Metric engine excluded one or more official evaluation rows.")

    official_locations = {
        str(item["location_id"]): item
        for item in official_location_metrics.get("locations", [])
    }
    official_hours = {
        _iso_utc(item["target_time"], label="official hourly target"):
        item
        for item in official_hour_metrics.get("hours", [])
    }
    _verify_published_metrics(
        overall_metric,
        published_metrics,
        official_locations,
        official_hours,
    )

    hourly: list[dict[str, Any]] = []
    location_hour_counts: dict[str, list[str]] = {location_id: [] for location_id in location_ids}
    hourly_by_location: dict[str, dict[str, Any]] = {}
    for target_time in target_times:
        group = sorted(by_hour[target_time], key=lambda row: row["location_id"])
        if len(group) != EXPECTED_LOCATION_COUNT:
            raise EvidenceError(f"Target hour {target_time} does not have 63 rows.")
        metric = _metric_summary(group)
        official = official_hours.get(target_time)
        if official is None or official.get("valid_evaluations") != EXPECTED_LOCATION_COUNT:
            raise EvidenceError(f"Official hourly evidence missing at {target_time}.")
        for field, calculated in (
            ("xgboost_mae_c", metric["model"]["mae_c"]),
            ("persistence_mae_c", metric["persistence"]["mae_c"]),
            ("xgboost_rmse_c", metric["model"]["rmse_c"]),
            ("persistence_rmse_c", metric["persistence"]["rmse_c"]),
            ("xgboost_bias_c", metric["model"]["bias_c"]),
        ):
            _assert_metric_close(calculated, official.get(field), label=f"hour {target_time} {field}")
        max_latency = max(float(row["issuance_latency_s"]) for row in group)
        slo_passed = max_latency <= float(issuance_slo["target_seconds"])
        official_slo = next(
            (item for item in issuance_slo.get("hours", [])
             if _iso_utc(item.get("target_time"), label="issuance target") == target_time),
            None,
        )
        if (
            official_slo is None
            or bool(official_slo.get("all_63_forecasts_persisted_within_60_seconds")) != slo_passed
            or not math.isclose(
                max_latency,
                float(official_slo.get("last_all_63_persisted_latency_seconds")),
                rel_tol=1e-10,
                abs_tol=1e-9,
            )
        ):
            raise EvidenceError(f"Issuance SLO source does not reconcile at {target_time}.")
        hour_record = {
            "target_time": target_time,
            "expected_slots": EXPECTED_LOCATION_COUNT,
            "forecast_present": len(group),
            "evaluated": metric["n"],
            "status_counts": {"EVALUATED": metric["n"]},
            **_metric_fields(metric),
            "issuance_latency_p95_s": official_slo.get("p95_forecast_persisted_latency_seconds"),
            "issuance_latency_max_s": max_latency,
            "issuance_slo_passed": slo_passed,
        }
        hourly.append(hour_record)
        for row in group:
            location_hour_counts[row["location_id"]].append(row["status"])
            hourly_by_location.setdefault(row["location_id"], {})[target_time] = row["status"]

    for location_id, group in by_location.items():
        metric = _metric_summary(group)
        official = official_locations.get(location_id)
        if official is None or official.get("valid_evaluation_count") != EXPECTED_TARGET_HOURS:
            raise EvidenceError(f"Official per-location evidence missing for {location_id}.")
        _assert_metric_close(
            metric["model"]["mae_c"], official.get("xgboost_mae_c"),
            label=f"location {location_id} xgboost MAE",
        )
        _assert_metric_close(
            metric["persistence"]["mae_c"], official.get("persistence_mae_c"),
            label=f"location {location_id} persistence MAE",
        )

    location_rows: list[dict[str, Any]] = []
    location_wins = 0
    for location_id in location_ids:
        group = by_location[location_id]
        metric = _metric_summary(group)
        status_by_hour = [
            hourly_by_location[location_id][target_time] for target_time in target_times
        ]
        if len(status_by_hour) != EXPECTED_TARGET_HOURS:
            raise EvidenceError(f"Coverage heatmap is incomplete for {location_id}.")
        wins = metric["model"]["mae_c"] < metric["persistence"]["mae_c"]
        location_wins += int(wins)
        location_rows.append(
            {
                **location_catalog[location_id],
                "expected_slots": EXPECTED_TARGET_HOURS,
                "forecast_present": len(group),
                "evaluated": metric["n"],
                "status_counts": {"EVALUATED": metric["n"]},
                "status_by_hour": status_by_hour,
                "beats_persistence_on_mae": wins,
                "mae_skill": metric["improvement"]["mae_skill"],
                **_metric_fields(metric),
            }
        )

    hour_wins = sum(
        1 for item in hourly
        if item["xgboost_mae_c"] < item["persistence_mae_c"]
    )
    if location_wins != published_metrics.get("locations_better_equal_worse", {}).get("better"):
        raise EvidenceError("Per-location win count differs from published prospective metrics.")
    if hour_wins != published_metrics.get("target_hours_better_equal_worse", {}).get("better"):
        raise EvidenceError("Per-hour win count differs from published prospective metrics.")
    if location_wins != 44 or hour_wins != 80:
        raise EvidenceError("Location/hour skill parity differs from the expected official evidence.")

    summary = {
        "cohort": {
            "run_id": EXPECTED_RUN_ID,
            "cohort_id": EXPECTED_COHORT_ID,
            "protocol_id": EXPECTED_PROTOCOL,
            "status": "FINALIZED",
            "classification": "COMPLETE_10584",
            "target_start_utc": EXPECTED_TARGET_START,
            "target_end_utc": EXPECTED_TARGET_END,
            "target_hours": EXPECTED_TARGET_HOURS,
            "locations": EXPECTED_LOCATION_COUNT,
            "expected_slots": EXPECTED_SLOT_COUNT,
            "forecast_present_slots": EXPECTED_SLOT_COUNT,
            "evaluated_slots": status_counts.get("EVALUATED", 0),
            "missing_slots": EXPECTED_SLOT_COUNT - status_counts.get("EVALUATED", 0),
        },
        "model_contract": {
            "model_id": EXPECTED_MODEL_ID,
            "model_sha256": EXPECTED_MODEL_SHA256,
            "feature_count": EXPECTED_FEATURE_COUNT,
            "feature_list_sha256": EXPECTED_FEATURE_SHA256,
            "provider": "Open-Meteo",
            "provider_model": EXPECTED_PROVIDER_MODEL,
            "forecast_horizon_hours": EXPECTED_HORIZON_HOURS,
            "execution_origin": "LIVE_PROSPECTIVE",
        },
        "population": {
            "n": overall_metric["n"],
            "expected_slots": EXPECTED_SLOT_COUNT,
            "formula_scope": "same paired EVALUATED rows for XGBoost and Persistence",
            "status_counts": dict(sorted(status_counts.items())),
        },
        "metrics": {
            **overall_metric,
            "location_wins": location_wins,
            "location_total": EXPECTED_LOCATION_COUNT,
            "hour_wins": hour_wins,
            "hour_total": EXPECTED_TARGET_HOURS,
        },
        "science": {
            "signed_error": "prediction - reference; positive means a warmer prediction",
            "improvement": "persistence error - XGBoost error; positive means XGBoost is lower",
            "reference_semantics": published_metrics.get("reference_semantics"),
            "offline_target_semantics": published_metrics.get("offline_target_semantics"),
            "interpretation_limit": (
                "Seven-day prospective evaluation against a later operational Open-Meteo "
                "ECMWF IFS model product; not station-observed ground truth and not evidence "
                "of long-term nationwide superiority."
            ),
        },
        "operational": {
            "issuance_slo_target_seconds": issuance_slo.get("target_seconds"),
            "issuance_cycles_passed": sum(1 for item in hourly if item["issuance_slo_passed"]),
            "issuance_cycles_total": len(hourly),
            "microbatch_update_count": cohort_status.get("microbatch_update_count"),
            "restart_count": cohort_status.get("restart_count"),
            "outage_count": len(cohort_status.get("outages", [])),
            "last_update_at": cohort_status.get("last_update_at"),
            "finalized_at": cohort_status.get("finalized_at"),
            "pipeline_data_validity": published_metrics.get("pipeline_data_validity"),
        },
    }
    return summary, hourly, location_rows


def _json_bytes(value: Any) -> bytes:
    try:
        text = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise EvidenceError(f"Analytics artifact contains a non-JSON value: {exc}") from exc
    return (text + "\n").encode("utf-8")


def _distribution_histogram(rows: Sequence[Mapping[str, Any]], field: str) -> dict[str, Any]:
    values = [float(row[field]) for row in rows if row.get(field) is not None]
    if not values:
        return {"field": field, "unit": "degC", "bin_width": 0.25, "bins": []}
    width = 0.25
    start = math.floor(min(values) / width) * width
    end = math.ceil(max(values) / width) * width
    if end <= start:
        end = start + width
    count = max(1, int(round((end - start) / width)))
    bins = [0] * count
    for value in values:
        index = min(count - 1, max(0, int((value - start) / width)))
        bins[index] += 1
    return {
        "field": field,
        "unit": "degC",
        "bin_width": width,
        "sample_count": len(values),
        "bins": [
            {
                "from_c": round(start + index * width, 3),
                "to_c": round(start + (index + 1) * width, 3),
                "count": value,
            }
            for index, value in enumerate(bins)
        ],
    }


def _build_evidence_package(archive: Path) -> tuple[dict[str, bytes], dict[str, Any]]:
    if not archive.is_file():
        raise EvidenceError(f"Source evidence archive does not exist: {archive}")
    archive_hash = sha256_file(archive)
    if archive_hash != EXPECTED_ARCHIVE_SHA256:
        raise EvidenceError(
            "Source archive SHA-256 differs from the approved evidence package: "
            f"{archive_hash}"
        )

    archive_members, expanded_bytes = _validate_archive_members(archive)
    checksums_member = COHORT_RESULTS_PREFIX + "checksums.json"
    if checksums_member not in archive_members:
        raise EvidenceError("Official checksum manifest is missing from the archive.")
    checksums = _read_json_member(archive, checksums_member)
    checksum_paths = {str(item["path"]) for item in checksums.get("files", []) if isinstance(item, dict) and "path" in item}
    parquet_members = {
        COHORT_RESULTS_PREFIX + relative
        for relative in checksum_paths
        if relative.startswith("prospective_evaluations.parquet/part-")
        and relative.endswith(".parquet")
    }
    capture_members = {
        COHORT_RESULTS_PREFIX + name
        for name in (
            "cohort_manifest.json",
            "cohort_status.json",
            "prospective_metrics.json",
            "model_contract_validation.json",
            "provenance_validation.json",
            "duplicate_validation.json",
            "provider_contract_validation.json",
            "issuance_slo.json",
            "per_location_metrics.json",
            "per_target_hour_metrics.json",
            "runtime_summary.json",
            "delayed_era5_manifest.json",
            "checksums.json",
        )
    } | parquet_members | {COHORT_STATE_MEMBER}
    if not capture_members.issubset(archive_members):
        missing = sorted(capture_members.difference(archive_members))
        raise EvidenceError(f"Required official cohort artifacts are missing: {missing[:10]}")

    captured, integrity = _verify_checksums_and_capture(
        archive,
        archive_members,
        checksums,
        capture_members,
    )
    source_manifest = _json_object(captured[COHORT_RESULTS_PREFIX + "cohort_manifest.json"], "cohort_manifest.json")
    cohort_status = _json_object(captured[COHORT_RESULTS_PREFIX + "cohort_status.json"], "cohort_status.json")
    published_metrics = _json_object(captured[COHORT_RESULTS_PREFIX + "prospective_metrics.json"], "prospective_metrics.json")
    model_contract = _json_object(captured[COHORT_RESULTS_PREFIX + "model_contract_validation.json"], "model_contract_validation.json")
    provenance_validation = _json_object(captured[COHORT_RESULTS_PREFIX + "provenance_validation.json"], "provenance_validation.json")
    duplicate_validation = _json_object(captured[COHORT_RESULTS_PREFIX + "duplicate_validation.json"], "duplicate_validation.json")
    provider_contract = _json_object(captured[COHORT_RESULTS_PREFIX + "provider_contract_validation.json"], "provider_contract_validation.json")
    issuance_slo = _json_object(captured[COHORT_RESULTS_PREFIX + "issuance_slo.json"], "issuance_slo.json")
    official_location_metrics = _json_object(captured[COHORT_RESULTS_PREFIX + "per_location_metrics.json"], "per_location_metrics.json")
    official_hour_metrics = _json_object(captured[COHORT_RESULTS_PREFIX + "per_target_hour_metrics.json"], "per_target_hour_metrics.json")
    runtime_summary = _json_object(captured[COHORT_RESULTS_PREFIX + "runtime_summary.json"], "runtime_summary.json")
    delayed_era5 = _json_object(captured[COHORT_RESULTS_PREFIX + "delayed_era5_manifest.json"], "delayed_era5_manifest.json")
    source_state = _json_object(captured[COHORT_STATE_MEMBER], "cohort_state.json")

    target_times = _validate_manifest(source_manifest, cohort_status)
    _validate_model_contract(model_contract)
    if source_state.get("manifest") != source_manifest:
        raise EvidenceError("Final cohort state does not preserve the exact frozen manifest.")
    if source_state.get("status") != "FINALIZED":
        raise EvidenceError("Source cohort state is not FINALIZED.")
    if source_state.get("restart_count") != cohort_status.get("restart_count"):
        raise EvidenceError("Cohort restart_count differs between state and status evidence.")
    if provenance_validation.get("status") != "PASS" or provenance_validation.get("invalid_provenance_slots") != 0:
        raise EvidenceError("Official provenance validation is not clean.")
    if duplicate_validation.get("status") != "PASS" or any(
        value != 0 for key, value in duplicate_validation.items() if key.startswith("duplicate_")
    ):
        raise EvidenceError("Official duplicate validation is not clean.")
    if provider_contract.get("status") != "PASS":
        raise EvidenceError("Official provider contract validation is not PASS.")
    if delayed_era5.get("status") not in {"PREPARED_NOT_FETCHED", "NOT_FETCHED"}:
        raise EvidenceError("Unexpected ERA5 artifact state; refusing to mislabel reference semantics.")

    parquet_rows = _load_parquet_parts(captured, checksums)
    state_slots = source_state.get("slots")
    if not isinstance(state_slots, dict) or len(state_slots) != EXPECTED_SLOT_COUNT:
        raise EvidenceError("Final cohort state does not contain exactly 10,584 slot records.")
    state_by_key: dict[tuple[str, str], Mapping[str, Any]] = {}
    for slot in state_slots.values():
        if not isinstance(slot, dict):
            raise EvidenceError("Malformed final cohort state slot.")
        key = _slot_key(slot.get("location_id"), slot.get("target_time"))
        if key in state_by_key:
            raise EvidenceError(f"Duplicate logical slot in cohort state: {key}.")
        state_by_key[key] = slot
    state_grid = validate_slot_grid(target_times, source_manifest["canonical_locations"], state_by_key.values())
    parquet_grid = validate_slot_grid(target_times, source_manifest["canonical_locations"], parquet_rows)
    if set(state_grid) != set(parquet_grid):
        raise EvidenceError("Parquet logical slot set differs from final cohort state.")

    normalized_rows: list[dict[str, Any]] = []
    for key, parquet_row in parquet_grid.items():
        state_slot = state_grid[key]
        if str(parquet_row.get("status")) != "EVALUATED":
            raise EvidenceError(f"Official Parquet row is not EVALUATED: {key}.")
        _validate_forecast_state(parquet_row, state_slot)
        normalized_rows.append(_make_dashboard_row(parquet_row, state_slot))
    if len({row["evaluation_id"] for row in normalized_rows}) != EXPECTED_SLOT_COUNT:
        raise EvidenceError("Official evaluation_id values are not unique.")
    if len({row["forecast_id"] for row in normalized_rows}) != EXPECTED_SLOT_COUNT:
        raise EvidenceError("Official forecast_id values are not unique.")

    location_catalog = _load_location_catalog(source_manifest["canonical_locations"])
    summary, hourly, locations = _build_summaries(
        normalized_rows,
        source_manifest,
        cohort_status,
        published_metrics,
        issuance_slo,
        official_location_metrics,
        official_hour_metrics,
        location_catalog,
    )
    if issuance_slo.get("cycles_passed") != 0 or issuance_slo.get("cycles_failed") != EXPECTED_TARGET_HOURS:
        raise EvidenceError("Official issuance SLO does not reconcile to 0/168.")
    if runtime_summary.get("run_id") != EXPECTED_RUN_ID or runtime_summary.get("cohort_id") != EXPECTED_COHORT_ID:
        raise EvidenceError("Runtime summary identity differs from the frozen cohort.")
    summary["operational"].update(
        {
            "runtime_summary_status": "VERIFIED",
            "restart_count": runtime_summary.get("restart_count"),
            "microbatch_update_count": runtime_summary.get("microbatch_update_count"),
            "outage_count": len(runtime_summary.get("outages", [])),
            "collector_error_count": len(runtime_summary.get("collector_errors", [])),
        }
    )
    summary["science"]["offline_target_semantics"] = delayed_era5.get("status")

    integrity_report = {
        **integrity,
        "archive_sha256": EXPECTED_ARCHIVE_SHA256,
        "archive_bytes": archive.stat().st_size,
        "archive_files": len(archive_members),
        "expanded_bytes": expanded_bytes,
        "core_scientific_files": "PASS",
        "parquet_state_reconciliation": {
            "parquet_rows": len(parquet_rows),
            "state_slots": len(state_slots),
            "matching_logical_slots": len(parquet_grid),
            "matching_row_content": len(normalized_rows),
            "status_counts": {"EVALUATED": len(normalized_rows)},
        },
        "source_state_sha256": sha256_bytes(captured[COHORT_STATE_MEMBER]),
        "checksums_manifest_sha256": sha256_bytes(captured[COHORT_RESULTS_PREFIX + "checksums.json"]),
        "verified_contract": {
            "run_id": EXPECTED_RUN_ID,
            "cohort_id": EXPECTED_COHORT_ID,
            "protocol_id": EXPECTED_PROTOCOL,
            "model_sha256": EXPECTED_MODEL_SHA256,
            "feature_list_sha256": EXPECTED_FEATURE_SHA256,
            "provider_model": EXPECTED_PROVIDER_MODEL,
            "forecast_horizon_hours": EXPECTED_HORIZON_HOURS,
        },
    }

    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in normalized_rows:
        target_date = row["target_time"][:10]
        groups[target_date].append(row)
    artifacts: dict[str, bytes] = {
        "summary.json": _json_bytes(summary),
        "hourly.json": _json_bytes({"hours": hourly}),
        "locations.json": _json_bytes({"locations": locations, "target_times": target_times}),
        "integrity.json": _json_bytes(integrity_report),
        "error-distributions.json": _json_bytes(
            {
                "model_error": _distribution_histogram(normalized_rows, "model_error_c"),
                "persistence_error": _distribution_histogram(normalized_rows, "persistence_error_c"),
                "model_absolute_error": _distribution_histogram(normalized_rows, "model_abs_error_c"),
                "persistence_absolute_error": _distribution_histogram(normalized_rows, "persistence_abs_error_c"),
            }
        ),
    }
    for target_date, group in sorted(groups.items()):
        artifacts[f"partitions/{target_date}.json"] = _json_bytes(
            {"target_date_utc": target_date, "row_count": len(group), "rows": group}
        )

    source_files = {
        "cohort_manifest.json": captured[COHORT_RESULTS_PREFIX + "cohort_manifest.json"],
        "cohort_status.json": captured[COHORT_RESULTS_PREFIX + "cohort_status.json"],
        "prospective_metrics.json": captured[COHORT_RESULTS_PREFIX + "prospective_metrics.json"],
        "model_contract_validation.json": captured[COHORT_RESULTS_PREFIX + "model_contract_validation.json"],
        "checksums.json": captured[COHORT_RESULTS_PREFIX + "checksums.json"],
    }
    artifact_checksums = {
        name: {"bytes": len(data), "sha256": sha256_bytes(data)}
        for name, data in sorted(artifacts.items())
    }
    artifacts["checksums.json"] = _json_bytes(
        {
            "algorithm": "sha256",
            "artifacts": artifact_checksums,
            "source_archive_sha256": EXPECTED_ARCHIVE_SHA256,
        }
    )
    source_hashes = {
        name: {"bytes": len(data), "sha256": sha256_bytes(data)}
        for name, data in sorted(source_files.items())
    }
    package_seed = (
        EXPECTED_COHORT_ID + "|" + EXPECTED_ARCHIVE_SHA256 + "|" + sha256_bytes(_json_bytes(artifact_checksums))
    ).encode("utf-8")
    package_id = hashlib.sha256(package_seed).hexdigest()[:20]
    manifest_payload = {
        "schema_version": "weather-dashboard-analytics/v1",
        "package_id": package_id,
        "cohort_id": EXPECTED_COHORT_ID,
        "run_id": EXPECTED_RUN_ID,
        "generated_at_utc": datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "source": {
            "archive_sha256": EXPECTED_ARCHIVE_SHA256,
            "checksums_manifest_sha256": integrity_report["checksums_manifest_sha256"],
            "source_files": source_hashes,
        },
        "dimensions": {
            "target_hours": EXPECTED_TARGET_HOURS,
            "locations": EXPECTED_LOCATION_COUNT,
            "expected_slots": EXPECTED_SLOT_COUNT,
            "evaluated_slots": len(normalized_rows),
        },
        "artifacts": {
            name: {"bytes": len(data), "sha256": sha256_bytes(data)}
            for name, data in sorted(artifacts.items())
        },
    }
    artifacts["manifest.json"] = _json_bytes(manifest_payload)
    return artifacts, manifest_payload


def _verify_existing_package(path: Path, expected_artifacts: Mapping[str, bytes]) -> bool:
    if not path.is_dir():
        return False
    actual_files = {
        candidate.relative_to(path).as_posix()
        for candidate in path.rglob("*")
        if candidate.is_file()
    }
    if actual_files != set(expected_artifacts):
        return False
    for name, expected_bytes in expected_artifacts.items():
        candidate = path / PurePosixPath(name)
        if not candidate.is_file():
            return False
        actual_bytes = candidate.read_bytes()
        if name == "manifest.json":
            try:
                actual_manifest = json.loads(actual_bytes)
                expected_manifest = json.loads(expected_bytes)
            except (UnicodeDecodeError, json.JSONDecodeError):
                return False
            # Build time is intentionally recorded but excluded from scientific
            # content identity, so a repeat build is idempotent and immutable.
            actual_manifest.pop("generated_at_utc", None)
            expected_manifest.pop("generated_at_utc", None)
            if actual_manifest != expected_manifest:
                return False
        elif actual_bytes != expected_bytes:
            return False
    return True


def build_dashboard_package(
    archive_path: Path = DEFAULT_ARCHIVE,
    output_root: Path = DEFAULT_OUTPUT_ROOT,
) -> Path:
    """Verify the official archive and atomically write an immutable JSON package."""
    archive_path = archive_path.resolve()
    output_root = output_root.resolve()
    artifacts, manifest = _build_evidence_package(archive_path)
    destination = output_root / manifest["package_id"]
    if destination.exists():
        if _verify_existing_package(destination, artifacts):
            return destination
        raise EvidenceError(
            f"Immutable package destination already exists with different content: {destination}"
        )
    output_root.mkdir(parents=True, exist_ok=True)
    temporary = Path(
        tempfile.mkdtemp(prefix=f".{manifest['package_id']}-", dir=output_root)
    )
    try:
        for name, content in artifacts.items():
            relative = PurePosixPath(name)
            if not _safe_member_name(relative.as_posix()):
                raise EvidenceError(f"Unsafe generated artifact path: {name}")
            target = temporary.joinpath(*relative.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as stream:
                stream.write(content)
        try:
            temporary.rename(destination)
        except FileExistsError:
            if _verify_existing_package(destination, artifacts):
                shutil.rmtree(temporary)
                return destination
            raise EvidenceError("Immutable package was concurrently created with different content.")
    except Exception:
        if temporary.exists():
            shutil.rmtree(temporary)
        raise
    return destination


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify the frozen 168-hour evidence and build dashboard JSON artifacts."
    )
    parser.add_argument("--archive", type=Path, default=DEFAULT_ARCHIVE)
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        output = build_dashboard_package(args.archive, args.output_root)
    except EvidenceError as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "status": "PASS",
                "package_path": str(output),
                "package_id": output.name,
                "source_archive_sha256": EXPECTED_ARCHIVE_SHA256,
                "cohort_id": EXPECTED_COHORT_ID,
                "expected_slots": EXPECTED_SLOT_COUNT,
                "evaluated_slots": EXPECTED_SLOT_COUNT,
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
