"""Verify and publish immutable live weather snapshots to a private R2 bucket."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import time
from typing import Any, Callable, Mapping
from urllib.parse import urlparse


RUN_ID = "20261128T184335Z-dashboard-live-t2h"
TOPIC = "weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1"
MODEL_ID = "WEATHER_XGBOOST_GLOBAL_T2H_V1_1"
MODEL_SHA256 = "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a"
FEATURE_SET_ID = "WEATHER_FORECAST_FE_T2H_V1_1"
FEATURE_LIST_SHA256 = "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2"
PROVIDER_ENDPOINT = "https://api.open-meteo.com/v1/forecast"
SNAPSHOT_CONTRACT = "weather-live-forecast-snapshot/v1"
MANIFEST_CONTRACT = "weather-live-forecast-manifest/v1"
POINTER_CONTRACT = "weather-live-forecast-pointer/v1"
STATUS_CONTRACT = "weather-live-delivery-status/v1"
MAX_POINTER_BYTES = 16_384
MAX_MANIFEST_BYTES = 32_768
MAX_SNAPSHOT_BYTES = 16_000_000
MAX_STATUS_BYTES = 16_384
SNAPSHOT_ID_PATTERN = re.compile(r"^delta-v(?P<version>\d+)-[a-f0-9]{20}$")
SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")
FORECAST_FIELDS = {
    "forecast_id",
    "run_id",
    "location_id",
    "feature_time_utc",
    "target_time_utc",
    "inference_time_utc",
    "forecast_persisted_at_utc",
    "source_timestamp_utc",
    "source_retrieved_at_utc",
    "prediction_temperature_c",
    "forecast_horizon_hours",
    "forecast_horizon_seconds",
    "forecast_lead_seconds",
    "model_id",
    "model_sha256",
    "feature_set_id",
    "feature_list_sha256",
    "feature_count",
    "provider",
    "provider_endpoint",
    "provider_model",
    "source",
    "source_event_id",
    "persistence_receipt_kind",
    "persistence_record_sha256",
    "minimum_useful_lead_seconds",
    "minimum_useful_lead_met",
}
SOURCE_FIELDS = {
    "snapshot_origin",
    "execution_origin",
    "topic",
    "provider",
    "provider_endpoint",
    "provider_model",
    "reference_semantics",
}
MODEL_FIELDS = {
    "model_id",
    "model_sha256",
    "feature_set_id",
    "feature_list_sha256",
    "feature_count",
    "forecast_horizon_hours",
}
FRESHNESS_FIELDS = {
    "max_age_seconds",
    "source_age_seconds_at_export",
    "source_retrieval_age_seconds_at_export",
    "state_at_export",
}


class R2PublishError(RuntimeError):
    def __init__(self, category: str, message: str, *, retry_count: int = 0):
        super().__init__(message)
        self.category = category
        self.retry_count = retry_count


@dataclass(frozen=True)
class VerifiedSnapshot:
    root: Path
    pointer: dict[str, Any]
    pointer_bytes: bytes
    manifest: dict[str, Any]
    manifest_bytes: bytes
    snapshot: dict[str, Any]
    snapshot_bytes: bytes

    @property
    def delta_version(self) -> int:
        return int(self.pointer["delta_table_version"])

    @property
    def snapshot_id(self) -> str:
        return str(self.pointer["snapshot_id"])

    @property
    def snapshot_sha256(self) -> str:
        return str(self.manifest["snapshot_sha256"])

    @property
    def manifest_sha256(self) -> str:
        return hashlib.sha256(self.manifest_bytes).hexdigest()

    @property
    def snapshot_key(self) -> str:
        return f"weather/live/{RUN_ID}/snapshots/{self.snapshot_id}/snapshot.json"

    @property
    def manifest_key(self) -> str:
        return f"weather/live/{RUN_ID}/snapshots/{self.snapshot_id}/manifest.json"

    @property
    def pointer_key(self) -> str:
        return f"weather/live/{RUN_ID}/current.json"


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _read_regular_file(root: Path, relative: str, max_bytes: int) -> bytes:
    root = root.resolve(strict=True)
    target = root / relative
    resolved = target.resolve(strict=True)
    if root not in resolved.parents:
        raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "snapshot artifact path escaped run directory")
    info = target.lstat()
    if not stat.S_ISREG(info.st_mode) or target.is_symlink() or info.st_size > max_bytes:
        raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "snapshot artifact is unsafe or exceeds its size limit")
    return target.read_bytes()


def _parse_json_object(payload: bytes, *, category: str) -> dict[str, Any]:
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise R2PublishError(category, "snapshot artifact is not valid JSON") from exc
    if not isinstance(value, dict):
        raise R2PublishError(category, "snapshot artifact must be a JSON object")
    return value


def _valid_timestamp(value: Any) -> bool:
    if not isinstance(value, str) or not value.endswith("Z"):
        return False
    try:
        datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return False
    return True


def _timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value[:-1] + "+00:00")


def verify_local_snapshot(run_root: str | Path) -> VerifiedSnapshot:
    root = Path(run_root)
    if root.name != RUN_ID or root.is_symlink():
        raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "local snapshot run directory is not approved")
    try:
        pointer_bytes = _read_regular_file(root, "current.json", MAX_POINTER_BYTES)
        pointer = _parse_json_object(pointer_bytes, category="LOCAL_INTEGRITY_FAILURE")
        if set(pointer) != {
            "schema_version",
            "run_id",
            "snapshot_id",
            "delta_table_version",
            "snapshot_exported_at_utc",
            "manifest_sha256",
        }:
            raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "current pointer fields do not match contract")
        snapshot_id = pointer.get("snapshot_id")
        match = SNAPSHOT_ID_PATTERN.fullmatch(snapshot_id) if isinstance(snapshot_id, str) else None
        version = pointer.get("delta_table_version")
        if (
            pointer.get("schema_version") != POINTER_CONTRACT
            or pointer.get("run_id") != RUN_ID
            or not match
            or isinstance(version, bool)
            or not isinstance(version, int)
            or version < 0
            or int(match.group("version")) != version
            or not _valid_timestamp(pointer.get("snapshot_exported_at_utc"))
            or not isinstance(pointer.get("manifest_sha256"), str)
            or not SHA256_PATTERN.fullmatch(pointer["manifest_sha256"])
        ):
            raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "current pointer identity is invalid")

        artifact_root = Path("snapshots") / snapshot_id
        manifest_bytes = _read_regular_file(root, str(artifact_root / "manifest.json"), MAX_MANIFEST_BYTES)
        if _sha256(manifest_bytes) != pointer["manifest_sha256"]:
            raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "manifest digest does not match current pointer")
        manifest = _parse_json_object(manifest_bytes, category="LOCAL_INTEGRITY_FAILURE")
        snapshot_bytes = _read_regular_file(root, str(artifact_root / "snapshot.json"), MAX_SNAPSHOT_BYTES)
        snapshot = _parse_json_object(snapshot_bytes, category="LOCAL_INTEGRITY_FAILURE")
        if (
            set(manifest)
            != {
                "schema_version",
                "run_id",
                "snapshot_id",
                "delta_table_version",
                "snapshot_exported_at_utc",
                "record_count",
                "snapshot_bytes",
                "snapshot_sha256",
            }
            or manifest.get("schema_version") != MANIFEST_CONTRACT
            or manifest.get("run_id") != RUN_ID
            or manifest.get("snapshot_id") != snapshot_id
            or manifest.get("delta_table_version") != version
            or manifest.get("snapshot_exported_at_utc") != pointer["snapshot_exported_at_utc"]
            or isinstance(manifest.get("record_count"), bool)
            or not isinstance(manifest.get("record_count"), int)
            or manifest["record_count"] < 0
            or manifest.get("snapshot_bytes") != len(snapshot_bytes)
            or not isinstance(manifest.get("snapshot_sha256"), str)
            or _sha256(snapshot_bytes) != manifest["snapshot_sha256"]
        ):
            raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "manifest and snapshot integrity checks failed")

        forecasts = snapshot.get("forecasts")
        model_contract = snapshot.get("model_contract")
        source_contract = snapshot.get("source")
        freshness = snapshot.get("freshness")
        if (
            set(snapshot)
            != {
                "schema_version",
                "snapshot_id",
                "run_id",
                "snapshot_exported_at_utc",
                "delta_table_version",
                "delta_commit_at_utc",
                "record_count",
                "latest_source_timestamp_utc",
                "latest_source_retrieved_at_utc",
                "freshness",
                "source",
                "model_contract",
                "forecasts",
            }
            or snapshot.get("schema_version") != SNAPSHOT_CONTRACT
            or snapshot.get("run_id") != RUN_ID
            or snapshot.get("snapshot_id") != snapshot_id
            or snapshot.get("delta_table_version") != version
            or snapshot.get("snapshot_exported_at_utc") != pointer["snapshot_exported_at_utc"]
            or isinstance(snapshot.get("record_count"), bool)
            or not isinstance(snapshot.get("record_count"), int)
            or snapshot["record_count"] < 0
            or snapshot.get("record_count") != manifest["record_count"]
            or not isinstance(forecasts, list)
            or len(forecasts) != manifest["record_count"]
            or not isinstance(model_contract, dict)
            or set(model_contract) != MODEL_FIELDS
            or model_contract.get("model_id") != MODEL_ID
            or model_contract.get("model_sha256") != MODEL_SHA256
            or model_contract.get("feature_set_id") != FEATURE_SET_ID
            or model_contract.get("feature_list_sha256") != FEATURE_LIST_SHA256
            or model_contract.get("feature_count") != 73
            or model_contract.get("forecast_horizon_hours") != 2
            or not isinstance(source_contract, dict)
            or set(source_contract) != SOURCE_FIELDS
            or source_contract.get("snapshot_origin") != "AZURE_READ_ONLY_DELTA_EXPORT"
            or source_contract.get("execution_origin") != "LIVE_PROSPECTIVE"
            or source_contract.get("topic") != TOPIC
            or source_contract.get("provider") != "Open-Meteo"
            or source_contract.get("provider_endpoint") != PROVIDER_ENDPOINT
            or source_contract.get("provider_model") != "ecmwf_ifs"
            or source_contract.get("reference_semantics") != "modeled provider forecast; not station observations"
            or not isinstance(freshness, dict)
            or set(freshness) != FRESHNESS_FIELDS
            or freshness.get("max_age_seconds") != 5_400
            or freshness.get("state_at_export") not in {"FRESH", "STALE", "UNKNOWN"}
        ):
            raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "snapshot identity or frozen contract is invalid")
        forecast_ids: set[str] = set()
        slots: set[tuple[str, str]] = set()
        for forecast in forecasts:
            if not isinstance(forecast, dict) or forecast.get("run_id") != RUN_ID:
                raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "forecast run identity is invalid")
            if set(forecast) != FORECAST_FIELDS:
                raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "forecast fields do not match snapshot contract")
            forecast_id = forecast.get("forecast_id")
            location_id = forecast.get("location_id")
            target_time = forecast.get("target_time_utc")
            timestamp_fields = (
                "feature_time_utc",
                "target_time_utc",
                "inference_time_utc",
                "forecast_persisted_at_utc",
                "source_timestamp_utc",
                "source_retrieved_at_utc",
            )
            if (
                not isinstance(forecast_id, str)
                or not SHA256_PATTERN.fullmatch(forecast_id)
                or not isinstance(location_id, str)
                or not location_id
                or any(not _valid_timestamp(forecast.get(field)) for field in timestamp_fields)
                or forecast.get("model_id") != MODEL_ID
                or forecast.get("model_sha256") != MODEL_SHA256
                or forecast.get("feature_set_id") != FEATURE_SET_ID
                or forecast.get("feature_list_sha256") != FEATURE_LIST_SHA256
                or forecast.get("feature_count") != 73
                or forecast.get("forecast_horizon_hours") != 2
                or forecast.get("forecast_horizon_seconds") != 7_200
                or forecast.get("provider") != "Open-Meteo"
                or forecast.get("provider_endpoint") != PROVIDER_ENDPOINT
                or forecast.get("provider_model") != "ecmwf_ifs"
                or forecast.get("source") != "OPEN_METEO_LIVE_HOURLY"
                or isinstance(forecast.get("prediction_temperature_c"), bool)
                or not isinstance(forecast.get("prediction_temperature_c"), (int, float))
                or not math.isfinite(float(forecast["prediction_temperature_c"]))
                or isinstance(forecast.get("forecast_lead_seconds"), bool)
                or not isinstance(forecast.get("forecast_lead_seconds"), (int, float))
                or not math.isfinite(float(forecast["forecast_lead_seconds"]))
                or forecast["forecast_lead_seconds"] <= 0
                or not isinstance(forecast.get("source_event_id"), str)
                or not forecast.get("source_event_id")
                or forecast.get("persistence_receipt_kind") not in {"NEW_DELTA_WRITE", "RECOVERED_POST_MERGE_CONFIRMATION"}
                or not isinstance(forecast.get("persistence_record_sha256"), str)
                or not SHA256_PATTERN.fullmatch(forecast["persistence_record_sha256"])
            ):
                raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "forecast identity fields are invalid")
            feature_time = _timestamp(forecast["feature_time_utc"])
            target_instant = _timestamp(target_time)
            inference_time = _timestamp(forecast["inference_time_utc"])
            persisted_time = _timestamp(forecast["forecast_persisted_at_utc"])
            source_time = _timestamp(forecast["source_timestamp_utc"])
            retrieved_time = _timestamp(forecast["source_retrieved_at_utc"])
            if (
                target_instant - feature_time != timedelta(hours=2)
                or source_time != feature_time
                or retrieved_time > inference_time
                or inference_time >= target_instant
                or persisted_time < inference_time
                or abs((target_instant - inference_time).total_seconds() - forecast["forecast_lead_seconds"]) > 1e-6
            ):
                raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "forecast UTC horizon/provenance timestamps are inconsistent")
            if forecast_id in forecast_ids or (location_id, target_time) in slots:
                raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "duplicate forecast identity or location slot")
            forecast_ids.add(forecast_id)
            slots.add((location_id, target_time))
        return VerifiedSnapshot(root.resolve(), pointer, pointer_bytes, manifest, manifest_bytes, snapshot, snapshot_bytes)
    except FileNotFoundError as exc:
        raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "current snapshot is incomplete") from exc
    except OSError as exc:
        raise R2PublishError("LOCAL_INTEGRITY_FAILURE", "current snapshot could not be read") from exc


def _error_status(exc: Exception) -> tuple[str | None, int | None]:
    response = getattr(exc, "response", None)
    if isinstance(response, Mapping):
        error = response.get("Error", {})
        metadata = response.get("ResponseMetadata", {})
        code = str(error.get("Code", "")) if isinstance(error, Mapping) else ""
        status = metadata.get("HTTPStatusCode") if isinstance(metadata, Mapping) else None
        return code or None, status if isinstance(status, int) else None
    code = getattr(exc, "code", None)
    return str(code) if code else None, None


def _is_missing_object(exc: Exception) -> bool:
    code, status = _error_status(exc)
    return code in {"NoSuchKey", "NotFound", "404"} or status == 404


def _is_precondition_failure(exc: Exception) -> bool:
    code, status = _error_status(exc)
    return code in {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"} or status in {409, 412}


def _is_transient(exc: Exception) -> bool:
    code, status = _error_status(exc)
    error_name = type(exc).__name__.lower()
    return (
        status in {408, 429, 500, 502, 503, 504}
        or code in {"RequestTimeout", "SlowDown", "InternalError", "ServiceUnavailable", "Throttling"}
        or any(marker in error_name for marker in ("timeout", "connectionclosed", "endpointconnection"))
        or isinstance(exc, (TimeoutError, ConnectionError))
    )


def _request(
    action: Callable[[], Any],
    *,
    attempts: int,
    sleep: Callable[[float], None],
    retry_counter: list[int],
) -> Any:
    for attempt in range(attempts):
        try:
            return action()
        except Exception as exc:
            if not _is_transient(exc) or attempt + 1 >= attempts:
                error_name = type(exc).__name__.lower()
                error_code, http_status = _error_status(exc)
                category = (
                    "R2_TIMEOUT"
                    if "timeout" in error_name or isinstance(exc, TimeoutError)
                    else "R2_UNAUTHORIZED"
                    if http_status in {401, 403} or error_code in {"AccessDenied", "Unauthorized"}
                    else "R2_UNAVAILABLE"
                    if _is_transient(exc)
                    else "R2_REQUEST_FAILED"
                )
                raise R2PublishError(category, "R2 request failed", retry_count=retry_counter[0]) from exc
            retry_counter[0] += 1
            sleep(float(2**attempt))
    raise AssertionError("unreachable")


def _body_bytes(response: Mapping[str, Any], *, max_bytes: int) -> bytes:
    body = response.get("Body")
    content_length = response.get("ContentLength")
    if isinstance(content_length, int) and (content_length < 0 or content_length > max_bytes):
        raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "remote artifact exceeds its size limit")
    try:
        if isinstance(body, (bytes, bytearray)):
            payload = bytes(body)
        else:
            reader = getattr(body, "read", None)
            if not callable(reader):
                raise TypeError("object body has no read method")
            payload = reader(max_bytes + 1)
            if not isinstance(payload, bytes):
                payload = bytes(payload)
    except Exception as exc:
        raise R2PublishError("R2_UNAVAILABLE", "remote object body could not be read") from exc
    finally:
        close = getattr(body, "close", None)
        if callable(close):
            close()
    if len(payload) > max_bytes or (isinstance(content_length, int) and len(payload) != content_length):
        raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "remote object length is invalid")
    return payload


def _remote_get(client: Any, bucket: str, key: str, *, max_bytes: int, sleep: Callable[[float], None], retry_counter: list[int]) -> tuple[bytes, str | None]:
    response = _request(
        lambda: client.get_object(Bucket=bucket, Key=key),
        attempts=3,
        sleep=sleep,
        retry_counter=retry_counter,
    )
    if not isinstance(response, Mapping):
        raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "R2 returned an invalid object response")
    return _body_bytes(response, max_bytes=max_bytes), response.get("ETag")


def _put_immutable(
    client: Any,
    bucket: str,
    key: str,
    payload: bytes,
    expected_sha256: str,
    *,
    content_type: str,
    sleep: Callable[[float], None],
    retry_counter: list[int],
) -> None:
    try:
        _request(
            lambda: client.put_object(
                Bucket=bucket,
                Key=key,
                Body=payload,
                ContentType=content_type,
                CacheControl="public, max-age=31536000, immutable",
                Metadata={"sha256": expected_sha256},
                IfNoneMatch="*",
            ),
            attempts=3,
            sleep=sleep,
            retry_counter=retry_counter,
        )
    except R2PublishError as exc:
        cause = exc.__cause__
        if cause is None or not _is_precondition_failure(cause):
            raise
        existing, _ = _remote_get(client, bucket, key, max_bytes=len(payload), sleep=sleep, retry_counter=retry_counter)
        if len(existing) != len(payload) or _sha256(existing) != expected_sha256:
            raise R2PublishError("IMMUTABLE_OBJECT_CONFLICT", "an immutable R2 key contains different bytes") from exc
        return

    existing, _ = _remote_get(client, bucket, key, max_bytes=len(payload), sleep=sleep, retry_counter=retry_counter)
    if len(existing) != len(payload) or _sha256(existing) != expected_sha256:
        raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "uploaded R2 artifact failed read-back verification")


def _remote_pointer(
    client: Any,
    bucket: str,
    key: str,
    *,
    sleep: Callable[[float], None],
    retry_counter: list[int],
) -> tuple[dict[str, Any] | None, bytes | None, str | None]:
    try:
        payload, etag = _remote_get(client, bucket, key, max_bytes=MAX_POINTER_BYTES, sleep=sleep, retry_counter=retry_counter)
    except R2PublishError as exc:
        if exc.__cause__ is not None and _is_missing_object(exc.__cause__):
            return None, None, None
        raise
    pointer = _parse_json_object(payload, category="REMOTE_INTEGRITY_FAILURE")
    match = SNAPSHOT_ID_PATTERN.fullmatch(pointer.get("snapshot_id", "")) if isinstance(pointer.get("snapshot_id"), str) else None
    if (
        set(pointer)
        != {"schema_version", "run_id", "snapshot_id", "delta_table_version", "snapshot_exported_at_utc", "manifest_sha256"}
        or pointer.get("schema_version") != POINTER_CONTRACT
        or pointer.get("run_id") != RUN_ID
        or not match
        or isinstance(pointer.get("delta_table_version"), bool)
        or not isinstance(pointer.get("delta_table_version"), int)
        or int(match.group("version")) != pointer["delta_table_version"]
        or not _valid_timestamp(pointer.get("snapshot_exported_at_utc"))
        or not isinstance(pointer.get("manifest_sha256"), str)
        or not SHA256_PATTERN.fullmatch(pointer["manifest_sha256"])
        or not etag
    ):
        raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "existing R2 pointer is invalid")
    return pointer, payload, str(etag)


def _make_client(endpoint: str, access_key_id: str, secret_access_key: str) -> Any:
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:
        raise R2PublishError("R2_SDK_MISSING", "boto3 is required by the Azure delivery service") from exc
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="auto",
        aws_access_key_id=access_key_id,
        aws_secret_access_key=secret_access_key,
        config=Config(
            signature_version="s3v4",
            connect_timeout=5,
            read_timeout=15,
            retries={"total_max_attempts": 1, "mode": "standard"},
        ),
    )


def publish_verified_snapshot(
    run_root: str | Path,
    *,
    bucket: str,
    endpoint: str,
    access_key_id: str,
    secret_access_key: str,
    client: Any | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    if not all((bucket, endpoint, access_key_id, secret_access_key)):
        raise R2PublishError("R2_CREDENTIALS_NOT_CONFIGURED", "R2 endpoint, bucket, and credentials are required")
    parsed_endpoint = urlparse(endpoint)
    if (
        parsed_endpoint.scheme != "https"
        or not re.fullmatch(r"[a-f0-9]{32}\.r2\.cloudflarestorage\.com", parsed_endpoint.hostname or "", re.IGNORECASE)
        or parsed_endpoint.path not in {"", "/"}
        or parsed_endpoint.username is not None
        or parsed_endpoint.password is not None
        or parsed_endpoint.query
        or parsed_endpoint.fragment
    ):
        raise R2PublishError("R2_CONFIGURATION_INVALID", "R2 endpoint must use the account S3 endpoint over HTTPS")
    candidate = verify_local_snapshot(run_root)
    client = client or _make_client(endpoint, access_key_id, secret_access_key)
    retries = [0]

    existing_pointer, _, _ = _remote_pointer(
        client,
        bucket,
        candidate.pointer_key,
        sleep=sleep,
        retry_counter=retries,
    )
    if existing_pointer is not None:
        remote_version = int(existing_pointer["delta_table_version"])
        if remote_version > candidate.delta_version:
            return {
                "run_id": RUN_ID,
                "delta_table_version": candidate.delta_version,
                "snapshot_id": candidate.snapshot_id,
                "upload_status": "SKIPPED",
                "remote_verification_status": "SKIPPED",
                "pointer_publication_status": "SKIPPED_NEWER_REMOTE",
                "retry_count": retries[0],
                "snapshot_sha256": candidate.snapshot_sha256,
                "manifest_sha256": candidate.manifest_sha256,
            }
        if remote_version == candidate.delta_version:
            if (
                existing_pointer["snapshot_id"] == candidate.snapshot_id
                and existing_pointer["manifest_sha256"] == candidate.manifest_sha256
            ):
                return {
                    "run_id": RUN_ID,
                    "delta_table_version": candidate.delta_version,
                    "snapshot_id": candidate.snapshot_id,
                    "upload_status": "SKIPPED",
                    "remote_verification_status": "SKIPPED",
                    "pointer_publication_status": "ALREADY_CURRENT",
                    "retry_count": retries[0],
                    "snapshot_sha256": candidate.snapshot_sha256,
                    "manifest_sha256": candidate.manifest_sha256,
                }
            raise R2PublishError("SAME_VERSION_CONFLICT", "R2 pointer already contains different content for this Delta version")

    _put_immutable(
        client,
        bucket,
        candidate.snapshot_key,
        candidate.snapshot_bytes,
        candidate.snapshot_sha256,
        content_type="application/json; charset=utf-8",
        sleep=sleep,
        retry_counter=retries,
    )
    _put_immutable(
        client,
        bucket,
        candidate.manifest_key,
        candidate.manifest_bytes,
        candidate.manifest_sha256,
        content_type="application/json; charset=utf-8",
        sleep=sleep,
        retry_counter=retries,
    )

    # Re-read local current.json after the immutable uploads to avoid publishing a
    # candidate that a concurrent local exporter has already superseded.
    latest_local = verify_local_snapshot(run_root)
    if latest_local.pointer_bytes != candidate.pointer_bytes:
        raise R2PublishError("LOCAL_POINTER_CHANGED", "local current pointer changed during remote upload")

    pointer_status = "PUBLISHED"
    for _ in range(3):
        remote, _, etag = _remote_pointer(
            client,
            bucket,
            candidate.pointer_key,
            sleep=sleep,
            retry_counter=retries,
        )
        if remote is not None:
            remote_version = int(remote["delta_table_version"])
            if remote_version > candidate.delta_version:
                pointer_status = "SKIPPED_NEWER_REMOTE"
                break
            if remote_version == candidate.delta_version:
                if (
                    remote["snapshot_id"] == candidate.snapshot_id
                    and remote["manifest_sha256"] == candidate.manifest_sha256
                ):
                    pointer_status = "ALREADY_CURRENT"
                    break
                raise R2PublishError("SAME_VERSION_CONFLICT", "R2 pointer already contains different content for this Delta version")
        condition = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
        try:
            _request(
                lambda: client.put_object(
                    Bucket=bucket,
                    Key=candidate.pointer_key,
                    Body=candidate.pointer_bytes,
                    ContentType="application/json; charset=utf-8",
                    CacheControl="no-store, max-age=0",
                    Metadata={"sha256": _sha256(candidate.pointer_bytes)},
                    **condition,
                ),
                attempts=3,
                sleep=sleep,
                retry_counter=retries,
            )
        except R2PublishError as exc:
            if exc.__cause__ is not None and _is_precondition_failure(exc.__cause__):
                retries[0] += 1
                continue
            raise

        published, published_bytes, _ = _remote_pointer(
            client,
            bucket,
            candidate.pointer_key,
            sleep=sleep,
            retry_counter=retries,
        )
        if published is None or published_bytes is None:
            raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "published current pointer could not be read back")
        if published_bytes == candidate.pointer_bytes:
            pointer_status = "PUBLISHED_VERIFIED"
        elif int(published["delta_table_version"]) > candidate.delta_version:
            pointer_status = "PUBLISHED_THEN_SUPERSEDED_BY_NEWER_VERSION"
        else:
            raise R2PublishError("REMOTE_INTEGRITY_FAILURE", "R2 current pointer read-back does not match publication")
        break
    else:
        raise R2PublishError("POINTER_CONTENTION", "R2 current pointer changed repeatedly; refusing to publish")

    return {
        "run_id": RUN_ID,
        "delta_table_version": candidate.delta_version,
        "snapshot_id": candidate.snapshot_id,
        "upload_status": "PASS",
        "remote_verification_status": "PASS",
        "pointer_publication_status": pointer_status,
        "retry_count": retries[0],
        "snapshot_sha256": candidate.snapshot_sha256,
        "manifest_sha256": candidate.manifest_sha256,
    }


def publish_from_environment(run_root: str | Path, *, client: Any | None = None) -> dict[str, Any]:
    endpoint = os.environ.get("WEATHER_LIVE_R2_ENDPOINT", "")
    bucket = os.environ.get("WEATHER_LIVE_R2_BUCKET", "")
    access_key_id = os.environ.get("WEATHER_LIVE_R2_ACCESS_KEY_ID", "")
    secret_access_key = os.environ.get("WEATHER_LIVE_R2_SECRET_ACCESS_KEY", "")
    return publish_verified_snapshot(
        run_root,
        bucket=bucket,
        endpoint=endpoint,
        access_key_id=access_key_id,
        secret_access_key=secret_access_key,
        client=client,
    )


def _status_key() -> str:
    return f"weather/live/{RUN_ID}/status/current.json"


def _status_canonical_bytes(document: Mapping[str, Any]) -> bytes:
    return json.dumps(
        dict(document),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _status_document(document: Mapping[str, Any]) -> dict[str, Any]:
    required = {
        "schema_version",
        "run_id",
        "execution_id",
        "reported_at_utc",
        "execution_status",
        "error_category",
        "component_health",
        "reason_codes",
        "ttl_seconds",
        "timestamps",
        "delta",
        "delivery",
        "resource_guard",
        "completeness",
        "components",
    }
    candidate = dict(document)
    if (
        set(candidate) != required
        or candidate.get("schema_version") != STATUS_CONTRACT
        or candidate.get("run_id") != RUN_ID
        or not isinstance(candidate.get("execution_id"), str)
        or not _valid_timestamp(candidate.get("reported_at_utc"))
        or candidate.get("execution_status") not in {"PASS", "NO_CHANGE", "FAIL", "DRY_RUN_PASS"}
        or candidate.get("component_health") not in {"HEALTHY", "DEGRADED", "UNKNOWN"}
        or not isinstance(candidate.get("timestamps"), dict)
        or not isinstance(candidate.get("delta"), dict)
        or not isinstance(candidate.get("delivery"), dict)
        or not isinstance(candidate.get("resource_guard"), dict)
        or not isinstance(candidate.get("completeness"), dict)
        or not isinstance(candidate.get("components"), dict)
        or not isinstance(candidate.get("reason_codes"), list)
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status document does not match its bounded contract")
    error_category = candidate.get("error_category")
    if error_category is not None and (
        not isinstance(error_category, str)
        or not re.fullmatch(r"[A-Z][A-Z0-9_]{1,63}", error_category)
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status error category is invalid")
    ttl_seconds = candidate.get("ttl_seconds")
    if (
        not isinstance(ttl_seconds, dict)
        or set(ttl_seconds) != {"reporting", "producer", "inference"}
        or any(
            isinstance(value, bool)
            or not isinstance(value, int)
            or value <= 0
            or value > 86_400
            for value in ttl_seconds.values()
        )
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status TTL configuration is invalid")
    if len(candidate["reason_codes"]) > 12 or any(
        not isinstance(value, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{1,63}", value)
        for value in candidate["reason_codes"]
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status reason codes are invalid")
    exact_fields = {
        "timestamps": {
            "latest_source_timestamp_utc",
            "latest_source_retrieved_at_utc",
            "delta_commit_at_utc",
            "snapshot_exported_at_utc",
            "delta_observed_at_utc",
            "published_pointer_observed_at_utc",
            "last_successful_delivery_at_utc",
            "last_pointer_confirmed_at_utc",
        },
        "delta": {"observed_version", "published_version"},
        "delivery": {"state", "pointer_status", "remote_verification_status"},
        "resource_guard": {"status", "cpu_percent", "memory_percent"},
        "completeness": {
            "state",
            "expected_locations",
            "producer_unique_location_hour_keys",
            "producer_events_delivered",
            "inference_counts",
            "reason_code",
        },
        "components": {"producer", "inference", "publisher"},
    }
    if any(
        not isinstance(candidate.get(group), dict) or set(candidate[group]) != expected
        for group, expected in exact_fields.items()
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status nested object has unknown or missing fields")
    component_fields = {
        "producer": {
            "state",
            "reason_code",
            "provider_status",
            "provider_reason_code",
            "observed_at_utc",
            "safe_hour_utc",
            "requested_locations",
            "successful_locations",
            "failed_location_count",
            "events_enqueued",
            "events_delivered",
            "delivery_failure_count",
            "producer_flush_remaining",
            "same_hour_cache_skips",
            "unique_location_hour_keys",
            "api_request_count",
        },
        "inference": {
            "state",
            "reason_code",
            "observed_at_utc",
            "container_status",
            "batch_id",
            "source_rows",
            "hourly_canonical_rows",
            "feature_ready_rows",
            "predicted_rows",
            "new_forecast_rows",
            "duplicate_conflict_keys",
            "gap_in_history_rows",
            "invalid_provenance_rows",
            "nonpositive_live_lead_rows",
            "rejected_rows",
        },
        "publisher": {
            "state",
            "reason_code",
            "observed_at_utc",
            "execution_status",
            "pointer_status",
            "remote_verification_status",
            "resource_guard_status",
        },
    }
    if any(
        not isinstance(candidate["components"].get(name), dict)
        or set(candidate["components"][name]) != fields
        for name, fields in component_fields.items()
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status component has unknown or missing fields")
    if (
        not isinstance(candidate["completeness"].get("inference_counts"), dict)
        or set(candidate["completeness"]["inference_counts"])
        != {"source_rows", "hourly_canonical_rows", "feature_ready_rows", "predicted_rows", "new_forecast_rows"}
        or candidate["completeness"].get("expected_locations") != 63
        or candidate["completeness"].get("state") not in {"PASS", "DEGRADED", "UNKNOWN"}
        or candidate["delivery"].get("state") not in {"CURRENT", "DEGRADED", "UNKNOWN"}
        or candidate["resource_guard"].get("status") not in {"PASS", "FAIL", "UNKNOWN"}
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status component state or completeness is invalid")
    for value in candidate["timestamps"].values():
        if value is not None and not _valid_timestamp(value):
            raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status timestamp is invalid")
    for value in candidate["delta"].values():
        if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
            raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status Delta version is invalid")
    for component in candidate["components"].values():
        reason_code = component.get("reason_code")
        if (
            component.get("state") not in {"HEALTHY", "DEGRADED", "UNKNOWN"}
            or (reason_code is not None and (not isinstance(reason_code, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{1,63}", reason_code)))
            or (component.get("observed_at_utc") is not None and not _valid_timestamp(component["observed_at_utc"]))
        ):
            raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status component identity is invalid")
    if candidate["components"]["producer"].get("provider_status") not in {"HEALTHY", "DEGRADED", "UNKNOWN"}:
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "producer provider status is invalid")
    provider_reason = candidate["components"]["producer"].get("provider_reason_code")
    if provider_reason is not None and (
        not isinstance(provider_reason, str)
        or not re.fullmatch(r"[A-Z][A-Z0-9_]{1,63}", provider_reason)
    ):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "producer provider reason code is invalid")
    safe_hour = candidate["components"]["producer"].get("safe_hour_utc")
    if safe_hour is not None and not _valid_timestamp(safe_hour):
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "producer safe hour timestamp is invalid")
    for key, value in candidate["components"]["inference"].items():
        if key == "container_status":
            if value not in {"RUNNING", "UNAVAILABLE", "UNKNOWN"}:
                raise R2PublishError("STATUS_DOCUMENT_INVALID", "inference container status is invalid")
        elif key not in {"state", "reason_code", "observed_at_utc"}:
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise R2PublishError("STATUS_DOCUMENT_INVALID", "inference metric is invalid")
    producer_count_fields = {
        "requested_locations",
        "successful_locations",
        "failed_location_count",
        "events_enqueued",
        "events_delivered",
        "delivery_failure_count",
        "producer_flush_remaining",
        "same_hour_cache_skips",
        "unique_location_hour_keys",
        "api_request_count",
    }
    producer = candidate["components"]["producer"]
    for field in producer_count_fields:
        value = producer[field]
        if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
            raise R2PublishError("STATUS_DOCUMENT_INVALID", "producer count is invalid")
    for value in candidate["completeness"]["inference_counts"].values():
        if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
            raise R2PublishError("STATUS_DOCUMENT_INVALID", "completeness count is invalid")
    for value in (candidate["resource_guard"].get("cpu_percent"), candidate["resource_guard"].get("memory_percent")):
        if value is not None and (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or value < 0
        ):
            raise R2PublishError("STATUS_DOCUMENT_INVALID", "resource guard metric is invalid")
    return candidate


def _seal_status_document(document: Mapping[str, Any]) -> tuple[dict[str, Any], bytes]:
    candidate = _status_document(document)
    candidate["status_sha256"] = _sha256(_status_canonical_bytes(candidate))
    body = _status_canonical_bytes(candidate)
    if len(body) > MAX_STATUS_BYTES:
        raise R2PublishError("STATUS_DOCUMENT_INVALID", "live status document exceeds its size limit")
    return candidate, body


def _validate_remote_status(payload: bytes) -> dict[str, Any]:
    document = _parse_json_object(payload, category="STATUS_DOCUMENT_INTEGRITY_FAILURE")
    checksum = document.pop("status_sha256", None)
    if not isinstance(checksum, str) or not SHA256_PATTERN.fullmatch(checksum):
        raise R2PublishError("STATUS_DOCUMENT_INTEGRITY_FAILURE", "remote live status checksum is missing")
    if _sha256(_status_canonical_bytes(document)) != checksum:
        raise R2PublishError("STATUS_DOCUMENT_INTEGRITY_FAILURE", "remote live status checksum does not match")
    document["status_sha256"] = checksum
    _status_document({key: value for key, value in document.items() if key != "status_sha256"})
    return document


def _remote_status(
    client: Any,
    bucket: str,
    *,
    sleep: Callable[[float], None],
    retry_counter: list[int],
) -> tuple[dict[str, Any] | None, str | None]:
    try:
        payload, etag = _remote_get(
            client,
            bucket,
            _status_key(),
            max_bytes=MAX_STATUS_BYTES,
            sleep=sleep,
            retry_counter=retry_counter,
        )
    except R2PublishError as exc:
        if exc.__cause__ is not None and _is_missing_object(exc.__cause__):
            return None, None
        raise
    if not etag:
        raise R2PublishError("STATUS_DOCUMENT_INTEGRITY_FAILURE", "remote live status has no ETag")
    return _validate_remote_status(payload), str(etag)


def _preserve_status_history(candidate: dict[str, Any], previous: Mapping[str, Any] | None) -> None:
    if previous is None:
        return
    for group, name in (
        ("timestamps", "delta_observed_at_utc"),
        ("timestamps", "published_pointer_observed_at_utc"),
        ("timestamps", "last_successful_delivery_at_utc"),
        ("timestamps", "last_pointer_confirmed_at_utc"),
        ("delta", "observed_version"),
        ("delta", "published_version"),
    ):
        if candidate[group].get(name) is None and previous.get(group, {}).get(name) is not None:
            candidate[group][name] = previous[group][name]


def publish_status_document(
    document: Mapping[str, Any],
    *,
    env: Mapping[str, str],
    client: Any | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Atomically publish only the versioned status key using bounded conditional writes."""
    endpoint = env.get("WEATHER_LIVE_R2_ENDPOINT", "")
    bucket = env.get("WEATHER_LIVE_R2_BUCKET", "")
    access_key_id = env.get("WEATHER_LIVE_R2_ACCESS_KEY_ID", "")
    secret_access_key = env.get("WEATHER_LIVE_R2_SECRET_ACCESS_KEY", "")
    if not all((bucket, endpoint, access_key_id, secret_access_key)):
        raise R2PublishError("R2_CREDENTIALS_NOT_CONFIGURED", "R2 endpoint, bucket, and credentials are required")
    parsed_endpoint = urlparse(endpoint)
    if (
        parsed_endpoint.scheme != "https"
        or not re.fullmatch(r"[a-f0-9]{32}\.r2\.cloudflarestorage\.com", parsed_endpoint.hostname or "", re.IGNORECASE)
        or parsed_endpoint.path not in {"", "/"}
        or parsed_endpoint.username is not None
        or parsed_endpoint.password is not None
        or parsed_endpoint.query
        or parsed_endpoint.fragment
    ):
        raise R2PublishError("R2_CONFIGURATION_INVALID", "R2 endpoint must use the account S3 endpoint over HTTPS")
    client = client or _make_client(endpoint, access_key_id, secret_access_key)
    retries = [0]
    for _ in range(4):
        previous, etag = _remote_status(
            client,
            bucket,
            sleep=sleep,
            retry_counter=retries,
        )
        candidate = dict(document)
        for key in (
            "timestamps",
            "delta",
            "delivery",
            "resource_guard",
            "completeness",
            "components",
            "ttl_seconds",
            "reason_codes",
        ):
            value = candidate.get(key)
            if isinstance(value, dict):
                candidate[key] = dict(value)
        _preserve_status_history(candidate, previous)
        sealed, body = _seal_status_document(candidate)
        condition = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
        try:
            _request(
                lambda: client.put_object(
                    Bucket=bucket,
                    Key=_status_key(),
                    Body=body,
                    ContentType="application/json; charset=utf-8",
                    CacheControl="no-store, max-age=0",
                    Metadata={"sha256": sealed["status_sha256"]},
                    **condition,
                ),
                attempts=3,
                sleep=sleep,
                retry_counter=retries,
            )
        except R2PublishError as exc:
            if exc.__cause__ is not None and _is_precondition_failure(exc.__cause__):
                retries[0] += 1
                continue
            raise
        observed, observed_etag = _remote_status(
            client,
            bucket,
            sleep=sleep,
            retry_counter=retries,
        )
        if observed is not None and observed_etag and observed.get("status_sha256") == sealed["status_sha256"]:
            return {
                "status_document_status": "PUBLISHED_VERIFIED",
                "status_document_sha256": sealed["status_sha256"],
                "retry_count": retries[0],
            }
        raise R2PublishError("STATUS_DOCUMENT_INTEGRITY_FAILURE", "live status document failed read-back verification")
    raise R2PublishError("STATUS_DOCUMENT_CONTENTION", "live status document changed repeatedly; refusing to overwrite")
