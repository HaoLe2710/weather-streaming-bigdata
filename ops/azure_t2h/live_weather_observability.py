"""Read and summarize bounded producer/inference telemetry for live delivery status."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import re
from typing import Any, Callable, Mapping


EXPECTED_LOCATIONS = 63
EXPECTED_TOPIC = (
    "weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1"
)
MAX_FUTURE_SKEW_SECONDS = 60
DEFAULT_PRODUCER_TTL_SECONDS = 900
DEFAULT_INFERENCE_TTL_SECONDS = 7_200
DEFAULT_REPORTING_TTL_SECONDS = 1_200
PRODUCER_LOG_TTL = "15m"
INFERENCE_LOG_TTL = "3h"
MAX_LOG_LINES = 500
_TIMESTAMPED_JSON = re.compile(
    r"(?P<timestamp>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z)\s+(?P<body>\{.*\})\s*$"
)


def _utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.endswith("Z"):
        return None
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo is not None else None


def _nonnegative_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _latest_timestamped_json(log_output: str, now: datetime) -> tuple[datetime, dict[str, Any]] | None:
    candidates: list[tuple[datetime, dict[str, Any]]] = []
    for line in log_output.splitlines()[-MAX_LOG_LINES:]:
        match = _TIMESTAMPED_JSON.search(line)
        if not match:
            continue
        timestamp = _parse_timestamp(match.group("timestamp"))
        if timestamp is None:
            continue
        try:
            payload = json.loads(match.group("body"))
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            candidates.append((timestamp, payload))
    if not candidates:
        return None
    return max(candidates, key=lambda item: item[0])


def _freshness_state(observed_at: datetime | None, now: datetime, ttl_seconds: int) -> tuple[str, str | None]:
    if observed_at is None:
        return "UNKNOWN", "TELEMETRY_MISSING"
    age = (now.astimezone(timezone.utc) - observed_at).total_seconds()
    if age < -MAX_FUTURE_SKEW_SECONDS:
        return "UNKNOWN", "CLOCK_SKEW"
    if age > ttl_seconds:
        return "UNKNOWN", "TELEMETRY_EXPIRED"
    return "HEALTHY", None


def _logs(
    *,
    repo_root: str,
    env: Mapping[str, str],
    run: Callable[..., Any],
    service: str,
    since: str,
) -> str:
    import subprocess

    safe_env = dict(env)
    for key in (
        "WEATHER_LIVE_R2_ENDPOINT",
        "WEATHER_LIVE_R2_BUCKET",
        "WEATHER_LIVE_R2_ACCESS_KEY_ID",
        "WEATHER_LIVE_R2_SECRET_ACCESS_KEY",
    ):
        safe_env.pop(key, None)
    completed = run(
        [
            "docker",
            "compose",
            "--profile",
            "t2h-live",
            "logs",
            "--no-color",
            "--timestamps",
            "--since",
            since,
            "--tail",
            str(MAX_LOG_LINES),
            service,
        ],
        cwd=repo_root,
        env=safe_env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if completed.returncode != 0 or not isinstance(completed.stdout, str):
        return ""
    return completed.stdout


def _producer_telemetry(log_output: str, now: datetime, ttl_seconds: int) -> dict[str, Any]:
    latest = _latest_timestamped_json(log_output, now)
    if latest is None:
        return {
            "state": "UNKNOWN",
            "reason_code": "PRODUCER_TELEMETRY_MISSING",
            "observed_at_utc": None,
            "safe_hour_utc": None,
            "requested_locations": None,
            "successful_locations": None,
            "failed_location_count": None,
            "events_enqueued": None,
            "events_delivered": None,
            "delivery_failure_count": None,
            "producer_flush_remaining": None,
            "same_hour_cache_skips": None,
            "unique_location_hour_keys": None,
            "api_request_count": None,
        }
    observed_at, payload = latest
    state, reason = _freshness_state(observed_at, now, ttl_seconds)
    failed_locations = payload.get("failed_locations")
    delivery_failures = payload.get("delivery_failures")
    required_numbers = {
        "requested_locations": _nonnegative_int(payload.get("requested_locations")),
        "successful_locations": _nonnegative_int(payload.get("successful_locations")),
        "events_enqueued": _nonnegative_int(payload.get("events_enqueued")),
        "events_delivered": _nonnegative_int(payload.get("events_delivered")),
        "producer_flush_remaining": _nonnegative_int(payload.get("producer_flush_remaining")),
        "same_hour_cache_skips": _nonnegative_int(payload.get("same_hour_cache_skips")),
        "unique_location_hour_keys": _nonnegative_int(payload.get("unique_location_hour_keys")),
        "api_request_count": _nonnegative_int(payload.get("api_request_count")),
    }
    safe_hour = payload.get("safe_hour")
    parsed_safe_hour = _parse_timestamp(safe_hour)
    if isinstance(failed_locations, dict):
        failed_location_ids = list(failed_locations)
        failure_metadata_valid = all(
            isinstance(location_id, str)
            and bool(location_id.strip())
            and isinstance(reason_text, str)
            and bool(reason_text.strip())
            for location_id, reason_text in failed_locations.items()
        )
    elif isinstance(failed_locations, list):
        # Older producer telemetry represented failed locations as an ID list.
        failed_location_ids = failed_locations
        failure_metadata_valid = all(
            isinstance(location_id, str) and bool(location_id.strip())
            for location_id in failed_location_ids
        )
    else:
        failed_location_ids = []
        failure_metadata_valid = False

    if failure_metadata_valid:
        failure_metadata_valid = len(set(failed_location_ids)) == len(failed_location_ids)

    if "failed_location_ids" in payload:
        reported_failed_ids = payload.get("failed_location_ids")
        reported_ids_valid = (
            isinstance(reported_failed_ids, list)
            and all(isinstance(location_id, str) and bool(location_id.strip()) for location_id in reported_failed_ids)
        )
        if reported_ids_valid:
            reported_ids_valid = len(set(reported_failed_ids)) == len(reported_failed_ids)
        failure_metadata_valid = (
            failure_metadata_valid
            and reported_ids_valid
            and set(failed_location_ids) == set(reported_failed_ids)
        )

    failed_count = len(failed_location_ids) if failure_metadata_valid else None
    failure_count = len(delivery_failures) if isinstance(delivery_failures, list) else None

    if state == "HEALTHY":
        invalid = (
            payload.get("topic") != EXPECTED_TOPIC
            or parsed_safe_hour is None
            or not safe_hour.endswith(":00:00Z")
            or not failure_metadata_valid
            or failure_count is None
            or any(value is None for value in required_numbers.values())
        )
        if invalid:
            state, reason = "DEGRADED", "PRODUCER_TELEMETRY_INVALID"
        elif parsed_safe_hour > now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1):
            state, reason = "DEGRADED", "PRODUCER_SAFE_HOUR_IN_FUTURE"
        elif (
            failed_count > 0
            or failure_count > 0
            or required_numbers["requested_locations"] != EXPECTED_LOCATIONS
            or required_numbers["successful_locations"] != EXPECTED_LOCATIONS
            or required_numbers["producer_flush_remaining"] != 0
            or required_numbers["events_delivered"] != required_numbers["events_enqueued"]
        ):
            state, reason = "DEGRADED", "PRODUCER_CYCLE_FAILED"

    if state == "UNKNOWN" and reason is None:
        reason = "PRODUCER_TELEMETRY_UNAVAILABLE"
    provider_state = "UNKNOWN"
    provider_reason = "PROVIDER_POLL_NOT_OBSERVED"
    api_requests = required_numbers["api_request_count"]
    cache_skips = required_numbers["same_hour_cache_skips"]
    if failed_count is not None and failed_count > 0:
        provider_state, provider_reason = "DEGRADED", "PROVIDER_LOCATION_FAILURE"
    elif state == "HEALTHY" and api_requests and api_requests > 0:
        provider_state, provider_reason = "HEALTHY", None
    elif state == "HEALTHY" and api_requests == 0 and cache_skips == EXPECTED_LOCATIONS:
        provider_state, provider_reason = "UNKNOWN", "SAFE_HOUR_ALREADY_CACHED"
    return {
        "state": state,
        "reason_code": reason,
        "provider_status": provider_state,
        "provider_reason_code": provider_reason,
        "observed_at_utc": _utc_iso(observed_at),
        "safe_hour_utc": safe_hour if parsed_safe_hour is not None else None,
        **required_numbers,
        "failed_location_count": failed_count,
        "delivery_failure_count": failure_count,
    }


def _inference_telemetry(log_output: str, now: datetime, ttl_seconds: int) -> dict[str, Any]:
    latest = _latest_timestamped_json(log_output, now)
    field_names = (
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
    )
    if latest is None:
        return {
            "state": "UNKNOWN",
            "reason_code": "INFERENCE_BATCH_MISSING",
            "observed_at_utc": None,
            **{name: None for name in field_names},
        }
    observed_at, payload = latest
    state, reason = _freshness_state(observed_at, now, ttl_seconds)
    values = {name: _nonnegative_int(payload.get(name)) for name in field_names}
    if state == "HEALTHY":
        if any(value is None for value in values.values()):
            state, reason = "DEGRADED", "INFERENCE_TELEMETRY_INVALID"
        elif values["source_rows"] == 0:
            state, reason = "UNKNOWN", "INFERENCE_BATCH_HAS_NO_SOURCE_ROWS"
        elif (
            values["duplicate_conflict_keys"] > 0
            or values["gap_in_history_rows"] > 0
            or values["invalid_provenance_rows"] > 0
            or values["nonpositive_live_lead_rows"] > 0
            or values["rejected_rows"] > 0
            or values["feature_ready_rows"] == 0
            or values["predicted_rows"] == 0
            or values["new_forecast_rows"] > values["predicted_rows"]
        ):
            state, reason = "DEGRADED", "INFERENCE_BATCH_DEGRADED"
    return {
        "state": state,
        "reason_code": reason,
        "observed_at_utc": _utc_iso(observed_at),
        **values,
    }


def collect_runtime_telemetry(
    repo_root: str,
    env: Mapping[str, str],
    run: Callable[..., Any],
    now: datetime,
    *,
    producer_ttl_seconds: int = DEFAULT_PRODUCER_TTL_SECONDS,
    inference_ttl_seconds: int = DEFAULT_INFERENCE_TTL_SECONDS,
) -> dict[str, Any]:
    """Read bounded timestamped container logs and retain only an explicit field allowlist."""
    try:
        producer_logs = _logs(
            repo_root=repo_root,
            env=env,
            run=run,
            service="live-hourly-producer-t2h",
            since=PRODUCER_LOG_TTL,
        )
    except Exception:
        producer_logs = ""
    try:
        inference_logs = _logs(
            repo_root=repo_root,
            env=env,
            run=run,
            service="streaming-inference-t2h-live",
            since=INFERENCE_LOG_TTL,
        )
    except Exception:
        inference_logs = ""
    return {
        "producer": _producer_telemetry(producer_logs, now, producer_ttl_seconds),
        "inference": _inference_telemetry(inference_logs, now, inference_ttl_seconds),
    }


def unknown_runtime_telemetry(reason: str = "TELEMETRY_NOT_COLLECTED") -> dict[str, Any]:
    return {
        "producer": {
            "state": "UNKNOWN",
            "reason_code": reason,
            "provider_status": "UNKNOWN",
            "provider_reason_code": "PROVIDER_POLL_NOT_OBSERVED",
            "observed_at_utc": None,
            "safe_hour_utc": None,
            "requested_locations": None,
            "successful_locations": None,
            "failed_location_count": None,
            "events_enqueued": None,
            "events_delivered": None,
            "delivery_failure_count": None,
            "producer_flush_remaining": None,
            "same_hour_cache_skips": None,
            "unique_location_hour_keys": None,
            "api_request_count": None,
        },
        "inference": {
            "state": "UNKNOWN",
            "reason_code": reason,
            "observed_at_utc": None,
            "container_status": "UNKNOWN",
            "batch_id": None,
            "source_rows": None,
            "hourly_canonical_rows": None,
            "feature_ready_rows": None,
            "predicted_rows": None,
            "new_forecast_rows": None,
            "duplicate_conflict_keys": None,
            "gap_in_history_rows": None,
            "invalid_provenance_rows": None,
            "nonpositive_live_lead_rows": None,
            "rejected_rows": None,
        },
    }


def delivery_health(result: Mapping[str, Any], telemetry: Mapping[str, Any]) -> tuple[str, list[str]]:
    reasons: list[str] = []
    producer = telemetry.get("producer", {})
    inference = telemetry.get("inference", {})
    publisher_state = "UNKNOWN"
    if result.get("status") == "FAIL":
        publisher_state = "DEGRADED"
        reasons.append("PUBLISHER_ATTEMPT_FAILED")
    elif result.get("status") in {"PASS", "NO_CHANGE"}:
        remote_status = result.get("remote_verification_status")
        pointer_status = result.get("pointer_publication_status")
        if result.get("resource_guard_status") == "PASS" and (
            remote_status == "PASS" or pointer_status == "ALREADY_CURRENT"
        ):
            publisher_state = "HEALTHY"
        else:
            publisher_state = "DEGRADED"
            reasons.append("PUBLISHER_VERIFICATION_INCOMPLETE")
    elif result.get("status") == "DRY_RUN_PASS":
        reasons.append("DRY_RUN_HAS_NO_DELIVERY_EVIDENCE")

    provider_state = str(producer.get("provider_status", "UNKNOWN"))
    if provider_state == "DEGRADED":
        reasons.append(str(producer.get("provider_reason_code") or "PROVIDER_POLL_DEGRADED"))
        return "DEGRADED", sorted(set(reasons))
    if provider_state == "UNKNOWN" and producer.get("provider_reason_code"):
        reasons.append(str(producer["provider_reason_code"]))

    component_states = [
        str(producer.get("state", "UNKNOWN")),
        str(inference.get("state", "UNKNOWN")),
        publisher_state,
    ]
    for component in (producer, inference):
        reason = component.get("reason_code")
        if reason:
            reasons.append(str(reason))
    if "DEGRADED" in component_states:
        return "DEGRADED", sorted(set(reasons))
    if any(state != "HEALTHY" for state in component_states) or provider_state != "HEALTHY":
        return "UNKNOWN", sorted(set(reasons or ["REQUIRED_TELEMETRY_UNKNOWN"]))
    return "HEALTHY", []


def configured_ttls(env: Mapping[str, str]) -> tuple[dict[str, int], bool]:
    settings = (
        ("reporting", "WEATHER_LIVE_STATUS_REPORTING_TTL_SECONDS", DEFAULT_REPORTING_TTL_SECONDS, 300),
        ("producer", "WEATHER_LIVE_PRODUCER_TELEMETRY_TTL_SECONDS", DEFAULT_PRODUCER_TTL_SECONDS, 120),
        ("inference", "WEATHER_LIVE_INFERENCE_BATCH_TTL_SECONDS", DEFAULT_INFERENCE_TTL_SECONDS, 600),
    )
    values: dict[str, int] = {}
    valid = True
    for name, env_key, default, minimum in settings:
        raw = env.get(env_key)
        if raw is None:
            values[name] = default
            continue
        try:
            value = int(raw)
        except (TypeError, ValueError):
            value = 0
        if value < minimum or value > 86_400:
            valid = False
            value = default
        values[name] = value
    return values, valid


def completeness_status(telemetry: Mapping[str, Any]) -> dict[str, Any]:
    producer = telemetry.get("producer", {})
    inference = telemetry.get("inference", {})
    expected = EXPECTED_LOCATIONS
    producer_keys = producer.get("unique_location_hour_keys")
    producer_delivered = producer.get("events_delivered")
    producer_at = _parse_timestamp(producer.get("observed_at_utc"))
    inference_at = _parse_timestamp(inference.get("observed_at_utc"))
    inference_names = (
        "source_rows",
        "hourly_canonical_rows",
        "feature_ready_rows",
        "predicted_rows",
        "new_forecast_rows",
    )
    observed = {name: inference.get(name) for name in inference_names}
    result = {
        "state": "UNKNOWN",
        "expected_locations": expected,
        "producer_unique_location_hour_keys": producer_keys,
        "producer_events_delivered": producer_delivered,
        "inference_counts": observed,
        "reason_code": "COMPLETENESS_NOT_PROVABLE_FROM_CURRENT_TELEMETRY",
    }
    if producer_at is None or inference_at is None or producer.get("state") != "HEALTHY" or inference.get("state") != "HEALTHY":
        result["reason_code"] = "COMPLETENESS_TELEMETRY_UNKNOWN"
        return result
    lag = (inference_at - producer_at).total_seconds()
    if lag < -MAX_FUTURE_SKEW_SECONDS or lag > 900:
        return result
    if producer_delivered == 0:
        result["reason_code"] = "NO_NEW_PRODUCER_EVENTS_IN_LATEST_CYCLE"
        return result
    if (
        producer_delivered == expected
        and producer_keys == expected
        and all(observed.get(name) == expected for name in inference_names)
    ):
        result.update({"state": "PASS", "reason_code": None})
    else:
        result.update({"state": "DEGRADED", "reason_code": "INCOMPLETE_LOCATION_SLOT_BATCH"})
    return result


def build_status_document(
    delivery_result: Mapping[str, Any],
    telemetry: Mapping[str, Any],
    *,
    reported_at: datetime,
    ttl_seconds: Mapping[str, int],
    ttl_configuration_valid: bool = True,
) -> dict[str, Any]:
    """Create a bounded, secret-free status contract for the separate R2 status key."""
    health, reasons = delivery_health(delivery_result, telemetry)
    if not ttl_configuration_valid:
        health = "UNKNOWN"
        reasons.append("TELEMETRY_TTL_CONFIGURATION_INVALID")
    producer = dict(telemetry.get("producer", unknown_runtime_telemetry()["producer"]))
    inference = dict(telemetry.get("inference", unknown_runtime_telemetry()["inference"]))
    container_status = delivery_result.get("inference_container_status", "UNKNOWN")
    inference["container_status"] = (
        container_status.upper()
        if isinstance(container_status, str) and container_status.upper() in {"RUNNING", "UNAVAILABLE", "UNKNOWN"}
        else "UNKNOWN"
    )
    pointer_status = delivery_result.get("pointer_publication_status")
    publisher_state = "UNKNOWN"
    if delivery_result.get("status") == "FAIL":
        publisher_state = "DEGRADED"
    elif delivery_result.get("status") in {"PASS", "NO_CHANGE"}:
        publisher_state = "HEALTHY" if pointer_status in {"PUBLISHED_VERIFIED", "ALREADY_CURRENT"} else "DEGRADED"
    resource_state = delivery_result.get("resource_guard_status")
    if resource_state not in {"PASS", "FAIL"}:
        resource_state = "UNKNOWN"
    completeness = completeness_status(telemetry)
    timestamps = {
        "latest_source_timestamp_utc": delivery_result.get("latest_source_timestamp_utc"),
        "latest_source_retrieved_at_utc": delivery_result.get("latest_source_retrieved_at_utc"),
        "delta_commit_at_utc": delivery_result.get("delta_commit_at_utc"),
        "snapshot_exported_at_utc": delivery_result.get("snapshot_exported_at_utc"),
        "delta_observed_at_utc": delivery_result.get("delta_observed_at_utc"),
        "published_pointer_observed_at_utc": delivery_result.get("pointer_confirmed_at_utc"),
        "last_successful_delivery_at_utc": delivery_result.get("last_successful_delivery_at_utc"),
        "last_pointer_confirmed_at_utc": delivery_result.get("pointer_confirmed_at_utc"),
    }
    delta = {
        "observed_version": delivery_result.get("delta_version"),
        "published_version": delivery_result.get("published_delta_version"),
    }
    if delivery_result.get("status") == "NO_CHANGE" and delivery_result.get("pointer_publication_status") == "ALREADY_CURRENT":
        reasons = [reason for reason in reasons if reason != "PUBLISHER_VERIFICATION_INCOMPLETE"]
    document = {
        "schema_version": "weather-live-delivery-status/v1",
        "run_id": delivery_result.get("run_id"),
        "execution_id": delivery_result.get("execution_id"),
        "reported_at_utc": _utc_iso(reported_at),
        "execution_status": delivery_result.get("status", "UNKNOWN"),
        "error_category": delivery_result.get("error_category"),
        "component_health": health,
        "reason_codes": sorted(set(reasons))[:12],
        "ttl_seconds": dict(ttl_seconds),
        "timestamps": timestamps,
        "delta": delta,
        "delivery": {
            "state": "CURRENT" if pointer_status in {"PUBLISHED_VERIFIED", "ALREADY_CURRENT"} else "UNKNOWN",
            "pointer_status": pointer_status or "UNKNOWN",
            "remote_verification_status": delivery_result.get("remote_verification_status", "UNKNOWN"),
        },
        "resource_guard": {
            "status": resource_state,
            "cpu_percent": delivery_result.get("inference_cpu_percent"),
            "memory_percent": delivery_result.get("inference_memory_percent"),
        },
        "completeness": completeness,
        "components": {
            "producer": producer,
            "inference": inference,
            "publisher": {
                "state": publisher_state,
                "reason_code": delivery_result.get("error_category"),
                "observed_at_utc": delivery_result.get("ended_at_utc") or _utc_iso(reported_at),
                "execution_status": delivery_result.get("status", "UNKNOWN"),
                "pointer_status": pointer_status or "UNKNOWN",
                "remote_verification_status": delivery_result.get("remote_verification_status", "UNKNOWN"),
                "resource_guard_status": resource_state,
            },
        },
    }
    return document
