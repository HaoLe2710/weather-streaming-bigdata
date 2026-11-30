from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import subprocess

from ops.azure_t2h import live_weather_observability as observability


NOW = datetime(2026, 11, 29, 6, 30, tzinfo=timezone.utc)
TOPIC = observability.EXPECTED_TOPIC


def _producer_event(timestamp: datetime = NOW - timedelta(seconds=60), **overrides):
    event = {
        "topic": TOPIC,
        "mode": "daemon",
        "safe_hour": "2026-11-29T05:00:00Z",
        "requested_locations": 63,
        "successful_locations": 63,
        "failed_locations": {},
        "failed_location_ids": [],
        "events_built": 63,
        "events_enqueued": 63,
        "events_delivered": 63,
        "delivery_failures": [],
        "producer_flush_remaining": 0,
        "same_hour_cache_skips": 0,
        "unique_location_hour_keys": 63,
        "api_request_count": 1,
    }
    event.update(overrides)
    return f"{timestamp.isoformat().replace('+00:00', 'Z')} {json.dumps(event)}"


def _inference_event(timestamp: datetime = NOW, **overrides):
    event = {
        "batch_id": 42,
        "source_rows": 63,
        "hourly_canonical_rows": 63,
        "feature_ready_rows": 63,
        "predicted_rows": 63,
        "new_forecast_rows": 63,
        "duplicate_conflict_keys": 0,
        "gap_in_history_rows": 0,
        "invalid_provenance_rows": 0,
        "nonpositive_live_lead_rows": 0,
        "rejected_rows": 0,
    }
    event.update(overrides)
    return f"{timestamp.isoformat().replace('+00:00', 'Z')} {json.dumps(event)}"


def test_producer_same_safe_hour_cache_skip_is_healthy_without_new_events():
    telemetry = observability._producer_telemetry(
        _producer_event(events_built=0, events_enqueued=0, events_delivered=0, same_hour_cache_skips=63, unique_location_hour_keys=0, api_request_count=0),
        NOW,
        900,
    )

    assert telemetry["state"] == "HEALTHY"
    assert telemetry["provider_status"] == "UNKNOWN"
    assert telemetry["provider_reason_code"] == "SAFE_HOUR_ALREADY_CACHED"
    assert telemetry["events_delivered"] == 0
    assert telemetry["same_hour_cache_skips"] == 63

    current_provider_poll = observability._producer_telemetry(_producer_event(), NOW, 900)
    assert current_provider_poll["state"] == "HEALTHY"
    assert current_provider_poll["provider_status"] == "HEALTHY"
    assert current_provider_poll["api_request_count"] == 1
    assert current_provider_poll["events_delivered"] == 63

    future_safe_hour = observability._producer_telemetry(
        _producer_event(safe_hour="2026-11-29T06:00:00Z"), NOW, 900
    )
    assert future_safe_hour["state"] == "DEGRADED"
    assert future_safe_hour["reason_code"] == "PRODUCER_SAFE_HOUR_IN_FUTURE"


def test_safe_hour_cache_skip_does_not_claim_provider_or_pipeline_health():
    producer = observability._producer_telemetry(
        _producer_event(
            events_built=0,
            events_enqueued=0,
            events_delivered=0,
            same_hour_cache_skips=63,
            unique_location_hour_keys=0,
            api_request_count=0,
        ),
        NOW,
        900,
    )
    inference = observability._inference_telemetry(_inference_event(), NOW, 7_200)
    health, reasons = observability.delivery_health(
        {"status": "NO_CHANGE", "remote_verification_status": "PASS", "resource_guard_status": "PASS"},
        {"producer": producer, "inference": inference},
    )
    assert producer["state"] == "HEALTHY"
    assert producer["provider_status"] == "UNKNOWN"
    assert health == "UNKNOWN"
    assert "SAFE_HOUR_ALREADY_CACHED" in reasons


def test_producer_failure_and_wrong_topic_are_degraded():
    failed = observability._producer_telemetry(_producer_event(delivery_failures=["opaque"]), NOW, 900)
    wrong_topic = observability._producer_telemetry(_producer_event(topic="wrong-topic"), NOW, 900)

    assert (failed["state"], failed["reason_code"]) == ("DEGRADED", "PRODUCER_CYCLE_FAILED")
    assert (wrong_topic["state"], wrong_topic["reason_code"]) == ("DEGRADED", "PRODUCER_TELEMETRY_INVALID")
    assert "opaque" not in json.dumps(failed)


def test_empty_failure_map_and_ids_are_valid_for_all_63_locations():
    telemetry = observability._producer_telemetry(
        _producer_event(
            failed_locations={},
            failed_location_ids=[],
            requested_locations=63,
            successful_locations=63,
        ),
        NOW,
        900,
    )

    assert telemetry["state"] == "HEALTHY"
    assert telemetry["provider_status"] == "HEALTHY"
    assert telemetry["failed_location_count"] == 0


def test_nonempty_failure_map_is_degraded_without_exposing_failure_details():
    telemetry = observability._producer_telemetry(
        _producer_event(
            failed_locations={"loc-1": "HTTPError: private provider detail"},
            failed_location_ids=["loc-1"],
            successful_locations=62,
            events_built=62,
            events_enqueued=62,
            events_delivered=62,
            unique_location_hour_keys=62,
        ),
        NOW,
        900,
    )

    assert telemetry["state"] == "DEGRADED"
    assert telemetry["provider_status"] == "DEGRADED"
    assert telemetry["failed_location_count"] == 1
    assert "private provider detail" not in json.dumps(telemetry)


def test_legacy_failed_location_list_remains_supported():
    telemetry = observability._producer_telemetry(
        _producer_event(
            failed_locations=["loc-1"],
            failed_location_ids=["loc-1"],
            successful_locations=62,
            events_built=62,
            events_enqueued=62,
            events_delivered=62,
            unique_location_hour_keys=62,
        ),
        NOW,
        900,
    )

    assert telemetry["state"] == "DEGRADED"
    assert telemetry["failed_location_count"] == 1


def test_legacy_failed_location_list_does_not_require_new_ids_field():
    timestamp, body = _producer_event(failed_locations=["loc-1"]).split(" ", 1)
    payload = json.loads(body)
    payload.pop("failed_location_ids")

    telemetry = observability._producer_telemetry(
        f"{timestamp} {json.dumps(payload)}", NOW, 900
    )

    assert telemetry["state"] == "DEGRADED"
    assert telemetry["failed_location_count"] == 1


def test_malformed_failure_metadata_is_never_healthy():
    malformed_metadata = [
        {"failed_locations": {"loc-1": "reason"}, "failed_location_ids": []},
        {"failed_locations": {"": "reason"}, "failed_location_ids": [""]},
        {"failed_locations": {"loc-1": ""}, "failed_location_ids": ["loc-1"]},
        {"failed_locations": {"loc-1": None}, "failed_location_ids": ["loc-1"]},
        {"failed_locations": "loc-1", "failed_location_ids": ["loc-1"]},
        {"failed_locations": ["", "loc-1"], "failed_location_ids": ["", "loc-1"]},
        {"failed_locations": ["loc-1"], "failed_location_ids": ["loc-2"]},
        {"failed_locations": ["loc-1", "loc-1"], "failed_location_ids": ["loc-1", "loc-1"]},
        {"failed_locations": {}, "failed_location_ids": ""},
        {"failed_locations": {}, "failed_location_ids": ["loc-1"]},
    ]

    for malformed in malformed_metadata:
        overrides = {"failed_locations": []}
        overrides.update(malformed)
        telemetry = observability._producer_telemetry(_producer_event(**overrides), NOW, 900)
        assert telemetry["state"] == "DEGRADED", malformed
        assert telemetry["reason_code"] == "PRODUCER_TELEMETRY_INVALID", malformed


def test_invalid_producer_timestamps_remain_rejected():
    invalid_safe_hour = observability._producer_telemetry(
        _producer_event(safe_hour="not-a-timestamp"), NOW, 900
    )
    malformed_observed_at = observability._producer_telemetry(
        "2026-13-29T06:30:00Z " + json.dumps(json.loads(_producer_event().split(" ", 1)[1])),
        NOW,
        900,
    )

    assert (invalid_safe_hour["state"], invalid_safe_hour["reason_code"]) == (
        "DEGRADED",
        "PRODUCER_TELEMETRY_INVALID",
    )
    assert (malformed_observed_at["state"], malformed_observed_at["reason_code"]) == (
        "UNKNOWN",
        "PRODUCER_TELEMETRY_MISSING",
    )


def test_running_inference_without_batch_is_unknown_not_healthy():
    telemetry = observability._inference_telemetry("Spark container is running", NOW, 7_200)
    assert telemetry["state"] == "UNKNOWN"
    assert telemetry["reason_code"] == "INFERENCE_BATCH_MISSING"


def test_inference_contract_counters_and_empty_predictions_are_degraded():
    gap = observability._inference_telemetry(_inference_event(gap_in_history_rows=1), NOW, 7_200)
    empty = observability._inference_telemetry(_inference_event(feature_ready_rows=0, predicted_rows=0, new_forecast_rows=0), NOW, 7_200)

    assert gap["state"] == "DEGRADED"
    assert empty["state"] == "DEGRADED"


def test_missing_stale_and_future_telemetry_are_unknown():
    missing = observability._producer_telemetry("unstructured log line", NOW, 900)
    stale = observability._inference_telemetry(
        _inference_event(NOW - timedelta(hours=3)), NOW, 7_200
    )
    future = observability._producer_telemetry(
        _producer_event(NOW + timedelta(minutes=3)), NOW, 900
    )

    assert (missing["state"], missing["reason_code"]) == ("UNKNOWN", "PRODUCER_TELEMETRY_MISSING")
    assert (stale["state"], stale["reason_code"]) == ("UNKNOWN", "TELEMETRY_EXPIRED")
    assert (future["state"], future["reason_code"]) == ("UNKNOWN", "CLOCK_SKEW")


def test_completeness_requires_correlated_complete_63_location_batch():
    producer = observability._producer_telemetry(_producer_event(), NOW, 900)
    inference = observability._inference_telemetry(_inference_event(), NOW, 7_200)
    complete = observability.completeness_status({"producer": producer, "inference": inference})
    incomplete_metrics = observability._inference_telemetry(_inference_event(new_forecast_rows=62), NOW, 7_200)
    incomplete = observability.completeness_status({"producer": producer, "inference": incomplete_metrics})

    assert complete["state"] == "PASS"
    assert incomplete["state"] == "DEGRADED"
    assert incomplete["reason_code"] == "INCOMPLETE_LOCATION_SLOT_BATCH"


def test_collector_bounds_log_reads_and_does_not_forward_r2_credentials(tmp_path):
    producer_line = _producer_event()
    inference_line = _inference_event()
    calls = []

    def fake_run(command, **kwargs):
        calls.append((command, kwargs))
        output = producer_line if "live-hourly-producer-t2h" in command else inference_line
        return subprocess.CompletedProcess(command, 0, output, "")

    env = {
        "WEATHER_LIVE_R2_ACCESS_KEY_ID": "must-not-be-forwarded",
        "WEATHER_LIVE_R2_SECRET_ACCESS_KEY": "must-not-be-forwarded",
        "WEATHER_AZURE_RUNTIME": "1",
    }
    telemetry = observability.collect_runtime_telemetry(str(tmp_path), env, fake_run, NOW)

    assert len(calls) == 2
    for command, kwargs in calls:
        assert "--timestamps" in command
        assert command[command.index("--tail") + 1] == "500"
        assert "WEATHER_LIVE_R2_ACCESS_KEY_ID" not in kwargs["env"]
        assert "WEATHER_LIVE_R2_SECRET_ACCESS_KEY" not in kwargs["env"]
    assert telemetry["producer"]["state"] == "HEALTHY"
    assert telemetry["inference"]["state"] == "HEALTHY"
