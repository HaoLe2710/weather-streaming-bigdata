from __future__ import annotations

from hashlib import sha256
import io
import json
from pathlib import Path
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from ops.azure_t2h import live_weather_r2_publisher as publisher


RUN_ID = publisher.RUN_ID
ENDPOINT = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
SUPPLIED_SNAPSHOT = Path(__file__).resolve().parents[1] / "results" / "dashboard-live-weather" / RUN_ID


class FakeClientError(Exception):
    def __init__(self, code: str, status: int):
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


def artifact_tree(root: Path, *, version: int = 12) -> Path:
    run_root = root / RUN_ID
    snapshot_id = f"delta-v{version}-{'d' * 20}"
    exported = "2026-11-29T05:31:14.648046Z"
    forecast = {
        "forecast_id": "a" * 64,
        "run_id": RUN_ID,
        "location_id": "loc-01",
        "feature_time_utc": "2026-11-29T05:00:00.000000Z",
        "target_time_utc": "2026-11-29T07:00:00.000000Z",
        "inference_time_utc": "2026-11-29T05:04:00.000000Z",
        "forecast_persisted_at_utc": "2026-11-29T05:04:01.000000Z",
        "source_timestamp_utc": "2026-11-29T05:00:00.000000Z",
        "source_retrieved_at_utc": "2026-11-29T05:01:00.000000Z",
        "prediction_temperature_c": 28.75,
        "forecast_lead_seconds": 6960,
        "model_id": publisher.MODEL_ID,
        "model_sha256": publisher.MODEL_SHA256,
        "feature_set_id": publisher.FEATURE_SET_ID,
        "feature_list_sha256": publisher.FEATURE_LIST_SHA256,
        "feature_count": 73,
        "forecast_horizon_hours": 2,
        "forecast_horizon_seconds": 7200,
        "provider": "Open-Meteo",
        "provider_endpoint": publisher.PROVIDER_ENDPOINT,
        "provider_model": "ecmwf_ifs",
        "source": "OPEN_METEO_LIVE_HOURLY",
        "source_event_id": "event-loc-01",
        "persistence_receipt_kind": "NEW_DELTA_WRITE",
        "persistence_record_sha256": "b" * 64,
        "minimum_useful_lead_seconds": 3600,
        "minimum_useful_lead_met": True,
    }
    snapshot = {
        "schema_version": publisher.SNAPSHOT_CONTRACT,
        "snapshot_id": snapshot_id,
        "run_id": RUN_ID,
        "snapshot_exported_at_utc": exported,
        "delta_table_version": version,
        "delta_commit_at_utc": "2026-11-29T05:00:00.000000Z",
        "record_count": 1,
        "latest_source_timestamp_utc": "2026-11-29T05:00:00.000000Z",
        "latest_source_retrieved_at_utc": "2026-11-29T05:01:00.000000Z",
        "freshness": {
            "max_age_seconds": 5400,
            "source_age_seconds_at_export": 1874.648046,
            "source_retrieval_age_seconds_at_export": 1814.648046,
            "state_at_export": "FRESH",
        },
        "source": {
            "snapshot_origin": "AZURE_READ_ONLY_DELTA_EXPORT",
            "execution_origin": "LIVE_PROSPECTIVE",
            "topic": publisher.TOPIC,
            "provider": "Open-Meteo",
            "provider_endpoint": publisher.PROVIDER_ENDPOINT,
            "provider_model": "ecmwf_ifs",
            "reference_semantics": "modeled provider forecast; not station observations",
        },
        "model_contract": {
            "model_id": publisher.MODEL_ID,
            "model_sha256": publisher.MODEL_SHA256,
            "feature_set_id": publisher.FEATURE_SET_ID,
            "feature_list_sha256": publisher.FEATURE_LIST_SHA256,
            "feature_count": 73,
            "forecast_horizon_hours": 2,
        },
        "forecasts": [forecast],
    }
    snapshot_bytes = json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode()
    manifest = {
        "schema_version": publisher.MANIFEST_CONTRACT,
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "delta_table_version": version,
        "snapshot_exported_at_utc": exported,
        "record_count": 1,
        "snapshot_bytes": len(snapshot_bytes),
        "snapshot_sha256": sha256(snapshot_bytes).hexdigest(),
    }
    manifest_bytes = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    pointer = {
        "schema_version": publisher.POINTER_CONTRACT,
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "delta_table_version": version,
        "snapshot_exported_at_utc": exported,
        "manifest_sha256": sha256(manifest_bytes).hexdigest(),
    }
    snapshot_dir = run_root / "snapshots" / snapshot_id
    snapshot_dir.mkdir(parents=True)
    (snapshot_dir / "snapshot.json").write_bytes(snapshot_bytes)
    (snapshot_dir / "manifest.json").write_bytes(manifest_bytes)
    (run_root / "current.json").write_text(json.dumps(pointer, sort_keys=True, separators=(",", ":")))
    return run_root


class FakeS3:
    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.etags: dict[str, str] = {}
        self.puts: list[str] = []
        self.writes: list[tuple[str, dict[str, object]]] = []
        self.lock = threading.Lock()
        self.fail_key: str | None = None
        self.fail_remaining: int | None = None

    def get_object(self, *, Bucket: str, Key: str):
        del Bucket
        with self.lock:
            if Key not in self.objects:
                raise FakeClientError("NoSuchKey", 404)
            payload = self.objects[Key]
            return {"Body": io.BytesIO(payload), "ContentLength": len(payload), "ETag": self.etags[Key]}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, **kwargs):
        del Bucket
        with self.lock:
            if Key == self.fail_key and (self.fail_remaining is None or self.fail_remaining > 0):
                if self.fail_remaining is not None:
                    self.fail_remaining -= 1
                raise FakeClientError("ServiceUnavailable", 503)
            if kwargs.get("IfNoneMatch") == "*" and Key in self.objects:
                raise FakeClientError("PreconditionFailed", 412)
            if "IfMatch" in kwargs and self.etags.get(Key) != kwargs["IfMatch"]:
                raise FakeClientError("PreconditionFailed", 412)
            self.objects[Key] = bytes(Body)
            self.etags[Key] = f'"opaque-etag-{len(self.puts)}"'
            self.puts.append(Key)
            self.writes.append((Key, dict(kwargs)))
            return {"ETag": self.etags[Key]}


def publish(run_root: Path, client: FakeS3):
    return publisher.publish_verified_snapshot(
        run_root,
        bucket="private-weather-live",
        endpoint=ENDPOINT,
        access_key_id="unit-test-key",
        secret_access_key="unit-test-secret",
        client=client,
        sleep=lambda _seconds: None,
    )


def status_document(*, execution_id: str = "00000000-0000-4000-8000-000000000001", last_success: str | None = None):
    return {
        "schema_version": "weather-live-delivery-status/v1",
        "run_id": RUN_ID,
        "execution_id": execution_id,
        "reported_at_utc": "2026-11-29T06:30:00.000Z",
        "execution_status": "NO_CHANGE",
        "error_category": None,
        "component_health": "UNKNOWN",
        "reason_codes": [],
        "ttl_seconds": {"reporting": 1200, "producer": 900, "inference": 7200},
        "timestamps": {
            "latest_source_timestamp_utc": "2026-11-29T05:00:00.000Z",
            "latest_source_retrieved_at_utc": "2026-11-29T05:01:00.000Z",
            "delta_commit_at_utc": "2026-11-29T05:00:00.000Z",
            "snapshot_exported_at_utc": "2026-11-29T05:31:14.648Z",
            "delta_observed_at_utc": "2026-11-29T06:29:50.000Z",
            "published_pointer_observed_at_utc": "2026-11-29T06:29:55.000Z",
            "last_successful_delivery_at_utc": last_success,
            "last_pointer_confirmed_at_utc": "2026-11-29T06:29:55.000Z",
        },
        "delta": {"observed_version": 12, "published_version": 12},
        "delivery": {
            "state": "CURRENT",
            "pointer_status": "ALREADY_CURRENT",
            "remote_verification_status": "SKIPPED",
        },
        "resource_guard": {"status": "PASS", "cpu_percent": 10.0, "memory_percent": 20.0},
        "completeness": {
            "state": "UNKNOWN",
            "expected_locations": 63,
            "producer_unique_location_hour_keys": None,
            "producer_events_delivered": None,
            "inference_counts": {
                "source_rows": None,
                "hourly_canonical_rows": None,
                "feature_ready_rows": None,
                "predicted_rows": None,
                "new_forecast_rows": None,
            },
            "reason_code": "COMPLETENESS_NOT_PROVABLE_FROM_CURRENT_TELEMETRY",
        },
        "components": {
            "producer": {
                "state": "UNKNOWN",
                "reason_code": "TELEMETRY_MISSING",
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
                "reason_code": "TELEMETRY_MISSING",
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
            "publisher": {
                "state": "HEALTHY",
                "reason_code": None,
                "observed_at_utc": "2026-11-29T06:30:00.000Z",
                "execution_status": "NO_CHANGE",
                "pointer_status": "ALREADY_CURRENT",
                "remote_verification_status": "SKIPPED",
                "resource_guard_status": "PASS",
            },
        },
    }


STATUS_ENV = {
    "WEATHER_LIVE_R2_ENDPOINT": ENDPOINT,
    "WEATHER_LIVE_R2_BUCKET": "private-weather-live",
    "WEATHER_LIVE_R2_ACCESS_KEY_ID": "unit-test-key",
    "WEATHER_LIVE_R2_SECRET_ACCESS_KEY": "unit-test-secret",
}


def test_local_snapshot_must_pass_pointer_manifest_snapshot_sha_and_identity(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    verified = publisher.verify_local_snapshot(run_root)
    assert verified.delta_version == 12
    assert verified.snapshot_id == "delta-v12-" + "d" * 20
    assert len(verified.snapshot_bytes) == verified.manifest["snapshot_bytes"]

    snapshot_path = run_root / "snapshots" / verified.snapshot_id / "snapshot.json"
    snapshot_path.write_bytes(snapshot_path.read_bytes() + b" ")
    with pytest.raises(publisher.R2PublishError, match="manifest and snapshot integrity"):
        publisher.verify_local_snapshot(run_root)


def test_local_integrity_verifier_rejects_duplicate_forecast_slots(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    pointer_path = run_root / "current.json"
    pointer = json.loads(pointer_path.read_text())
    snapshot_dir = run_root / "snapshots" / pointer["snapshot_id"]
    snapshot_path = snapshot_dir / "snapshot.json"
    snapshot = json.loads(snapshot_path.read_text())
    snapshot["forecasts"].append(dict(snapshot["forecasts"][0]))
    snapshot["record_count"] = 2
    snapshot_bytes = json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode()
    snapshot_path.write_bytes(snapshot_bytes)
    manifest_path = snapshot_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["record_count"] = 2
    manifest["snapshot_bytes"] = len(snapshot_bytes)
    manifest["snapshot_sha256"] = sha256(snapshot_bytes).hexdigest()
    manifest_bytes = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    manifest_path.write_bytes(manifest_bytes)
    pointer["manifest_sha256"] = sha256(manifest_bytes).hexdigest()
    pointer_path.write_text(json.dumps(pointer, sort_keys=True, separators=(",", ":")))

    with pytest.raises(publisher.R2PublishError, match="duplicate forecast identity"):
        publisher.verify_local_snapshot(run_root)


@pytest.mark.skipif(not (SUPPLIED_SNAPSHOT / "current.json").is_file(), reason="supplied Azure snapshot is not in this checkout")
def test_host_publisher_validator_accepts_the_supplied_snapshot_read_only() -> None:
    verified = publisher.verify_local_snapshot(SUPPLIED_SNAPSHOT)
    assert verified.delta_version == 12
    assert len(verified.snapshot["forecasts"]) == 756
    assert verified.snapshot_sha256 == "fcf25e14633e42c5266fd76f96d19a8622e215fb249de67d71f6e8a0d254518f"


def test_artifacts_are_create_only_verified_then_pointer_is_published_last(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    result = publish(run_root, client)

    assert result["upload_status"] == "PASS"
    assert result["remote_verification_status"] == "PASS"
    assert result["pointer_publication_status"] == "PUBLISHED_VERIFIED"
    assert client.puts == [
        f"weather/live/{RUN_ID}/snapshots/delta-v12-{'d' * 20}/snapshot.json",
        f"weather/live/{RUN_ID}/snapshots/delta-v12-{'d' * 20}/manifest.json",
        f"weather/live/{RUN_ID}/current.json",
    ]
    assert client.writes[0][1]["IfNoneMatch"] == "*"
    assert client.writes[1][1]["IfNoneMatch"] == "*"
    assert client.writes[2][1]["IfNoneMatch"] == "*"
    assert json.loads(client.objects[f"weather/live/{RUN_ID}/current.json"])["snapshot_id"] == "delta-v12-" + "d" * 20


def test_same_version_retry_is_idempotent_and_does_not_rewrite_objects(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    first = publish(run_root, client)
    puts_after_first = list(client.puts)
    second = publish(run_root, client)

    assert first["pointer_publication_status"] == "PUBLISHED_VERIFIED"
    assert second["pointer_publication_status"] == "ALREADY_CURRENT"
    assert client.puts == puts_after_first


def test_pointer_update_uses_remote_etag_only_as_conditional_cas_token(tmp_path: Path) -> None:
    older = artifact_tree(tmp_path / "older", version=12)
    newer = artifact_tree(tmp_path / "newer", version=13)
    client = FakeS3()

    publish(older, client)
    publish(newer, client)

    pointer_key = f"weather/live/{RUN_ID}/current.json"
    pointer_writes = [kwargs for key, kwargs in client.writes if key == pointer_key]
    assert len(pointer_writes) == 2
    assert pointer_writes[0]["IfNoneMatch"] == "*"
    assert pointer_writes[1]["IfMatch"] == '"opaque-etag-2"'
    assert pointer_writes[1]["IfMatch"] != sha256(client.objects[pointer_key]).hexdigest()


def test_missing_manifest_upload_never_publishes_current_pointer(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    client.fail_key = f"weather/live/{RUN_ID}/snapshots/delta-v12-{'d' * 20}/manifest.json"

    with pytest.raises(publisher.R2PublishError) as error:
        publish(run_root, client)
    assert error.value.category == "R2_UNAVAILABLE"
    assert f"weather/live/{RUN_ID}/current.json" not in client.objects


def test_failed_pointer_update_can_retry_after_artifacts_are_verified(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    pointer_key = f"weather/live/{RUN_ID}/current.json"
    client.fail_key = pointer_key
    with pytest.raises(publisher.R2PublishError):
        publish(run_root, client)
    assert pointer_key not in client.objects
    client.fail_key = None
    result = publish(run_root, client)
    assert result["pointer_publication_status"] == "PUBLISHED_VERIFIED"


def test_immutable_key_with_different_remote_bytes_is_rejected(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    candidate = publisher.verify_local_snapshot(run_root)
    client.objects[candidate.snapshot_key] = b"different"
    client.etags[candidate.snapshot_key] = '"not-a-content-hash"'

    with pytest.raises(publisher.R2PublishError) as error:
        publish(run_root, client)
    assert error.value.category == "IMMUTABLE_OBJECT_CONFLICT"
    assert candidate.pointer_key not in client.objects


def test_older_local_pointer_cannot_roll_back_a_newer_remote_pointer(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path, version=12)
    client = FakeS3()
    client.objects[f"weather/live/{RUN_ID}/current.json"] = json.dumps(
        {
            "schema_version": publisher.POINTER_CONTRACT,
            "run_id": RUN_ID,
            "snapshot_id": f"delta-v13-{'e' * 20}",
            "delta_table_version": 13,
            "snapshot_exported_at_utc": "2026-11-29T06:00:00.000000Z",
            "manifest_sha256": "f" * 64,
        }
    ).encode()
    client.etags[f"weather/live/{RUN_ID}/current.json"] = '"opaque-etag"'

    result = publish(run_root, client)
    assert result["pointer_publication_status"] == "SKIPPED_NEWER_REMOTE"
    assert client.puts == []


def test_same_delta_version_with_different_snapshot_is_a_conflict(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    client.objects[f"weather/live/{RUN_ID}/current.json"] = json.dumps(
        {
            "schema_version": publisher.POINTER_CONTRACT,
            "run_id": RUN_ID,
            "snapshot_id": f"delta-v12-{'e' * 20}",
            "delta_table_version": 12,
            "snapshot_exported_at_utc": "2026-11-29T05:31:14.648046Z",
            "manifest_sha256": "f" * 64,
        }
    ).encode()
    client.etags[f"weather/live/{RUN_ID}/current.json"] = '"opaque-etag"'

    with pytest.raises(publisher.R2PublishError) as error:
        publish(run_root, client)
    assert error.value.category == "SAME_VERSION_CONFLICT"


def test_transient_r2_failure_retries_with_bounded_backoff(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    client.fail_key = f"weather/live/{RUN_ID}/snapshots/delta-v12-{'d' * 20}/snapshot.json"
    client.fail_remaining = 1

    result = publish(run_root, client)
    assert result["retry_count"] == 1
    assert result["pointer_publication_status"] == "PUBLISHED_VERIFIED"


def test_concurrent_publishers_never_replace_pointer_with_an_older_delta_version(tmp_path: Path) -> None:
    older = artifact_tree(tmp_path / "older", version=12)
    newer = artifact_tree(tmp_path / "newer", version=13)
    client = FakeS3()
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda root: publish(root, client), (older, newer)))

    current = json.loads(client.objects[f"weather/live/{RUN_ID}/current.json"])
    assert current["delta_table_version"] == 13
    assert all(result["remote_verification_status"] in {"PASS", "SKIPPED"} for result in results)


def test_invalid_endpoint_and_missing_credentials_fail_closed(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    with pytest.raises(publisher.R2PublishError) as missing:
        publisher.publish_verified_snapshot(
            run_root,
            bucket="",
            endpoint=ENDPOINT,
            access_key_id="",
            secret_access_key="",
            client=FakeS3(),
        )
    assert missing.value.category == "R2_CREDENTIALS_NOT_CONFIGURED"
    with pytest.raises(publisher.R2PublishError) as invalid:
        publisher.publish_verified_snapshot(
            run_root,
            bucket="private-weather-live",
            endpoint="https://example.com/0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
            access_key_id="key",
            secret_access_key="secret",
            client=FakeS3(),
        )
    assert invalid.value.category == "R2_CONFIGURATION_INVALID"


def test_no_change_status_heartbeat_updates_separate_key_without_touching_snapshot_pointer(tmp_path: Path) -> None:
    run_root = artifact_tree(tmp_path)
    client = FakeS3()
    publish(run_root, client)
    pointer_key = f"weather/live/{RUN_ID}/current.json"
    status_key = f"weather/live/{RUN_ID}/status/current.json"
    pointer_before = client.objects[pointer_key]
    puts_before = len(client.puts)

    result = publisher.publish_status_document(status_document(), env=STATUS_ENV, client=client, sleep=lambda _: None)

    assert result["status_document_status"] == "PUBLISHED_VERIFIED"
    assert client.objects[pointer_key] == pointer_before
    assert client.puts[puts_before:] == [status_key]
    stored = json.loads(client.objects[status_key])
    unsigned = {key: value for key, value in stored.items() if key != "status_sha256"}
    assert stored["status_sha256"] == sha256(
        json.dumps(unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def test_status_update_preserves_last_successful_delivery_when_no_change(tmp_path: Path) -> None:
    client = FakeS3()
    first = status_document(last_success="2026-11-29T06:00:00.000Z")
    second = status_document(execution_id="00000000-0000-4000-8000-000000000002")

    publisher.publish_status_document(first, env=STATUS_ENV, client=client, sleep=lambda _: None)
    publisher.publish_status_document(second, env=STATUS_ENV, client=client, sleep=lambda _: None)

    stored = json.loads(client.objects[f"weather/live/{RUN_ID}/status/current.json"])
    assert stored["execution_id"] == second["execution_id"]
    assert stored["timestamps"]["last_successful_delivery_at_utc"] == "2026-11-29T06:00:00.000Z"
    assert all(key == f"weather/live/{RUN_ID}/status/current.json" for key in client.puts)


def test_concurrent_status_writers_use_bounded_conditional_cas(tmp_path: Path) -> None:
    client = FakeS3()
    documents = [
        status_document(execution_id="00000000-0000-4000-8000-000000000011"),
        status_document(execution_id="00000000-0000-4000-8000-000000000012"),
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda document: publisher.publish_status_document(
                    document,
                    env=STATUS_ENV,
                    client=client,
                    sleep=lambda _: None,
                ),
                documents,
            )
        )

    assert all(result["status_document_status"] == "PUBLISHED_VERIFIED" for result in results)
    status_key = f"weather/live/{RUN_ID}/status/current.json"
    assert all(key == status_key for key in client.puts)
    assert all(
        ("IfNoneMatch" in kwargs) ^ ("IfMatch" in kwargs)
        for key, kwargs in client.writes
        if key == status_key
    )
    assert publisher._validate_remote_status(client.objects[status_key])["schema_version"] == publisher.STATUS_CONTRACT


def test_status_document_is_bounded_and_rejects_unexpected_fields() -> None:
    with pytest.raises(publisher.R2PublishError) as unexpected:
        publisher.publish_status_document(
            {**status_document(), "raw_log": "must not be accepted"},
            env=STATUS_ENV,
            client=FakeS3(),
        )
    assert unexpected.value.category == "STATUS_DOCUMENT_INVALID"

    invalid_count = status_document()
    invalid_count["components"]["producer"]["requested_locations"] = "63"
    with pytest.raises(publisher.R2PublishError) as invalid:
        publisher.publish_status_document(invalid_count, env=STATUS_ENV, client=FakeS3())
    assert invalid.value.category == "STATUS_DOCUMENT_INVALID"

    oversized = status_document()
    oversized["components"] = {"publisher": {"unexpected": "x" * 20_000}}
    with pytest.raises(publisher.R2PublishError) as too_large:
        publisher.publish_status_document(oversized, env=STATUS_ENV, client=FakeS3())
    assert too_large.value.category in {"STATUS_DOCUMENT_INVALID", "STATUS_DOCUMENT_CONTENTION"}
