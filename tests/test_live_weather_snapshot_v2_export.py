from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import inspect
import json
from pathlib import Path

import pytest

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
from ops.azure_t2h import live_weather_v2_publisher as publisher
from spark.jobs import live_weather_snapshot_v2_export as v2


UTC = timezone.utc
RUN_ID = v2.RUN_ID
LOCATIONS = [f"loc-{index:03d}" for index in range(1, 64)]
EXPORT_AT = datetime(2026, 11, 28, 17, tzinfo=UTC)


def projected(location_id: str, feature_time: datetime) -> dict:
    target = feature_time + timedelta(hours=2)
    inference = feature_time + timedelta(minutes=4)
    row = {
        "forecast_id": deterministic_t2h_forecast_id(location_id, feature_time, target),
        "location_id": location_id,
        "feature_time": feature_time,
        "target_time": target,
        "inference_time": inference,
        "prediction_temperature_c": 27.5,
        "model_id": MODEL_ID,
        "model_sha256": MODEL_SHA256,
        "feature_set_id": FEATURE_SET_ID,
        "feature_list_sha256": FEATURE_LIST_SHA256,
        "feature_count": FEATURE_COUNT,
        "forecast_horizon_hours": FORECAST_HORIZON_HOURS,
        "execution_origin": "LIVE_PROSPECTIVE",
        "provider": PROVIDER_NAME,
        "provider_endpoint": LIVE_ENDPOINT,
        "provider_model": PROVIDER_MODEL,
        "source": LIVE_SOURCE,
        "source_event_id": f"engineering-fixture-{location_id}-{feature_time.isoformat()}",
        "source_timestamp": feature_time,
        "source_retrieved_at": feature_time + timedelta(minutes=1),
        "forecast_lead_seconds": 6_960.0,
        "minimum_useful_lead_seconds": 3_600,
        "minimum_useful_lead_met": True,
    }
    receipt = {
        "forecast_id": row["forecast_id"],
        "location_id": location_id,
        "target_time": target,
        "forecast_persisted_at": inference + timedelta(seconds=1),
        "persistence_receipt_kind": "NEW_DELTA_WRITE",
        "record_sha256": v2.v1.forecast_record_sha256(row),
    }
    return v2.v1._validate_and_project_forecast(row, receipt, run_id=RUN_ID)


def records_for(cycle_count: int) -> tuple[list[dict], list[dict]]:
    latest_feature = datetime(2026, 11, 28, 16, tzinfo=UTC)
    rows = [
        projected(location_id, latest_feature - timedelta(hours=cycle))
        for cycle in range(cycle_count)
        for location_id in LOCATIONS
    ]
    rows.sort(key=lambda row: (row["target_time_utc"][:10], row["location_id"], row["target_time_utc"], row["forecast_id"]))
    latest = [row for row in rows if row["feature_time_utc"] == v2._iso(latest_feature, field="feature_time")]
    return rows, latest


def bundle(tmp_path: Path, cycles: int, version: int = 1) -> dict:
    rows, latest = records_for(cycles)
    return v2.build_v2_bundle(
        run_root=tmp_path / RUN_ID,
        latest_cycle_forecasts=latest,
        timeline_records=iter(rows),
        historical_record_count=len(rows),
        delta_table_version=version,
        delta_commit_at=EXPORT_AT - timedelta(minutes=1),
        exported_at=EXPORT_AT,
        location_ids=LOCATIONS,
    )


def test_v2_export_emits_bounded_summary_and_pages_for_4032_and_larger_histories(tmp_path: Path) -> None:
    normal = bundle(tmp_path / "normal", 64)
    larger = bundle(tmp_path / "larger", 256)

    assert normal["historical_record_count"] == 4_032
    assert larger["historical_record_count"] == 16_128
    assert normal["new_object_count"] > 0
    assert larger["new_object_count"] > normal["new_object_count"]
    for result, run_root in (
        (normal, tmp_path / "normal" / RUN_ID),
        (larger, tmp_path / "larger" / RUN_ID),
    ):
        summary_path = Path(result["bundle_path"]).with_name("summary.json")
        summary_bytes = summary_path.read_bytes()
        summary = json.loads(summary_bytes)
        assert len(summary["latest_cycle"]["forecasts"]) == 63
        assert summary["total_historical_forecast_count"] == result["historical_record_count"]
        assert len(summary_bytes) <= v2.MAX_SUMMARY_BYTES
        bundle_data = json.loads(Path(result["bundle_path"]).read_text(encoding="utf-8"))
        page_sizes = []
        for item in bundle_data["objects"]:
            payload = (run_root / "v2" / "objects" / "sha256" / item["local_object_name"]).read_bytes()
            parsed = json.loads(payload)
            if parsed.get("schema_version") == v2.PAGE_SCHEMA:
                assert parsed["record_count"] <= 64
                assert len(parsed["forecasts"]) <= 64
                page_sizes.append(len(payload))
        assert page_sizes
        assert max(page_sizes) <= v2.MAX_TIMELINE_PAGE_BYTES
    normal_summary_bytes = Path(normal["bundle_path"]).with_name("summary.json").stat().st_size
    larger_summary_bytes = Path(larger["bundle_path"]).with_name("summary.json").stat().st_size
    assert abs(larger_summary_bytes - normal_summary_bytes) < 32


def test_incomplete_latest_cycle_never_falls_back_to_older_complete_cycle(tmp_path: Path) -> None:
    latest_feature = datetime(2026, 11, 28, 16, tzinfo=UTC)
    older = [projected(location_id, latest_feature - timedelta(hours=1)) for location_id in LOCATIONS]
    newest = [projected(location_id, latest_feature) for location_id in LOCATIONS[:-1]]
    all_rows = sorted(older + newest, key=lambda row: (row["target_time_utc"][:10], row["location_id"], row["target_time_utc"], row["forecast_id"]))
    result = v2.build_v2_bundle(
        run_root=tmp_path / RUN_ID,
        latest_cycle_forecasts=newest,
        timeline_records=all_rows,
        historical_record_count=len(all_rows),
        delta_table_version=1,
        delta_commit_at=EXPORT_AT - timedelta(minutes=1),
        exported_at=EXPORT_AT,
        location_ids=LOCATIONS,
    )
    summary = json.loads(Path(result["bundle_path"]).with_name("summary.json").read_text(encoding="utf-8"))
    assert summary["latest_cycle"]["state"] == "INCOMPLETE"
    assert summary["latest_cycle"]["observed_location_count"] == 62
    assert len(summary["latest_cycle"]["forecasts"]) == 62
    assert {row["feature_time_utc"] for row in summary["latest_cycle"]["forecasts"]} == {
        v2._iso(latest_feature, field="feature_time")
    }


def test_incremental_export_reuses_immutable_history_and_fails_closed_outside_active_window(tmp_path: Path) -> None:
    run_root = tmp_path / RUN_ID
    old_feature = datetime(2026, 11, 20, 16, tzinfo=UTC)
    old_rows = [projected(location_id, old_feature) for location_id in LOCATIONS]
    initial = v2.build_v2_bundle(
        run_root=run_root,
        latest_cycle_forecasts=old_rows,
        timeline_records=old_rows,
        historical_record_count=63,
        delta_table_version=1,
        delta_commit_at=old_feature + timedelta(minutes=59),
        exported_at=old_feature + timedelta(hours=1),
        location_ids=LOCATIONS,
    )
    initial_bundle = json.loads(Path(initial["bundle_path"]).read_text(encoding="utf-8"))
    old_page_hashes = {
        item["sha256"]
        for item in initial_bundle["objects"]
        if json.loads((run_root / "v2" / "objects" / "sha256" / item["local_object_name"]).read_bytes()).get("schema_version") == v2.PAGE_SCHEMA
    }
    snapshot_dir = Path(initial["bundle_path"]).parent
    state = v2._load_state(snapshot_dir / "index_state.next.json")
    assert state is not None
    v2._save_state(run_root / "v2" / "index_state.json", state)
    pending_path = run_root / "v2" / "pending.json"
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    pending["published_at_utc"] = "2026-11-20T17:01:00Z"
    pending_path.write_text(json.dumps(pending), encoding="utf-8")

    current_feature = datetime(2026, 11, 28, 16, tzinfo=UTC)
    current_rows = [projected(location_id, current_feature) for location_id in LOCATIONS]
    next_result = v2.build_v2_bundle(
        run_root=run_root,
        latest_cycle_forecasts=current_rows,
        timeline_records=current_rows,
        historical_record_count=126,
        delta_table_version=2,
        delta_commit_at=EXPORT_AT - timedelta(minutes=1),
        exported_at=EXPORT_AT,
        location_ids=LOCATIONS,
        previous_state=state,
        active_window=(date(2026, 11, 27), date(2026, 11, 30)),
    )
    next_bundle = json.loads(Path(next_result["bundle_path"]).read_text(encoding="utf-8"))
    assert old_page_hashes.isdisjoint({item["sha256"] for item in next_bundle["objects"]})

    with pytest.raises(v2.V2ExportError, match="outside the incremental timeline window"):
        v2.build_v2_bundle(
            run_root=tmp_path / "bad" / RUN_ID,
            latest_cycle_forecasts=current_rows,
            timeline_records=current_rows,
            historical_record_count=127,
            delta_table_version=2,
            delta_commit_at=EXPORT_AT - timedelta(minutes=1),
            exported_at=EXPORT_AT,
            location_ids=LOCATIONS,
            previous_state=state,
            active_window=(date(2026, 11, 27), date(2026, 11, 30)),
        )


def test_spark_export_path_never_materializes_the_full_v1_snapshot() -> None:
    source = inspect.getsource(v2.export_v2_from_spark)
    assert "build_snapshot(" not in source
    assert "toLocalIterator()" in inspect.getsource(v2._iter_projected_rows)
    assert "timeline_frame = (" in source
    assert ".filter((F.col(\"target_time\")" in source


class FakeR2Error(Exception):
    def __init__(self, code: str, status: int) -> None:
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class FakeR2:
    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, str]] = {}
        self.before_current_write = None

    @staticmethod
    def _etag(payload: bytes) -> str:
        return f'"{v2._sha256(payload)}"'

    def get_object(self, *, Bucket: str, Key: str) -> dict:
        value = self.objects.get(Key)
        if value is None:
            raise FakeR2Error("NoSuchKey", 404)
        payload, etag = value
        return {"Body": payload, "ContentLength": len(payload), "ETag": etag}

    def put_object(self, **values) -> dict:
        key = values["Key"]
        previous = self.objects.get(key)
        if key == publisher.CURRENT_POINTER_KEY and self.before_current_write:
            self.before_current_write(self)
            self.before_current_write = None
            previous = self.objects.get(key)
        if values.get("IfNoneMatch") == "*" and previous is not None:
            raise FakeR2Error("PreconditionFailed", 412)
        if values.get("IfMatch") is not None and (previous is None or previous[1] != values["IfMatch"]):
            raise FakeR2Error("PreconditionFailed", 412)
        payload = bytes(values["Body"])
        self.objects[key] = (payload, self._etag(payload))
        return {"ETag": self.objects[key][1]}


def publish(bundle_result: dict, client: FakeR2) -> dict:
    return publisher.publish_v2_bundle(
        bundle_result["bundle_path"],
        bucket="weather-live-forecasts-test",
        endpoint="https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        access_key_id="test-read-write-access-key",
        secret_access_key="test-secret-key-not-used-outside-fake",
        client=client,
        sleep=lambda _seconds: None,
        now=lambda: datetime(2026, 11, 28, 17, 1, tzinfo=UTC),
    )


def test_v2_publisher_verifies_objects_then_moves_only_v2_pointer_and_is_idempotent(tmp_path: Path) -> None:
    candidate = bundle(tmp_path, 1)
    client = FakeR2()
    result = publish(candidate, client)

    assert result["status"] == "PUBLISHED_VERIFIED"
    assert publisher.CURRENT_POINTER_KEY in client.objects
    assert f"weather/live/{RUN_ID}/current.json" not in client.objects
    local_pointer_path = tmp_path / RUN_ID / "v2" / "current.json"
    local_pointer = json.loads(local_pointer_path.read_text(encoding="utf-8"))
    assert local_pointer["snapshot_id"] == candidate["snapshot_id"]
    assert local_pointer["published_at_utc"] == "2026-11-28T17:01:00.000Z"

    retry = publish(candidate, client)
    assert retry["status"] == "NO_CHANGE"
    assert json.loads(client.objects[publisher.CURRENT_POINTER_KEY][0])["snapshot_id"] == candidate["snapshot_id"]


@pytest.mark.parametrize("failure", ["missing", "checksum"])
def test_v2_publisher_never_moves_pointer_when_a_local_artifact_is_missing_or_corrupt(tmp_path: Path, failure: str) -> None:
    candidate = bundle(tmp_path, 1)
    bundle_json = json.loads(Path(candidate["bundle_path"]).read_text(encoding="utf-8"))
    target = bundle_json["objects"][0]
    object_path = tmp_path / RUN_ID / "v2" / "objects" / "sha256" / target["local_object_name"]
    if failure == "missing":
        object_path.unlink()
    else:
        object_path.write_bytes(object_path.read_bytes() + b" ")
    client = FakeR2()
    with pytest.raises(publisher.V2PublishError, match="local V2 object"):
        publish(candidate, client)
    assert publisher.CURRENT_POINTER_KEY not in client.objects


def test_v2_publisher_rejects_rollback_and_concurrent_pointer_change(tmp_path: Path) -> None:
    first = bundle(tmp_path / "first", 1, version=1)
    client = FakeR2()
    publish(first, client)
    older = bundle(tmp_path / "older", 1, version=0)
    with pytest.raises(publisher.V2PublishError, match="older than the current R2 pointer"):
        publish(older, client)

    run_root = tmp_path / "first" / RUN_ID
    previous_state = v2._load_state(run_root / "v2" / "index_state.json")
    assert previous_state is not None
    pending_path = run_root / "v2" / "pending.json"
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    pending["published_at_utc"] = "2026-11-28T17:01:00.000Z"
    pending_path.write_text(json.dumps(pending), encoding="utf-8")
    latest_feature = datetime(2026, 11, 28, 17, tzinfo=UTC)
    next_export = datetime(2026, 11, 28, 18, tzinfo=UTC)
    older_records = [projected(location, latest_feature - timedelta(hours=1)) for location in LOCATIONS]
    newest_records = [projected(location, latest_feature) for location in LOCATIONS]
    incremental = v2.build_v2_bundle(
        run_root=run_root,
        latest_cycle_forecasts=newest_records,
        timeline_records=older_records + newest_records,
        historical_record_count=126,
        delta_table_version=2,
        delta_commit_at=next_export - timedelta(minutes=1),
        exported_at=next_export,
        location_ids=LOCATIONS,
        previous_state=previous_state,
        active_window=(date(2026, 11, 27), date(2026, 11, 30)),
    )

    def concurrent_writer(fake: FakeR2) -> None:
        competing = {
            "schema_version": publisher.POINTER_SCHEMA,
            "run_id": RUN_ID,
            "snapshot_id": f"delta-v3-{'f' * 20}",
            "delta_table_version": 3,
            "manifest_key": f"weather/live/{RUN_ID}/v2/objects/sha256/{'1' * 64}.json",
            "manifest_sha256": "1" * 64,
            "manifest_bytes": 100,
            "published_at_utc": "2026-11-28T17:02:00.000Z",
            "parent_snapshot_id": first["snapshot_id"],
        }
        payload = v2._canonical_bytes(competing)
        fake.objects[publisher.CURRENT_POINTER_KEY] = (payload, fake._etag(payload))

    client.before_current_write = concurrent_writer
    with pytest.raises(publisher.V2PublishError, match="another publisher advanced the V2 pointer"):
        publish(incremental, client)
