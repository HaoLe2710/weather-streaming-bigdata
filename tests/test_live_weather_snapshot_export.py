from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace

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
from spark.jobs import live_weather_snapshot_export as exporter


UTC = timezone.utc
RUN_ID = exporter.RUN_ID
FORECAST_PATH = f"/opt/project/data/streaming/t2h_v1_1/{RUN_ID}/forecasts"
RECEIPT_PATH = f"/opt/project/results/streaming-inference-t2h/{RUN_ID}/spark_live/forecast_persistence_receipts.jsonl"


def forecast_row(
    *,
    location_id: str = "loc-01",
    feature_time: datetime = datetime(2026, 11, 28, 16, tzinfo=UTC),
    source_retrieved_at: datetime | None = None,
) -> dict[str, object]:
    target_time = feature_time + timedelta(hours=2)
    inference_time = feature_time + timedelta(minutes=4)
    row = {
        "forecast_id": deterministic_t2h_forecast_id(location_id, feature_time, target_time),
        "location_id": location_id,
        "feature_time": feature_time,
        "target_time": target_time,
        "inference_time": inference_time,
        "prediction_temperature_c": 28.75,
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
        "source_event_id": f"event-{location_id}-{feature_time.hour}",
        "source_timestamp": feature_time,
        "source_retrieved_at": source_retrieved_at or feature_time + timedelta(minutes=1),
        "forecast_lead_seconds": 6_960.0,
        "minimum_useful_lead_seconds": 3_600,
        "minimum_useful_lead_met": True,
    }
    return row


def receipt_for(row: dict[str, object], persisted_at: datetime | None = None) -> dict[str, object]:
    return {
        "forecast_id": row["forecast_id"],
        "location_id": row["location_id"],
        "target_time": row["target_time"],
        "forecast_persisted_at": persisted_at or row["inference_time"],
        "persistence_receipt_kind": "NEW_DELTA_WRITE",
        "record_sha256": exporter.forecast_record_sha256(row),
    }


def build(rows: list[dict[str, object]], *, version: int = 4, exported_at: datetime | None = None) -> dict:
    receipts = {str(row["forecast_id"]): receipt_for(row) for row in rows}
    return exporter.build_snapshot(
        rows,
        receipts,
        run_id=RUN_ID,
        delta_table_version=version,
        delta_commit_at=datetime(2026, 11, 28, 16, 10, tzinfo=UTC),
        exported_at=exported_at or datetime(2026, 11, 28, 17, tzinfo=UTC),
    )


def test_projects_sanitized_forecast_with_utc_provenance_and_horizon() -> None:
    row = forecast_row()
    snapshot = build([row])
    forecast = snapshot["forecasts"][0]

    assert forecast["forecast_id"] == row["forecast_id"]
    assert forecast["run_id"] == RUN_ID
    assert forecast["feature_time_utc"] == "2026-11-28T16:00:00.000000Z"
    assert forecast["target_time_utc"] == "2026-11-28T18:00:00.000000Z"
    assert forecast["forecast_horizon_hours"] == 2
    assert forecast["forecast_lead_seconds"] == 6_960
    assert forecast["provider"] == "Open-Meteo"
    assert forecast["provider_model"] == "ecmwf_ifs"
    assert forecast["provider_endpoint"] == LIVE_ENDPOINT
    assert "worker_pid" not in forecast
    assert snapshot["record_count"] == 1
    assert snapshot["freshness"]["state_at_export"] == "FRESH"


def test_utc_offset_and_naive_spark_timestamps_are_normalized_to_utc() -> None:
    assert exporter.iso_utc(datetime(2026, 11, 28, 23, tzinfo=timezone(timedelta(hours=7))), field="x") == (
        "2026-11-28T16:00:00.000000Z"
    )
    assert exporter.iso_utc(datetime(2026, 11, 28, 16), field="spark_timestamp") == (
        "2026-11-28T16:00:00.000000Z"
    )


def test_build_fails_closed_for_duplicate_forecast_ids_and_slots() -> None:
    row = forecast_row()
    receipt = receipt_for(row)
    with pytest.raises(exporter.SnapshotExportError, match="duplicate or missing forecast_id"):
        exporter.build_snapshot(
            [row, row],
            {str(row["forecast_id"]): receipt},
            run_id=RUN_ID,
            delta_table_version=4,
            delta_commit_at=datetime(2026, 11, 28, 16, 10, tzinfo=UTC),
        )

    another_id_same_slot = {**row, "forecast_id": "0" * 64, "source_event_id": "other-event"}
    other_receipt = receipt_for(another_id_same_slot)
    with pytest.raises(exporter.SnapshotExportError, match="duplicate or missing location/target slot"):
        exporter.build_snapshot(
            [row, another_id_same_slot],
            {str(row["forecast_id"]): receipt, str(another_id_same_slot["forecast_id"]): other_receipt},
            run_id=RUN_ID,
            delta_table_version=4,
            delta_commit_at=datetime(2026, 11, 28, 16, 10, tzinfo=UTC),
        )


def test_receipt_hash_and_identity_mismatches_are_rejected() -> None:
    row = forecast_row()
    wrong_hash = {str(row["forecast_id"]): {**receipt_for(row), "record_sha256": "0" * 64}}
    with pytest.raises(exporter.SnapshotExportError, match="receipt hash mismatch"):
        exporter.build_snapshot(
            [row], wrong_hash, run_id=RUN_ID, delta_table_version=4,
            delta_commit_at=datetime(2026, 11, 28, 16, 10, tzinfo=UTC),
        )


def test_persistence_hash_matches_the_prospective_validation_contract() -> None:
    from validation.prospective_t2h import _forecast_record_sha256

    row = forecast_row()
    assert exporter.forecast_record_sha256(row) == _forecast_record_sha256(row)

    with pytest.raises(exporter.SnapshotExportError, match="approved live dashboard run"):
        exporter.build_snapshot(
            [row], {}, run_id="another-run", delta_table_version=4,
            delta_commit_at=datetime(2026, 11, 28, 16, 10, tzinfo=UTC),
        )


def test_freshness_uses_latest_source_timestamp_and_has_exact_boundary() -> None:
    row = forecast_row()
    at_boundary = build([row], exported_at=datetime(2026, 11, 28, 17, 30, tzinfo=UTC))
    stale = build([row], exported_at=datetime(2026, 11, 28, 17, 30, 1, tzinfo=UTC))
    assert at_boundary["freshness"]["source_age_seconds_at_export"] == 5_400
    assert at_boundary["freshness"]["state_at_export"] == "FRESH"
    assert stale["freshness"]["state_at_export"] == "STALE"


def test_empty_delta_version_is_exported_as_empty_without_invented_forecasts() -> None:
    snapshot = exporter.build_snapshot(
        [], {}, run_id=RUN_ID, delta_table_version=0,
        delta_commit_at=datetime(2026, 11, 28, 16, tzinfo=UTC),
        exported_at=datetime(2026, 11, 28, 16, tzinfo=UTC),
    )
    assert snapshot["record_count"] == 0
    assert snapshot["forecasts"] == []
    assert snapshot["freshness"]["state_at_export"] == "UNKNOWN"


def test_receipt_file_is_strict_and_rejects_duplicate_ids(tmp_path: Path) -> None:
    row = forecast_row()
    receipt = receipt_for(row)
    receipt["target_time"] = exporter.iso_utc(receipt["target_time"], field="target_time")
    receipt["forecast_persisted_at"] = exporter.iso_utc(receipt["forecast_persisted_at"], field="persisted")
    path = tmp_path / "forecast_persistence_receipts.jsonl"
    path.write_text(json.dumps(receipt) + "\n" + json.dumps(receipt) + "\n", encoding="utf-8")
    with pytest.raises(exporter.SnapshotExportError, match="duplicate or missing persistence receipt"):
        exporter.load_receipts(path)


def test_delta_read_is_pinned_to_latest_history_version() -> None:
    class FakeFrame:
        def __init__(self, rows):
            self.rows = rows

        def select(self, *_columns):
            return self

        def collect(self):
            return self.rows

    class FakeDeltaTable:
        @staticmethod
        def forPath(spark, path):
            assert path == FORECAST_PATH
            return SimpleNamespace(
                history=lambda limit: FakeFrame([{"version": 12, "timestamp": datetime(2026, 11, 28, 16, 20)}])
                if limit == 1 else FakeFrame([])
            )

    class FakeReader:
        def __init__(self):
            self.options = {}

        def format(self, value):
            assert value == "delta"
            return self

        def option(self, key, value):
            self.options[key] = value
            return self

        def load(self, path):
            assert path == FORECAST_PATH
            assert self.options == {"versionAsOf": 12}
            return FakeFrame([{"forecast_id": "pinned-row"}])

    reader = FakeReader()
    spark = SimpleNamespace(read=reader)
    version, committed_at, rows = exporter.read_consistent_delta_version(spark, FakeDeltaTable, FORECAST_PATH)
    assert version == 12
    assert committed_at == datetime(2026, 11, 28, 16, 20, tzinfo=UTC)
    assert rows == [{"forecast_id": "pinned-row"}]


def test_input_and_output_paths_are_isolated_to_approved_run(tmp_path: Path) -> None:
    exporter.validate_input_paths(RUN_ID, FORECAST_PATH, RECEIPT_PATH)
    with pytest.raises(exporter.SnapshotExportError):
        exporter.validate_input_paths("other-run", FORECAST_PATH, RECEIPT_PATH)
    with pytest.raises(exporter.SnapshotExportError):
        exporter.validate_input_paths(RUN_ID, f"/opt/project/data/streaming/t2h_v1_1/other-run/forecasts", RECEIPT_PATH)
    with pytest.raises(exporter.SnapshotExportError):
        exporter.publish_snapshot(tmp_path / "another-run", build([forecast_row()]))


def test_delta_version_must_be_an_integer_not_a_coercible_number() -> None:
    with pytest.raises(exporter.SnapshotExportError, match="nonnegative integer"):
        exporter.build_snapshot(
            [], {}, run_id=RUN_ID, delta_table_version=4.5,
            delta_commit_at=datetime(2026, 11, 28, 16, tzinfo=UTC),
        )


def test_atomic_publication_and_failed_pointer_replace_preserve_previous_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / RUN_ID
    first = build([forecast_row()], version=4)
    first_pointer = exporter.publish_snapshot(root, first)
    pointer_path = root / "current.json"
    before = pointer_path.read_bytes()
    second = build(
        [forecast_row()], version=5,
        exported_at=datetime(2026, 11, 28, 17, 1, tzinfo=UTC),
    )
    original_replace = exporter.os.replace

    def fail_current_replace(source, destination):
        if Path(destination) == pointer_path:
            raise OSError("simulated pointer publication failure")
        return original_replace(source, destination)

    monkeypatch.setattr(exporter.os, "replace", fail_current_replace)
    with pytest.raises(OSError, match="simulated pointer publication failure"):
        exporter.publish_snapshot(root, second)

    assert pointer_path.read_bytes() == before
    assert json.loads(pointer_path.read_text(encoding="utf-8"))["snapshot_id"] == first_pointer["snapshot_id"]
    assert (root / "snapshots" / first_pointer["snapshot_id"] / "snapshot.json").is_file()
    monkeypatch.undo()
    recovered_pointer = exporter.publish_snapshot(root, second)
    assert recovered_pointer["delta_table_version"] == 5


def test_concurrent_publishers_never_regress_delta_version(tmp_path: Path) -> None:
    root = tmp_path / RUN_ID
    barrier = Barrier(2)
    snapshots = [
        build([forecast_row()], version=8, exported_at=datetime(2026, 11, 28, 17, 8, tzinfo=UTC)),
        build([forecast_row()], version=9, exported_at=datetime(2026, 11, 28, 17, 9, tzinfo=UTC)),
    ]

    def publish(snapshot):
        barrier.wait()
        try:
            return exporter.publish_snapshot(root, snapshot)
        except exporter.SnapshotExportError as exc:
            if "older Delta version" in str(exc):
                return None
            raise

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(publish, snapshots))
    pointer = json.loads((root / "current.json").read_text(encoding="utf-8"))
    assert pointer["delta_table_version"] == 9
    assert any(result and result["delta_table_version"] == 9 for result in results)


def test_publish_refuses_delta_version_regression(tmp_path: Path) -> None:
    root = tmp_path / RUN_ID
    exporter.publish_snapshot(
        root, build([forecast_row()], version=9, exported_at=datetime(2026, 11, 28, 17, 9, tzinfo=UTC))
    )
    with pytest.raises(exporter.SnapshotExportError, match="older Delta version"):
        exporter.publish_snapshot(
            root, build([forecast_row()], version=8, exported_at=datetime(2026, 11, 28, 17, 10, tzinfo=UTC))
        )


def test_only_if_newer_skips_materialization_until_delta_version_advances() -> None:
    current = {
        "schema_version": exporter.POINTER_SCHEMA_VERSION,
        "run_id": RUN_ID,
        "snapshot_id": "delta-v12-" + "a" * 20,
        "delta_table_version": 12,
        "snapshot_exported_at_utc": "2026-11-28T17:00:00.000000Z",
        "manifest_sha256": "b" * 64,
    }

    assert exporter.delta_version_needs_export(None, 0) is True
    assert exporter.delta_version_needs_export(current, 12) is False
    assert exporter.delta_version_needs_export(current, 13) is True
    with pytest.raises(exporter.SnapshotExportError, match="ahead of the current Delta history"):
        exporter.delta_version_needs_export(current, 11)
