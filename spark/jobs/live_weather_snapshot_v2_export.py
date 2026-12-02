from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from typing import Any, Iterable, Iterator, Mapping, Sequence

from spark.jobs import live_weather_snapshot_export as v1


RUN_ID = v1.RUN_ID
V2_SCHEMA = "weather-live-forecast-v2"
MANIFEST_SCHEMA = "weather-live-forecast-manifest/v2"
POINTER_SCHEMA = "weather-live-forecast-pointer/v2"
PAGE_SCHEMA = "weather-live-timeline-page/v2"
INDEX_SCHEMA = "weather-live-timeline-index-node/v2"
STATE_SCHEMA = "weather-live-v2-index-state/v1"
BUNDLE_SCHEMA = "weather-live-v2-publish-bundle/v1"
EXPECTED_LOCATION_COUNT = 63
INDEX_FANOUT = 16
MAX_TIMELINE_RECORDS_PER_PAGE = 64
MAX_TIMELINE_PAGE_BYTES = 256_000
MAX_SUMMARY_BYTES = 512_000
MAX_INDEX_NODE_BYTES = 64_000
MAX_MANIFEST_BYTES = 32_000
MAX_POINTER_BYTES = 4_096
MAX_DELTA_COMMITS_PER_INCREMENT = 512
ACTIVE_WINDOW_DAYS_BEFORE = 1
ACTIVE_WINDOW_DAYS_AFTER = 2
LOCATION_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
SHA256_RE = re.compile(r"^[a-f0-9]{64}$")


class V2ExportError(ValueError):
    """The pinned Delta source or V2 artifact set failed validation."""


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _canonical_bytes(value: Any) -> bytes:
    return v1.canonical_json_bytes(value)


def _utc(value: Any, *, field: str) -> datetime:
    return v1.as_utc_datetime(value, field=field)


def _iso(value: Any, *, field: str) -> str:
    return v1.iso_utc(value, field=field)


def load_canonical_location_ids(path: str | Path) -> list[str]:
    source = Path(path)
    try:
        raw = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise V2ExportError("canonical location catalog is unavailable or malformed") from exc
    rows = raw.get("mappings") if isinstance(raw, Mapping) else None
    if not isinstance(rows, list):
        raise V2ExportError("canonical location catalog has no mappings list")
    identifiers = [row.get("location_id") for row in rows if isinstance(row, Mapping)]
    if (
        len(identifiers) != EXPECTED_LOCATION_COUNT
        or any(not isinstance(item, str) or not LOCATION_ID_RE.fullmatch(item) for item in identifiers)
        or len(set(identifiers)) != EXPECTED_LOCATION_COUNT
    ):
        raise V2ExportError("canonical location catalog must contain 63 unique safe identifiers")
    return sorted(identifiers)


def _object_key(run_id: str, digest: str) -> str:
    if run_id != RUN_ID or not SHA256_RE.fullmatch(digest):
        raise V2ExportError("artifact identity is invalid")
    return f"weather/live/{run_id}/v2/objects/sha256/{digest}.json"


def _safe_location(location_id: str, allowed: set[str]) -> str:
    if not LOCATION_ID_RE.fullmatch(location_id) or location_id not in allowed:
        raise V2ExportError("forecast location is outside the canonical catalog")
    return location_id


def _target_date(forecast: Mapping[str, Any]) -> str:
    value = _utc(forecast.get("target_time_utc"), field="target_time_utc")
    return value.date().isoformat()


class ArtifactStore:
    """Write immutable, content-addressed objects into a local V2 staging root."""

    def __init__(
        self,
        run_root: str | Path,
        run_id: str = RUN_ID,
        published_sha256s: Iterable[str] = (),
    ) -> None:
        if run_id != RUN_ID:
            raise V2ExportError("run_id is not the approved live dashboard run")
        self.run_root = Path(run_root)
        self.object_root = self.run_root / "v2" / "objects" / "sha256"
        self.object_root.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id
        self.published_sha256s = set(published_sha256s)
        self.new_objects: dict[str, dict[str, Any]] = {}

    def put(self, payload: bytes, *, max_bytes: int) -> dict[str, Any]:
        if not isinstance(payload, bytes) or len(payload) > max_bytes:
            raise V2ExportError("artifact exceeds its configured byte limit")
        digest = _sha256(payload)
        key = _object_key(self.run_id, digest)
        path = self.object_root / f"{digest}.json"
        if path.exists():
            existing = path.read_bytes()
            if len(existing) != len(payload) or _sha256(existing) != digest:
                raise V2ExportError("content-addressed local object contains conflicting bytes")
        else:
            temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
            with temporary.open("xb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.replace(temporary, path)
            except FileExistsError:
                temporary.unlink(missing_ok=True)
                existing = path.read_bytes()
                if _sha256(existing) != digest or len(existing) != len(payload):
                    raise V2ExportError("concurrent immutable object creation conflicted")
        if digest not in self.published_sha256s:
            self.new_objects[digest] = {
                "object_key": key,
                "sha256": digest,
                "bytes": len(payload),
                "local_object_name": path.name,
            }
        return {"object_key": key, "sha256": digest, "bytes": len(payload)}


def _descriptor_key(location_id: str, target_date_utc: str) -> str:
    if not LOCATION_ID_RE.fullmatch(location_id) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", target_date_utc):
        raise V2ExportError("timeline page index key is invalid")
    try:
        date.fromisoformat(target_date_utc)
    except ValueError as exc:
        raise V2ExportError("timeline page index date is invalid") from exc
    return f"{location_id}|{target_date_utc}"


def _write_index_tree(
    store: ArtifactStore,
    descriptors: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, Any] | None, int, list[str]]:
    ordered = [(key, dict(value)) for key, value in sorted(descriptors.items())]
    if not ordered:
        return None, 0, []

    level: list[dict[str, Any]] = []
    node_hashes: set[str] = set()
    for offset in range(0, len(ordered), INDEX_FANOUT):
        entries = [{"key": key, **descriptor} for key, descriptor in ordered[offset : offset + INDEX_FANOUT]]
        payload = {"schema_version": INDEX_SCHEMA, "node_type": "LEAF", "entries": entries}
        raw = _canonical_bytes(payload)
        reference = store.put(raw, max_bytes=MAX_INDEX_NODE_BYTES)
        node_hashes.add(reference["sha256"])
        level.append({"min_key": entries[0]["key"], "max_key": entries[-1]["key"], **reference})

    height = 1
    while len(level) > 1:
        parent_level: list[dict[str, Any]] = []
        for offset in range(0, len(level), INDEX_FANOUT):
            children = level[offset : offset + INDEX_FANOUT]
            entries = [
                {
                    "min_key": child["min_key"],
                    "max_key": child["max_key"],
                    "object_key": child["object_key"],
                    "sha256": child["sha256"],
                    "bytes": child["bytes"],
                }
                for child in children
            ]
            payload = {"schema_version": INDEX_SCHEMA, "node_type": "BRANCH", "entries": entries}
            raw = _canonical_bytes(payload)
            reference = store.put(raw, max_bytes=MAX_INDEX_NODE_BYTES)
            node_hashes.add(reference["sha256"])
            parent_level.append({"min_key": children[0]["min_key"], "max_key": children[-1]["max_key"], **reference})
        level = parent_level
        height += 1
    return level[0], height, sorted(node_hashes)


def _projected_record(
    raw_value: Any,
    *,
    run_id: str,
    allowed_locations: set[str],
) -> dict[str, Any]:
    record = raw_value.asDict(recursive=True) if callable(getattr(raw_value, "asDict", None)) else dict(raw_value)
    receipt = {
        "forecast_persisted_at": record.pop("_v2_receipt_forecast_persisted_at", None),
        "persistence_receipt_kind": record.pop("_v2_receipt_kind", None),
        "record_sha256": record.pop("_v2_receipt_sha256", None),
        "location_id": record.get("location_id"),
        "target_time": record.get("target_time"),
    }
    _safe_location(str(record.get("location_id") or ""), allowed_locations)
    return v1._validate_and_project_forecast(record, receipt, run_id=run_id)


def _page_descriptor(
    store: ArtifactStore,
    *,
    location_id: str,
    target_date_utc: str,
    forecasts: Sequence[Mapping[str, Any]],
    allowed_locations: set[str],
) -> dict[str, Any]:
    _safe_location(location_id, allowed_locations)
    ordered = sorted(
        (dict(record) for record in forecasts),
        key=lambda record: (record["target_time_utc"], record["forecast_id"]),
    )
    if not ordered or len(ordered) > MAX_TIMELINE_RECORDS_PER_PAGE:
        raise V2ExportError("timeline day page has an invalid record count")
    ids: set[str] = set()
    targets: set[str] = set()
    for record in ordered:
        if record.get("location_id") != location_id or _target_date(record) != target_date_utc:
            raise V2ExportError("timeline page contains a record for another location or date")
        if record["forecast_id"] in ids or record["target_time_utc"] in targets:
            raise V2ExportError("timeline page contains duplicate forecast identity or target slot")
        ids.add(record["forecast_id"])
        targets.add(record["target_time_utc"])
    payload = {
        "schema_version": PAGE_SCHEMA,
        "run_id": RUN_ID,
        "location_id": location_id,
        "target_date_utc": target_date_utc,
        "record_count": len(ordered),
        "ordering": "target_time_utc_asc_then_forecast_id_asc",
        "forecasts": ordered,
    }
    raw = _canonical_bytes(payload)
    if len(raw) > MAX_TIMELINE_PAGE_BYTES:
        raise V2ExportError("timeline page exceeds the configured byte limit")
    ref = store.put(raw, max_bytes=MAX_TIMELINE_PAGE_BYTES)
    return {
        "location_id": location_id,
        "target_date_utc": target_date_utc,
        "object_key": ref["object_key"],
        "sha256": ref["sha256"],
        "bytes": ref["bytes"],
        "record_count": len(ordered),
        "first_target_time_utc": ordered[0]["target_time_utc"],
        "last_target_time_utc": ordered[-1]["target_time_utc"],
    }


def _iter_pages(
    projected_records: Iterable[Mapping[str, Any]],
    *,
    store: ArtifactStore,
    allowed_locations: set[str],
) -> Iterator[tuple[str, dict[str, Any]]]:
    active_key: tuple[str, str] | None = None
    buffered: list[Mapping[str, Any]] = []
    for record in projected_records:
        location_id = _safe_location(str(record["location_id"]), allowed_locations)
        target_date_utc = _target_date(record)
        key = (target_date_utc, location_id)
        if active_key is not None and key < active_key:
            raise V2ExportError("timeline input must be sorted by target date and location")
        if active_key is not None and key != active_key:
            descriptor = _page_descriptor(
                store,
                location_id=active_key[1],
                target_date_utc=active_key[0],
                forecasts=buffered,
                allowed_locations=allowed_locations,
            )
            yield _descriptor_key(active_key[1], active_key[0]), descriptor
            buffered = []
        active_key = key
        buffered.append(record)
        if len(buffered) > MAX_TIMELINE_RECORDS_PER_PAGE:
            raise V2ExportError("timeline day page exceeds its record limit")
    if active_key is not None:
        descriptor = _page_descriptor(
            store,
            location_id=active_key[1],
            target_date_utc=active_key[0],
            forecasts=buffered,
            allowed_locations=allowed_locations,
        )
        yield _descriptor_key(active_key[1], active_key[0]), descriptor


def _summary_payload(
    latest_cycle_forecasts: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    delta_table_version: int,
    delta_commit_at: Any,
    exported_at: Any,
    historical_record_count: int,
    location_ids: Sequence[str],
) -> dict[str, Any]:
    if run_id != RUN_ID or len(location_ids) != EXPECTED_LOCATION_COUNT or len(set(location_ids)) != EXPECTED_LOCATION_COUNT:
        raise V2ExportError("summary run or canonical location contract is invalid")
    if historical_record_count < 0:
        raise V2ExportError("historical record count must be nonnegative")
    commit_time = _utc(delta_commit_at, field="delta_commit_at")
    export_time = _utc(exported_at, field="exported_at")
    if commit_time > export_time:
        raise V2ExportError("Delta commit time is after export time")
    rows = sorted(
        (dict(record) for record in latest_cycle_forecasts),
        key=lambda record: (record["target_time_utc"], record["location_id"], record["forecast_id"]),
    )
    observed_ids = [str(row.get("location_id") or "") for row in rows]
    allowed = set(location_ids)
    if len(rows) > EXPECTED_LOCATION_COUNT or len(set(observed_ids)) != len(observed_ids):
        raise V2ExportError("latest cycle contains duplicate or excess location rows")
    if any(location not in allowed for location in observed_ids):
        raise V2ExportError("latest cycle contains a location outside the canonical catalog")
    cycle_state = "EMPTY" if not rows else "COMPLETE" if set(observed_ids) == allowed else "INCOMPLETE"
    if (historical_record_count == 0) != (not rows):
        raise V2ExportError("summary empty state disagrees with historical record count")
    latest_source = max((row["source_timestamp_utc"] for row in rows), default=None)
    latest_retrieval = max(
        (row["source_retrieved_at_utc"] for row in rows if row["source_timestamp_utc"] == latest_source),
        default=None,
    )
    source_age = None if latest_source is None else (export_time - _utc(latest_source, field="latest_source_timestamp_utc")).total_seconds()
    retrieval_age = None if latest_retrieval is None else (export_time - _utc(latest_retrieval, field="latest_source_retrieved_at_utc")).total_seconds()
    if source_age is not None and (source_age < 0 or retrieval_age is None or retrieval_age < 0):
        raise V2ExportError("latest source timestamps are after export time")
    freshness_state = (
        "UNKNOWN"
        if source_age is None
        else "STALE"
        if max(source_age, retrieval_age or 0) > v1.FRESHNESS_LIMIT_SECONDS
        else "FRESH"
    )
    return {
        "schema_version": "weather-live-forecast-summary/v2",
        "run_id": run_id,
        "source_delta_table_version": delta_table_version,
        "delta_commit_at_utc": _iso(commit_time, field="delta_commit_at"),
        "exported_at_utc": _iso(export_time, field="exported_at"),
        "total_historical_forecast_count": historical_record_count,
        "location_ids": sorted(location_ids),
        "latest_cycle": {
            "feature_time_utc": rows[0]["feature_time_utc"] if rows else None,
            "target_time_utc": rows[0]["target_time_utc"] if rows else None,
            "state": cycle_state,
            "expected_location_count": EXPECTED_LOCATION_COUNT,
            "observed_location_count": len(observed_ids),
            "forecasts": rows,
        },
        "source": {
            "topic": v1.INPUT_TOPIC,
            "provider": v1.PROVIDER_NAME,
            "provider_model": v1.PROVIDER_MODEL,
            "provider_endpoint": v1.LIVE_ENDPOINT,
            "reference_semantics": "modeled provider forecast; not station observations",
            "execution_origin": "LIVE_PROSPECTIVE",
        },
        "model_contract": {
            "model_id": v1.MODEL_ID,
            "model_sha256": v1.MODEL_SHA256,
            "feature_set_id": v1.FEATURE_SET_ID,
            "feature_list_sha256": v1.FEATURE_LIST_SHA256,
            "feature_count": v1.FEATURE_COUNT,
            "forecast_horizon_hours": v1.FORECAST_HORIZON_HOURS,
        },
        "freshness": {
            "max_age_seconds": v1.FRESHNESS_LIMIT_SECONDS,
            "latest_source_timestamp_utc": latest_source,
            "latest_source_retrieved_at_utc": latest_retrieval,
            "source_age_seconds_at_export": source_age,
            "source_retrieval_age_seconds_at_export": retrieval_age,
            "state_at_export": freshness_state,
        },
    }


def _location_metadata(descriptors: Mapping[str, Mapping[str, Any]], location_ids: Sequence[str]) -> tuple[dict[str, int], dict[str, str | None], dict[str, str | None]]:
    counts = {location_id: 0 for location_id in location_ids}
    first_dates: dict[str, str | None] = {location_id: None for location_id in location_ids}
    last_dates: dict[str, str | None] = {location_id: None for location_id in location_ids}
    for descriptor in descriptors.values():
        location_id = str(descriptor["location_id"])
        if location_id not in counts:
            raise V2ExportError("timeline index contains a noncanonical location")
        target_date_utc = str(descriptor["target_date_utc"])
        counts[location_id] += int(descriptor["record_count"])
        if first_dates[location_id] is None or target_date_utc < first_dates[location_id]:
            first_dates[location_id] = target_date_utc
        if last_dates[location_id] is None or target_date_utc > last_dates[location_id]:
            last_dates[location_id] = target_date_utc
    return counts, first_dates, last_dates


def _atomic_json(path: Path, value: Any, *, max_bytes: int) -> bytes:
    payload = _canonical_bytes(value)
    if len(payload) > max_bytes:
        raise V2ExportError("V2 control artifact exceeds its configured byte limit")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    return payload


def _load_state(state_path: Path) -> dict[str, Any] | None:
    if not state_path.exists():
        return None
    try:
        raw = json.loads(state_path.read_text(encoding="utf-8"))
        checksum = raw.pop("state_sha256")
        if not isinstance(checksum, str) or _sha256(_canonical_bytes(raw)) != checksum:
            raise V2ExportError("V2 local index state checksum failed")
        if raw.get("schema_version") != STATE_SCHEMA or raw.get("run_id") != RUN_ID:
            raise V2ExportError("V2 local index state identity is invalid")
        if not isinstance(raw.get("descriptors"), list) or not isinstance(raw.get("delta_table_version"), int):
            raise V2ExportError("V2 local index state is malformed")
        descriptors = raw["descriptors"]
        if len({item.get("index_key") for item in descriptors if isinstance(item, Mapping)}) != len(descriptors):
            raise V2ExportError("V2 local index state contains duplicate descriptors")
        if sum(int(item.get("record_count", 0)) for item in descriptors) != raw.get("total_historical_forecast_count"):
            raise V2ExportError("V2 local index state count does not reconcile")
        raw["state_sha256"] = checksum
        return raw
    except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        if isinstance(exc, V2ExportError):
            raise
        raise V2ExportError("V2 local index state is unavailable or malformed") from exc


def _save_state(path: Path, state: Mapping[str, Any]) -> bytes:
    payload = dict(state)
    payload.pop("state_sha256", None)
    payload["state_sha256"] = _sha256(_canonical_bytes(payload))
    return _atomic_json(path, payload, max_bytes=32_000_000)


def _check_delta_insert_only_history(delta_table: Any, previous_version: int, current_version: int) -> int:
    if current_version <= previous_version:
        raise V2ExportError("Delta version must advance before incremental export")
    rows = (
        delta_table.history(MAX_DELTA_COMMITS_PER_INCREMENT)
        .filter(f"version > {previous_version}")
        .select("version", "operation", "operationMetrics")
        .orderBy("version")
        .collect()
    )
    expected_versions = list(range(previous_version + 1, current_version + 1))
    if [int(v1._mapping(row)["version"]) for row in rows] != expected_versions:
        raise V2ExportError("Delta history gap or excessive unobserved commits requires a full V2 rebuild")
    inserted_total = 0
    for row in rows:
        item = v1._mapping(row)
        metrics = v1._mapping(item.get("operationMetrics") or {})
        if str(item.get("operation") or "").upper() != "MERGE":
            raise V2ExportError("non-MERGE Delta operation requires a full V2 rebuild")
        try:
            inserted = int(metrics.get("numTargetRowsInserted", "0"))
            updated = int(metrics.get("numTargetRowsUpdated", "0"))
            deleted = int(metrics.get("numTargetRowsDeleted", "0"))
        except (TypeError, ValueError) as exc:
            raise V2ExportError("Delta operation metrics are malformed") from exc
        if min(inserted, updated, deleted) < 0 or updated != 0 or deleted != 0:
            raise V2ExportError("Delta history is not append-only; V2 index requires rebuild")
        inserted_total += inserted
    return inserted_total


def _assert_delta_key_integrity(data_frame: Any) -> int:
    from pyspark.sql import functions as F

    total = data_frame.count()
    if data_frame.filter(F.col("forecast_id").isNull() | F.col("location_id").isNull() | F.col("target_time").isNull()).limit(1).count():
        raise V2ExportError("Delta contains a missing forecast identity or location slot")
    distinct_ids = data_frame.select("forecast_id").distinct().count()
    distinct_slots = data_frame.select("location_id", "target_time").distinct().count()
    if distinct_ids != total or distinct_slots != total:
        raise V2ExportError("Delta contains duplicate forecast identities or location/target slots")
    return total


def _join_receipts(spark: Any, delta_frame: Any, receipt_path: str | Path) -> Any:
    from pyspark.sql import functions as F

    receipts = spark.read.json(str(receipt_path))
    if receipts.filter(F.col("forecast_id").isNull()).limit(1).count():
        raise V2ExportError("persistence receipt is missing a forecast identity")
    if receipts.groupBy("forecast_id").count().filter(F.col("count") != 1).limit(1).count():
        raise V2ExportError("persistence receipts contain duplicate forecast identities")
    selected = receipts.select(
        F.col("forecast_id").alias("_v2_receipt_forecast_id"),
        F.col("forecast_persisted_at").alias("_v2_receipt_forecast_persisted_at"),
        F.col("persistence_receipt_kind").alias("_v2_receipt_kind"),
        F.col("record_sha256").alias("_v2_receipt_sha256"),
    )
    joined = delta_frame.alias("forecast").join(
        selected.alias("receipt"),
        F.col("forecast.forecast_id") == F.col("receipt._v2_receipt_forecast_id"),
        "left",
    ).select("forecast.*", F.col("_v2_receipt_forecast_persisted_at"), F.col("_v2_receipt_kind"), F.col("_v2_receipt_sha256"))
    if joined.filter(F.col("_v2_receipt_forecast_persisted_at").isNull() | F.col("_v2_receipt_kind").isNull() | F.col("_v2_receipt_sha256").isNull()).limit(1).count():
        raise V2ExportError("Delta forecast is missing a persistence receipt")
    delta_ids = delta_frame.select("forecast_id").distinct()
    if selected.join(delta_ids, selected._v2_receipt_forecast_id == delta_ids.forecast_id, "left_anti").limit(1).count():
        raise V2ExportError("persistence receipt references a forecast absent from Delta")
    return joined


def _latest_cycle(
    joined_frame: Any,
    delta_frame: Any,
    *,
    run_id: str,
    allowed_locations: set[str],
) -> list[dict[str, Any]]:
    from pyspark.sql import functions as F

    latest_value = delta_frame.agg(F.max("feature_time").alias("latest_feature_time")).first()["latest_feature_time"]
    if latest_value is None:
        return []
    rows = (
        joined_frame.filter(F.col("feature_time") == F.lit(latest_value))
        .orderBy("target_time", "location_id", "forecast_id")
        .limit(EXPECTED_LOCATION_COUNT + 1)
        .collect()
    )
    projected = [_projected_record(row, run_id=run_id, allowed_locations=allowed_locations) for row in rows]
    if len(projected) > EXPECTED_LOCATION_COUNT:
        raise V2ExportError("latest feature cycle exceeds the 63-location contract")
    locations = [record["location_id"] for record in projected]
    if len(set(locations)) != len(locations):
        raise V2ExportError("latest feature cycle contains duplicate location records")
    if any(record["feature_time_utc"] != _iso(latest_value, field="latest_feature_time") for record in projected):
        raise V2ExportError("latest cycle query returned a mismatched feature timestamp")
    return projected


def _iter_projected_rows(
    frame: Any,
    *,
    run_id: str,
    allowed_locations: set[str],
) -> Iterator[dict[str, Any]]:
    for row in frame.toLocalIterator():
        yield _projected_record(row, run_id=run_id, allowed_locations=allowed_locations)


def _date_window(now: datetime) -> tuple[date, date]:
    current_date = now.astimezone(timezone.utc).date()
    return current_date - timedelta(days=ACTIVE_WINDOW_DAYS_BEFORE), current_date + timedelta(days=ACTIVE_WINDOW_DAYS_AFTER)


def build_v2_bundle(
    *,
    run_root: str | Path,
    latest_cycle_forecasts: Sequence[Mapping[str, Any]],
    timeline_records: Iterable[Mapping[str, Any]],
    historical_record_count: int,
    delta_table_version: int,
    delta_commit_at: Any,
    exported_at: Any,
    location_ids: Sequence[str],
    previous_state: Mapping[str, Any] | None = None,
    active_window: tuple[date, date] | None = None,
) -> dict[str, Any]:
    if delta_table_version < 0 or historical_record_count < 0:
        raise V2ExportError("Delta version and historical count must be nonnegative")
    allowed_locations = set(location_ids)
    if len(allowed_locations) != EXPECTED_LOCATION_COUNT:
        raise V2ExportError("exactly 63 unique canonical locations are required")
    v2_root = Path(run_root) / "v2"
    state_path = v2_root / "index_state.json"
    pending_path = v2_root / "pending.json"
    local_state = _load_state(state_path) if previous_state is None else dict(previous_state)
    if local_state and delta_table_version <= int(local_state["delta_table_version"]):
        if delta_table_version < int(local_state["delta_table_version"]):
            raise V2ExportError("Delta version rollback is not permitted")
        return {"status": "NO_CHANGE", "delta_table_version": delta_table_version, "snapshot_id": local_state.get("snapshot_id")}
    if pending_path.exists():
        try:
            pending = json.loads(pending_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise V2ExportError("an unpublished V2 candidate exists but its state is unreadable") from exc
        if not pending.get("published_at_utc"):
            raise V2ExportError("an earlier V2 candidate must publish before a newer version is exported")

    published_shas: set[str] = set()
    previous_descriptors: dict[str, dict[str, Any]] = {}
    previous_count = 0
    previous_snapshot_id = None
    if local_state:
        previous_count = int(local_state["total_historical_forecast_count"])
        previous_snapshot_id = str(local_state["snapshot_id"])
        previous_descriptors = {
            str(item["index_key"]): {key: value for key, value in item.items() if key != "index_key"}
            for item in local_state["descriptors"]
        }
        published_shas.update(str(value["sha256"]) for value in previous_descriptors.values())
        published_shas.update(str(value) for value in local_state.get("index_node_sha256s", []))
    store = ArtifactStore(run_root, published_sha256s=published_shas)
    descriptors = dict(previous_descriptors)
    if local_state and active_window is not None:
        start_date, end_date = active_window
        start_text = start_date.isoformat()
        end_text = end_date.isoformat()
        old_active_count = sum(
            int(value["record_count"])
            for value in previous_descriptors.values()
            if start_text <= str(value["target_date_utc"]) < end_text
        )
        for key in [
            key for key, value in descriptors.items()
            if start_text <= str(value["target_date_utc"]) < end_text
        ]:
            del descriptors[key]
        active_records = [dict(record) for record in timeline_records]
        for record in active_records:
            if not start_text <= _target_date(record) < end_text:
                raise V2ExportError("incremental timeline query returned a record outside its bounded date window")
        active_records.sort(key=lambda record: (_target_date(record), record["location_id"], record["target_time_utc"], record["forecast_id"]))
        added_descriptors = dict(_iter_pages(active_records, store=store, allowed_locations=allowed_locations))
        descriptors.update(added_descriptors)
        new_active_count = sum(int(value["record_count"]) for value in added_descriptors.values())
        if historical_record_count - previous_count != new_active_count - old_active_count:
            raise V2ExportError("Delta row-count change is outside the incremental timeline window; full V2 reindex required")
    else:
        if local_state:
            raise V2ExportError("incremental export requires a bounded active timeline window")
        descriptors = dict(_iter_pages(timeline_records, store=store, allowed_locations=allowed_locations))

    indexed_count = sum(int(value["record_count"]) for value in descriptors.values())
    if indexed_count != historical_record_count:
        raise V2ExportError("V2 timeline page counts do not reconcile with the pinned Delta row count")
    location_counts, first_dates, last_dates = _location_metadata(descriptors, location_ids)
    if sum(location_counts.values()) != historical_record_count:
        raise V2ExportError("V2 per-location history counts do not reconcile")

    export_time = _utc(exported_at, field="exported_at")
    summary = _summary_payload(
        latest_cycle_forecasts,
        run_id=RUN_ID,
        delta_table_version=delta_table_version,
        delta_commit_at=delta_commit_at,
        exported_at=export_time,
        historical_record_count=historical_record_count,
        location_ids=location_ids,
    )
    summary_bytes = _canonical_bytes(summary)
    if len(summary_bytes) > MAX_SUMMARY_BYTES:
        raise V2ExportError("latest summary exceeds its configured byte limit")
    summary_ref = store.put(summary_bytes, max_bytes=MAX_SUMMARY_BYTES)
    index_root, index_height, index_node_sha256s = _write_index_tree(store, descriptors)

    identity = {
        "run_id": RUN_ID,
        "delta_table_version": delta_table_version,
        "delta_commit_at_utc": _iso(delta_commit_at, field="delta_commit_at"),
        "summary_sha256": summary_ref["sha256"],
        "index_root_sha256": index_root["sha256"] if index_root else None,
        "total_historical_forecast_count": historical_record_count,
    }
    snapshot_id = f"delta-v{delta_table_version}-{_sha256(_canonical_bytes(identity))[:20]}"
    manifest = {
        "schema_version": MANIFEST_SCHEMA,
        "contract_version": V2_SCHEMA,
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "parent_snapshot_id": previous_snapshot_id,
        "delta_table_version": delta_table_version,
        "delta_commit_at_utc": _iso(delta_commit_at, field="delta_commit_at"),
        "snapshot_exported_at_utc": _iso(export_time, field="exported_at"),
        "total_historical_forecast_count": historical_record_count,
        "latest_cycle": {
            "feature_time_utc": summary["latest_cycle"]["feature_time_utc"],
            "target_time_utc": summary["latest_cycle"]["target_time_utc"],
            "state": summary["latest_cycle"]["state"],
            "expected_location_count": EXPECTED_LOCATION_COUNT,
            "observed_location_count": summary["latest_cycle"]["observed_location_count"],
        },
        "location_ids": sorted(location_ids),
        "location_history_counts": location_counts,
        "location_target_date_ranges": {
            location_id: {"first": first_dates[location_id], "last": last_dates[location_id]}
            for location_id in sorted(location_ids)
        },
        "freshness": summary["freshness"],
        "source": summary["source"],
        "model_contract": summary["model_contract"],
        "summary": {**summary_ref, "record_count": len(summary["latest_cycle"]["forecasts"])},
        "timeline_index": {
            "root": index_root,
            "height": index_height,
            "page_count": len(descriptors),
            "max_records_per_page": MAX_TIMELINE_RECORDS_PER_PAGE,
            "max_bytes_per_page": MAX_TIMELINE_PAGE_BYTES,
            "index_fanout": INDEX_FANOUT,
        },
    }
    manifest_bytes = _canonical_bytes(manifest)
    if len(manifest_bytes) > MAX_MANIFEST_BYTES:
        raise V2ExportError("V2 manifest exceeds its configured byte limit")
    manifest_ref = store.put(manifest_bytes, max_bytes=MAX_MANIFEST_BYTES)

    snapshot_dir = v2_root / "snapshots" / snapshot_id
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    _atomic_json(snapshot_dir / "summary.json", summary, max_bytes=MAX_SUMMARY_BYTES)
    _atomic_json(snapshot_dir / "manifest.json", manifest, max_bytes=MAX_MANIFEST_BYTES)
    descriptor_state = [
        {"index_key": key, **value}
        for key, value in sorted(descriptors.items())
    ]
    next_state = {
        "schema_version": STATE_SCHEMA,
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "delta_table_version": delta_table_version,
        "delta_commit_at_utc": manifest["delta_commit_at_utc"],
        "total_historical_forecast_count": historical_record_count,
        "descriptors": descriptor_state,
        "index_node_sha256s": index_node_sha256s,
    }
    state_next_path = snapshot_dir / "index_state.next.json"
    _save_state(state_next_path, next_state)
    candidate = {
        "schema_version": POINTER_SCHEMA,
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "delta_table_version": delta_table_version,
        "snapshot_exported_at_utc": manifest["snapshot_exported_at_utc"],
        "parent_snapshot_id": previous_snapshot_id,
        "manifest_key": manifest_ref["object_key"],
        "manifest_sha256": manifest_ref["sha256"],
        "manifest_bytes": manifest_ref["bytes"],
    }
    bundle_objects = list(store.new_objects.values())
    bundle = {
        "schema_version": BUNDLE_SCHEMA,
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "delta_table_version": delta_table_version,
        "candidate": candidate,
        "manifest": {**manifest_ref, "local_object_name": f"{manifest_ref['sha256']}.json"},
        "objects": sorted(bundle_objects, key=lambda item: item["object_key"]),
        "snapshot_directory": str(snapshot_dir),
    }
    bundle_path = snapshot_dir / "publish_bundle.json"
    _atomic_json(bundle_path, bundle, max_bytes=2_000_000)
    pending = {
        "schema_version": "weather-live-v2-pending/v1",
        "run_id": RUN_ID,
        "snapshot_id": snapshot_id,
        "delta_table_version": delta_table_version,
        "bundle_path": str(bundle_path),
        "published_at_utc": None,
    }
    _atomic_json(pending_path, pending, max_bytes=8_192)
    return {
        "status": "READY_TO_PUBLISH",
        "snapshot_id": snapshot_id,
        "delta_table_version": delta_table_version,
        "historical_record_count": historical_record_count,
        "latest_cycle_state": summary["latest_cycle"]["state"],
        "timeline_page_count": len(descriptors),
        "new_object_count": len(bundle_objects),
        "summary_bytes": len(summary_bytes),
        "manifest_bytes": len(manifest_bytes),
        "bundle_path": str(bundle_path),
    }


def _joined_frame(spark: Any, delta_frame: Any, receipt_path: str | Path) -> Any:
    return _join_receipts(spark, delta_frame, receipt_path)


def export_v2_from_spark(
    spark: Any,
    delta_table_api: Any,
    *,
    run_id: str,
    forecast_delta_path: str | Path,
    receipt_path: str | Path,
    output_root: str | Path,
    location_catalog_path: str | Path,
    exported_at: Any | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F

    if run_id != RUN_ID:
        raise V2ExportError("run_id is not the approved live dashboard run")
    v1.validate_input_paths(run_id, forecast_delta_path, receipt_path)
    run_root = Path(output_root) / run_id
    v2_root = run_root / "v2"
    state = _load_state(v2_root / "index_state.json")
    pending_path = v2_root / "pending.json"
    if pending_path.exists():
        pending = json.loads(pending_path.read_text(encoding="utf-8"))
        if not pending.get("published_at_utc"):
            return {
                "status": "PENDING_PUBLICATION",
                "snapshot_id": pending.get("snapshot_id"),
                "delta_table_version": pending.get("delta_table_version"),
                "bundle_path": pending.get("bundle_path"),
            }
    version, commit_time = v1.read_delta_history_head(spark, delta_table_api, forecast_delta_path)
    if state:
        previous_version = int(state["delta_table_version"])
        if version < previous_version:
            raise V2ExportError("Delta version rollback is not permitted")
        if version == previous_version:
            return {"status": "NO_CHANGE", "delta_table_version": version, "snapshot_id": state["snapshot_id"]}
        inserted_count = _check_delta_insert_only_history(
            delta_table_api.forPath(spark, str(forecast_delta_path)), previous_version, version
        )
    else:
        inserted_count = None
    delta_frame = (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(forecast_delta_path))
    )
    historical_count = _assert_delta_key_integrity(delta_frame)
    joined = _joined_frame(spark, delta_frame, receipt_path)
    location_ids = load_canonical_location_ids(location_catalog_path)
    allowed_locations = set(location_ids)
    latest_rows = _latest_cycle(joined, delta_frame, run_id=run_id, allowed_locations=allowed_locations)
    now = _utc(exported_at or datetime.now(timezone.utc), field="exported_at")

    if state is None:
        timeline_frame = joined.orderBy(F.to_date("target_time"), "location_id", "target_time", "forecast_id")
        timeline_records = _iter_projected_rows(timeline_frame, run_id=run_id, allowed_locations=allowed_locations)
        result = build_v2_bundle(
            run_root=run_root,
            latest_cycle_forecasts=latest_rows,
            timeline_records=timeline_records,
            historical_record_count=historical_count,
            delta_table_version=version,
            delta_commit_at=commit_time,
            exported_at=now,
            location_ids=location_ids,
        )
        return result

    if historical_count - int(state["total_historical_forecast_count"]) != inserted_count:
        raise V2ExportError("Delta row-count change disagrees with append-only transaction metrics")
    start_date, end_date = _date_window(now)
    start_value = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
    end_value = datetime.combine(end_date, datetime.min.time(), tzinfo=timezone.utc)
    timeline_frame = (
        joined.filter((F.col("target_time") >= F.lit(start_value)) & (F.col("target_time") < F.lit(end_value)))
        .orderBy(F.to_date("target_time"), "location_id", "target_time", "forecast_id")
    )
    timeline_records = _iter_projected_rows(timeline_frame, run_id=run_id, allowed_locations=allowed_locations)
    return build_v2_bundle(
        run_root=run_root,
        latest_cycle_forecasts=latest_rows,
        timeline_records=timeline_records,
        historical_record_count=historical_count,
        delta_table_version=version,
        delta_commit_at=commit_time,
        exported_at=now,
        location_ids=location_ids,
        previous_state=state,
        active_window=(start_date, end_date),
    )


def _spark_cli(args: argparse.Namespace) -> dict[str, Any]:
    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("weather-live-dashboard-v2-snapshot-export")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.cores.max", "1")
        .getOrCreate()
    )
    try:
        return export_v2_from_spark(
            spark,
            DeltaTable,
            run_id=args.run_id,
            forecast_delta_path=args.forecast_delta,
            receipt_path=args.receipts,
            output_root=args.output_root,
            location_catalog_path=args.location_catalog,
        )
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    repo_root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description="Export bounded, immutable Live Weather V2 artifacts from a pinned Delta version.")
    parser.add_argument("--run-id", default=RUN_ID)
    parser.add_argument("--forecast-delta", default=v1.DEFAULT_FORECAST_DELTA)
    parser.add_argument("--receipts", default=v1.DEFAULT_RECEIPTS)
    parser.add_argument("--output-root", default=v1.DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--location-catalog", default=str(repo_root / "dashboard/public/maps/vietnam-province-crosswalk-63.json"))
    args = parser.parse_args(argv)
    try:
        v1.validate_input_paths(args.run_id, args.forecast_delta, args.receipts)
        load_canonical_location_ids(args.location_catalog)
        result = _spark_cli(args)
    except Exception as exc:
        print(json.dumps({"status": "UNAVAILABLE", "error_category": type(exc).__name__}, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
