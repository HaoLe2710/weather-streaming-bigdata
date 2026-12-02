from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable, Mapping
from urllib.parse import urlparse

from ops.azure_t2h import live_weather_r2_publisher as v1
from spark.jobs.live_weather_snapshot_v2_export import (
    BUNDLE_SCHEMA,
    MANIFEST_SCHEMA,
    POINTER_SCHEMA,
    RUN_ID,
    _atomic_json,
    _canonical_bytes,
    _load_state,
    _object_key,
    _sha256,
)


CURRENT_POINTER_KEY = f"weather/live/{RUN_ID}/v2/current.json"
MAX_POINTER_BYTES = 4_096
MAX_MANIFEST_BYTES = 32_000
MAX_OBJECT_BYTES = 512_000
SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
OBJECT_KEY_RE = re.compile(
    rf"^weather/live/{re.escape(RUN_ID)}/v2/objects/sha256/(?P<sha>[a-f0-9]{{64}})\.json$"
)


class V2PublishError(RuntimeError):
    def __init__(self, category: str, message: str) -> None:
        super().__init__(message)
        self.category = category


def _read_local_object(v2_root: Path, digest: str, *, max_bytes: int) -> bytes:
    if not SHA256_RE.fullmatch(digest):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "local object identity is invalid")
    path = v2_root / "objects" / "sha256" / f"{digest}.json"
    try:
        if v2_root.is_symlink() or (v2_root / "objects").is_symlink() or (v2_root / "objects" / "sha256").is_symlink():
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "V2 object directory violates its local boundary")
        if path.is_symlink() or not path.is_file() or path.stat().st_size > max_bytes:
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "local V2 object violates its file boundary")
        payload = path.read_bytes()
    except OSError as exc:
        raise V2PublishError("V2_LOCAL_OBJECT_MISSING", "a required local V2 object is missing") from exc
    if len(payload) > max_bytes or _sha256(payload) != digest:
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "local V2 object checksum or size is invalid")
    return payload


def _read_bundle(bundle_path: str | Path) -> tuple[Path, dict[str, Any], dict[str, Any], bytes]:
    path = Path(bundle_path)
    try:
        if path.is_symlink() or path.name != "publish_bundle.json" or not path.is_file() or path.stat().st_size > 2_000_000:
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish bundle violates its file boundary")
        bundle = json.loads(path.read_text(encoding="utf-8"))
    except V2PublishError:
        raise
    except (OSError, json.JSONDecodeError) as exc:
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish bundle is missing or malformed") from exc
    if (
        not isinstance(bundle, Mapping)
        or bundle.get("schema_version") != BUNDLE_SCHEMA
        or bundle.get("run_id") != RUN_ID
        or not isinstance(bundle.get("candidate"), Mapping)
        or not isinstance(bundle.get("manifest"), Mapping)
        or not isinstance(bundle.get("objects"), list)
    ):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish bundle contract is invalid")
    candidate = dict(bundle["candidate"])
    manifest_ref = dict(bundle["manifest"])
    candidate_version = candidate.get("delta_table_version")
    manifest_digest = manifest_ref.get("sha256")
    manifest_size = manifest_ref.get("bytes")
    if (
        candidate.get("schema_version") != POINTER_SCHEMA
        or candidate.get("run_id") != RUN_ID
        or candidate.get("snapshot_id") != bundle.get("snapshot_id")
        or isinstance(candidate_version, bool)
        or not isinstance(candidate_version, int)
        or candidate_version < 0
        or candidate_version != bundle.get("delta_table_version")
        or not isinstance(manifest_digest, str)
        or not SHA256_RE.fullmatch(manifest_digest)
        or manifest_ref.get("object_key") != _object_key(RUN_ID, manifest_digest)
        or isinstance(manifest_size, bool)
        or not isinstance(manifest_size, int)
        or manifest_size < 1
        or manifest_size > MAX_MANIFEST_BYTES
        or manifest_ref.get("object_key") != candidate.get("manifest_key")
        or manifest_digest != candidate.get("manifest_sha256")
        or manifest_size != candidate.get("manifest_bytes")
    ):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "candidate and manifest reference disagree")
    snapshot_dir = path.parent.resolve()
    if (
        path.parent.name != candidate.get("snapshot_id")
        or path.parents[1].name != "snapshots"
        or path.parents[2].name != "v2"
        or path.parents[3].name != RUN_ID
    ):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish bundle is outside the approved run directory")
    run_root = path.parents[3]
    for directory in (run_root, path.parents[2], path.parents[1], path.parent):
        if directory.is_symlink() or not directory.is_dir():
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish bundle directory violates its local boundary")
    v2_root = path.parents[2]
    manifest_bytes = _read_local_object(v2_root, manifest_digest, max_bytes=MAX_MANIFEST_BYTES)
    try:
        manifest = json.loads(manifest_bytes)
    except json.JSONDecodeError as exc:
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "local V2 manifest is malformed") from exc
    if not isinstance(manifest, Mapping):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "local V2 manifest is malformed")
    delta_version = manifest.get("delta_table_version")
    historical_count = manifest.get("total_historical_forecast_count")
    if (
        len(manifest_bytes) != manifest_ref.get("bytes")
        or not isinstance(manifest, Mapping)
        or manifest.get("schema_version") != MANIFEST_SCHEMA
        or manifest.get("run_id") != RUN_ID
        or manifest.get("snapshot_id") != candidate.get("snapshot_id")
        or manifest.get("delta_table_version") != candidate.get("delta_table_version")
        or manifest.get("parent_snapshot_id") != candidate.get("parent_snapshot_id")
        or isinstance(delta_version, bool)
        or not isinstance(delta_version, int)
        or delta_version < 0
        or isinstance(historical_count, bool)
        or not isinstance(historical_count, int)
        or historical_count < 0
    ):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "manifest identity or count is invalid")
    return snapshot_dir, candidate, dict(manifest), manifest_bytes


def _remote_current(
    client: Any,
    bucket: str,
    *,
    sleep: Callable[[float], None],
    retry_counter: list[int],
) -> tuple[dict[str, Any] | None, str | None]:
    try:
        payload, etag = v1._remote_get(
            client,
            bucket,
            CURRENT_POINTER_KEY,
            max_bytes=MAX_POINTER_BYTES,
            sleep=sleep,
            retry_counter=retry_counter,
        )
    except v1.R2PublishError as exc:
        cause = exc.__cause__
        if cause is not None and v1._is_missing_object(cause):
            return None, None
        raise V2PublishError(exc.category, "current V2 pointer could not be read") from exc
    try:
        pointer = json.loads(payload)
    except json.JSONDecodeError as exc:
        raise V2PublishError("V2_POINTER_INTEGRITY_FAILURE", "current V2 pointer is malformed") from exc
    if (
        not isinstance(pointer, Mapping)
        or set(pointer)
        != {
            "schema_version",
            "run_id",
            "snapshot_id",
            "delta_table_version",
            "manifest_key",
            "manifest_sha256",
            "manifest_bytes",
            "published_at_utc",
            "parent_snapshot_id",
        }
        or pointer.get("schema_version") != POINTER_SCHEMA
        or pointer.get("run_id") != RUN_ID
        or not isinstance(pointer.get("snapshot_id"), str)
        or not re.fullmatch(r"delta-v\d+-[a-f0-9]{20}", pointer["snapshot_id"])
        or isinstance(pointer.get("delta_table_version"), bool)
        or not isinstance(pointer.get("delta_table_version"), int)
        or pointer["delta_table_version"] < 0
        or int(pointer["snapshot_id"].split("-", 2)[1][1:]) != pointer["delta_table_version"]
        or not isinstance(pointer.get("manifest_sha256"), str)
        or not SHA256_RE.fullmatch(pointer["manifest_sha256"])
        or pointer.get("manifest_key") != _object_key(RUN_ID, pointer.get("manifest_sha256", ""))
        or isinstance(pointer.get("manifest_bytes"), bool)
        or not isinstance(pointer.get("manifest_bytes"), int)
        or not 0 < pointer["manifest_bytes"] <= MAX_MANIFEST_BYTES
        or not v1._valid_timestamp(pointer.get("published_at_utc"))
        or (pointer.get("parent_snapshot_id") is not None and not re.fullmatch(r"delta-v\d+-[a-f0-9]{20}", str(pointer.get("parent_snapshot_id"))))
        or not etag
    ):
        raise V2PublishError("V2_POINTER_INTEGRITY_FAILURE", "current V2 pointer failed identity validation")
    return dict(pointer), str(etag)


def _validate_object_entries(bundle: Mapping[str, Any], v2_root: Path) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in bundle["objects"]:
        if not isinstance(raw, Mapping) or set(raw) != {"object_key", "sha256", "bytes", "local_object_name"}:
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish object entry is malformed")
        digest = raw.get("sha256")
        key = raw.get("object_key")
        size = raw.get("bytes")
        match = OBJECT_KEY_RE.fullmatch(key) if isinstance(key, str) else None
        if (
            not isinstance(digest, str)
            or not SHA256_RE.fullmatch(digest)
            or match is None
            or match.group("sha") != digest
            or isinstance(size, bool)
            or not isinstance(size, int)
            or not 0 < size <= MAX_OBJECT_BYTES
            or raw.get("local_object_name") != f"{digest}.json"
            or digest in seen
        ):
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish object identity is invalid")
        payload = _read_local_object(v2_root, digest, max_bytes=MAX_OBJECT_BYTES)
        if len(payload) != size:
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish object byte count is invalid")
        seen.add(digest)
        entries.append(dict(raw))
    return entries


def _manifest_reference(manifest: Mapping[str, Any], name: str) -> dict[str, Any]:
    value = manifest.get(name)
    if not isinstance(value, Mapping):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "manifest artifact reference is missing")
    digest = value.get("sha256")
    if (
        not isinstance(digest, str)
        or not SHA256_RE.fullmatch(digest)
        or value.get("object_key") != _object_key(RUN_ID, digest)
        or isinstance(value.get("bytes"), bool)
        or not isinstance(value.get("bytes"), int)
        or value["bytes"] < 1
    ):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "manifest artifact reference is invalid")
    return dict(value)


def _verify_remote_reference(
    client: Any,
    bucket: str,
    reference: Mapping[str, Any],
    *,
    max_bytes: int,
    sleep: Callable[[float], None],
    retry_counter: list[int],
) -> bytes:
    try:
        payload, _ = v1._remote_get(
            client,
            bucket,
            str(reference["object_key"]),
            max_bytes=max_bytes,
            sleep=sleep,
            retry_counter=retry_counter,
        )
    except v1.R2PublishError as exc:
        raise V2PublishError("V2_REMOTE_OBJECT_MISSING", "a manifest-referenced V2 object is unavailable") from exc
    if len(payload) != reference["bytes"] or _sha256(payload) != reference["sha256"]:
        raise V2PublishError("V2_REMOTE_INTEGRITY_FAILURE", "a manifest-referenced V2 object failed verification")
    return payload


def _promote_local_state(snapshot_dir: Path, run_root: Path, candidate: Mapping[str, Any], published_at: str) -> None:
    next_path = snapshot_dir / "index_state.next.json"
    state = _load_state(next_path)
    if not state or state.get("snapshot_id") != candidate.get("snapshot_id"):
        raise V2PublishError("V2_LOCAL_STATE_FAILURE", "next V2 index state is missing or inconsistent")
    state_path = run_root / "v2" / "index_state.json"
    pointer = {
        "schema_version": POINTER_SCHEMA,
        "run_id": RUN_ID,
        "snapshot_id": candidate["snapshot_id"],
        "delta_table_version": candidate["delta_table_version"],
        "manifest_key": candidate["manifest_key"],
        "manifest_sha256": candidate["manifest_sha256"],
        "manifest_bytes": candidate["manifest_bytes"],
        "published_at_utc": published_at,
        "parent_snapshot_id": candidate.get("parent_snapshot_id"),
    }
    _atomic_json(run_root / "v2" / "current.json", pointer, max_bytes=MAX_POINTER_BYTES)
    payload = next_path.read_bytes()
    state_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = state_path.with_name(f".{state_path.name}.{os.getpid()}.tmp")
    temporary.write_bytes(payload)
    os.replace(temporary, state_path)
    pending_path = run_root / "v2" / "pending.json"
    pending = {
        "schema_version": "weather-live-v2-pending/v1",
        "run_id": RUN_ID,
        "snapshot_id": candidate["snapshot_id"],
        "delta_table_version": candidate["delta_table_version"],
        "bundle_path": str(snapshot_dir / "publish_bundle.json"),
        "published_at_utc": published_at,
    }
    _atomic_json(pending_path, pending, max_bytes=8_192)


def publish_v2_bundle(
    bundle_path: str | Path,
    *,
    bucket: str,
    endpoint: str,
    access_key_id: str,
    secret_access_key: str,
    client: Any | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> dict[str, Any]:
    if not all((bucket, endpoint, access_key_id, secret_access_key)):
        raise V2PublishError("R2_CREDENTIALS_NOT_CONFIGURED", "R2 endpoint, bucket, and credentials are required")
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
        raise V2PublishError("R2_CONFIGURATION_INVALID", "R2 endpoint must use the account S3 endpoint over HTTPS")

    path = Path(bundle_path)
    snapshot_dir, candidate, manifest, manifest_bytes = _read_bundle(path)
    v2_root = path.parents[2]
    run_root = v2_root.parent
    try:
        bundle = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "publish bundle could not be reread") from exc
    objects = _validate_object_entries(bundle, v2_root)
    manifest_ref = dict(bundle["manifest"])
    # The manifest is always immutable and uploaded after its dependencies.
    manifest_entry = next((item for item in objects if item["sha256"] == manifest_ref["sha256"]), None)
    if manifest_entry is None:
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "manifest is absent from the publish set")
    if manifest.get("delta_table_version") != candidate.get("delta_table_version"):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "manifest Delta version differs from candidate")
    summary_ref = _manifest_reference(manifest, "summary")
    index = manifest.get("timeline_index")
    if not isinstance(index, Mapping) or not isinstance(index.get("root"), (Mapping, type(None))):
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "timeline index root reference is malformed")
    if index.get("root") is not None:
        root_ref = dict(index["root"])
        if root_ref.get("object_key") != _object_key(RUN_ID, root_ref.get("sha256", "")):
            raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "timeline index root key is invalid")

    client = client or v1._make_client(endpoint, access_key_id, secret_access_key)
    retry_counter = [0]
    existing, etag = _remote_current(client, bucket, sleep=sleep, retry_counter=retry_counter)
    if existing is not None:
        existing_version = int(existing["delta_table_version"])
        if existing_version > int(candidate["delta_table_version"]):
            raise V2PublishError("V2_VERSION_ROLLBACK", "candidate Delta version is older than the current R2 pointer")
        if existing_version == int(candidate["delta_table_version"]):
            if existing["snapshot_id"] != candidate["snapshot_id"]:
                raise V2PublishError("V2_VERSION_CONFLICT", "same Delta version has a different immutable V2 identity")
            _verify_remote_reference(client, bucket, manifest_ref, max_bytes=MAX_MANIFEST_BYTES, sleep=sleep, retry_counter=retry_counter)
            _verify_remote_reference(client, bucket, summary_ref, max_bytes=MAX_OBJECT_BYTES, sleep=sleep, retry_counter=retry_counter)
            _promote_local_state(snapshot_dir, run_root, candidate, str(existing["published_at_utc"]))
            return {"status": "NO_CHANGE", "snapshot_id": candidate["snapshot_id"], "delta_table_version": candidate["delta_table_version"], "retry_count": retry_counter[0]}
        if candidate.get("parent_snapshot_id") != existing.get("snapshot_id"):
            raise V2PublishError("V2_PARENT_POINTER_CONFLICT", "R2 pointer changed since the candidate base version")
    elif candidate.get("parent_snapshot_id") is not None:
        raise V2PublishError("V2_PARENT_POINTER_CONFLICT", "candidate expects a V2 parent pointer that is absent")

    for entry in objects:
        if entry["sha256"] == manifest_ref["sha256"]:
            continue
        payload = _read_local_object(v2_root, entry["sha256"], max_bytes=MAX_OBJECT_BYTES)
        try:
            v1._put_immutable(
                client,
                bucket,
                entry["object_key"],
                payload,
                entry["sha256"],
                content_type="application/json",
                sleep=sleep,
                retry_counter=retry_counter,
            )
        except v1.R2PublishError as exc:
            raise V2PublishError(exc.category, "immutable V2 artifact publication failed") from exc

    # Verify the bounded summary and index root before making the manifest current.
    _verify_remote_reference(client, bucket, summary_ref, max_bytes=MAX_SUMMARY_BYTES_FOR_PUBLISH, sleep=sleep, retry_counter=retry_counter)
    if index.get("root") is not None:
        _verify_remote_reference(client, bucket, dict(index["root"]), max_bytes=64_000, sleep=sleep, retry_counter=retry_counter)
    manifest_payload = _read_local_object(v2_root, manifest_ref["sha256"], max_bytes=MAX_MANIFEST_BYTES)
    try:
        v1._put_immutable(
            client,
            bucket,
            manifest_ref["object_key"],
            manifest_payload,
            manifest_ref["sha256"],
            content_type="application/json",
            sleep=sleep,
            retry_counter=retry_counter,
        )
    except v1.R2PublishError as exc:
        raise V2PublishError(exc.category, "V2 manifest publication failed") from exc
    _verify_remote_reference(client, bucket, manifest_ref, max_bytes=MAX_MANIFEST_BYTES, sleep=sleep, retry_counter=retry_counter)

    published_at = now().astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    pointer = {
        "schema_version": POINTER_SCHEMA,
        "run_id": RUN_ID,
        "snapshot_id": candidate["snapshot_id"],
        "delta_table_version": candidate["delta_table_version"],
        "manifest_key": manifest_ref["object_key"],
        "manifest_sha256": manifest_ref["sha256"],
        "manifest_bytes": manifest_ref["bytes"],
        "published_at_utc": published_at,
        "parent_snapshot_id": candidate.get("parent_snapshot_id"),
    }
    pointer_bytes = _canonical_bytes(pointer)
    if len(pointer_bytes) > MAX_POINTER_BYTES:
        raise V2PublishError("V2_LOCAL_INTEGRITY_FAILURE", "V2 current pointer exceeds its byte limit")
    condition = {"IfMatch": etag} if etag is not None else {"IfNoneMatch": "*"}
    try:
        v1._request(
            lambda: client.put_object(
                Bucket=bucket,
                Key=CURRENT_POINTER_KEY,
                Body=pointer_bytes,
                ContentType="application/json",
                CacheControl="no-store, max-age=0",
                Metadata={"sha256": _sha256(pointer_bytes)},
                **condition,
            ),
            attempts=1,
            sleep=sleep,
            retry_counter=retry_counter,
        )
    except v1.R2PublishError as exc:
        current_after_race, _ = _remote_current(client, bucket, sleep=sleep, retry_counter=retry_counter)
        if current_after_race and current_after_race.get("snapshot_id") == candidate["snapshot_id"]:
            _promote_local_state(snapshot_dir, run_root, candidate, str(current_after_race["published_at_utc"]))
            return {"status": "NO_CHANGE", "snapshot_id": candidate["snapshot_id"], "delta_table_version": candidate["delta_table_version"], "retry_count": retry_counter[0]}
        if exc.__cause__ is not None and v1._is_precondition_failure(exc.__cause__):
            raise V2PublishError("V2_POINTER_CONFLICT", "another publisher advanced the V2 pointer") from exc
        raise V2PublishError(exc.category, "V2 current pointer publication failed") from exc

    remote_pointer, _ = _remote_current(client, bucket, sleep=sleep, retry_counter=retry_counter)
    if remote_pointer is None or remote_pointer.get("snapshot_id") != candidate["snapshot_id"]:
        raise V2PublishError("V2_POINTER_INTEGRITY_FAILURE", "published current pointer failed read-back verification")
    _promote_local_state(snapshot_dir, run_root, candidate, published_at)
    return {
        "status": "PUBLISHED_VERIFIED",
        "snapshot_id": candidate["snapshot_id"],
        "delta_table_version": candidate["delta_table_version"],
        "historical_record_count": manifest["total_historical_forecast_count"],
        "timeline_page_count": manifest["timeline_index"]["page_count"],
        "uploaded_object_count": len(objects),
        "retry_count": retry_counter[0],
    }


MAX_SUMMARY_BYTES_FOR_PUBLISH = 512_000


def _make_client(endpoint: str, access_key_id: str, secret_access_key: str) -> Any:
    return v1._make_client(endpoint, access_key_id, secret_access_key)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish one locally verified Live Weather V2 bundle to its V2-only R2 pointer.")
    parser.add_argument("bundle", help="path to a V2 publish_bundle.json generated from authoritative Delta")
    parser.add_argument("--bucket", default=os.getenv("DASHBOARD_LIVE_WEATHER_R2_BUCKET"))
    parser.add_argument("--endpoint", default=os.getenv("DASHBOARD_LIVE_WEATHER_R2_ENDPOINT"))
    args = parser.parse_args(argv)
    access_key_id = os.getenv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "")
    secret_access_key = os.getenv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "")
    try:
        result = publish_v2_bundle(
            args.bundle,
            bucket=args.bucket or "",
            endpoint=args.endpoint or "",
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
        )
    except Exception as exc:
        category = exc.category if isinstance(exc, V2PublishError) else type(exc).__name__
        print(json.dumps({"status": "FAIL", "error_category": category}, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
