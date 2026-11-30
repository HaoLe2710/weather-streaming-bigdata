from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
from typing import Any

import pytest

from analysis import dashboard_r2_publisher as publisher


class MissingObject(Exception):
    def __init__(self) -> None:
        self.response = {"ResponseMetadata": {"HTTPStatusCode": 404}, "Error": {"Code": "404"}}


class MemoryR2:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.put_calls: list[str] = []
        self.calls = 0

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        self.calls += 1
        if Key not in self.objects:
            raise MissingObject()
        return {"ContentLength": len(self.objects[Key])}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, **kwargs: Any) -> None:
        self.calls += 1
        self.put_calls.append(Key)
        self.objects[Key] = Body

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        self.calls += 1
        return {"Body": io.BytesIO(self.objects[Key])}


def build_test_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    package_id = "test-package-immutable"
    archive_sha = "a" * 64
    root = tmp_path / package_id
    root.mkdir()
    payloads = {
        name: json.dumps({"unit_test_fixture": True}, sort_keys=True).encode()
        for name in publisher.EXPECTED_ARTIFACTS
        if name != "checksums.json"
    }
    checksums = {
        "algorithm": "sha256",
        "source_archive_sha256": archive_sha,
        "artifacts": {
            name: {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
            for name, payload in sorted(payloads.items())
        },
    }
    payloads["checksums.json"] = json.dumps(checksums, sort_keys=True).encode()
    artifacts = {
        name: {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
        for name, payload in sorted(payloads.items())
    }
    manifest = {
        "schema_version": "weather-dashboard-analytics/v1",
        "package_id": package_id,
        "cohort_id": "unit-test-cohort",
        "run_id": "unit-test-run",
        "source": {"archive_sha256": archive_sha},
        "dimensions": {
            "evaluated_slots": 10_584,
            "expected_slots": 10_584,
            "locations": 63,
            "target_hours": 168,
        },
        "artifacts": artifacts,
    }
    manifest_bytes = json.dumps(manifest, sort_keys=True).encode()
    (root / "manifest.json").write_bytes(manifest_bytes)
    for name, payload in payloads.items():
        target = root.joinpath(*Path(name).parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)

    monkeypatch.setattr(publisher, "EXPECTED_PACKAGE_ID", package_id)
    monkeypatch.setattr(publisher, "EXPECTED_ARCHIVE_SHA256", archive_sha)
    monkeypatch.setattr(publisher, "EXPECTED_MANIFEST_SHA256", hashlib.sha256(manifest_bytes).hexdigest())
    monkeypatch.setattr(publisher, "EXPECTED_COHORT_ID", "unit-test-cohort")
    monkeypatch.setattr(publisher, "EXPECTED_RUN_ID", "unit-test-run")
    monkeypatch.setattr(publisher, "PACKAGE_PREFIX", f"dashboard-analytics/{package_id}")
    return root


def test_publisher_uploads_and_verifies_frozen_prefix_idempotently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = build_test_package(tmp_path, monkeypatch)
    client = MemoryR2()

    first = publisher.publish_package(package, client=client)
    assert first["status"] == "PUBLISHED_VERIFIED"
    assert first["object_count"] == len(publisher.EXPECTED_ARTIFACTS) + 1
    assert first["uploaded_object_count"] == first["object_count"]
    assert first["prefix"] == f"dashboard-analytics/{publisher.EXPECTED_PACKAGE_ID}"
    assert len(client.objects) == first["object_count"]
    assert client.put_calls[-1].endswith("/manifest.json")

    put_count = len(client.put_calls)
    second = publisher.publish_package(package, client=client)
    assert second["status"] == "NO_CHANGE"
    assert second["uploaded_object_count"] == 0
    assert len(client.put_calls) == put_count


def test_conflicting_existing_object_is_never_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = build_test_package(tmp_path, monkeypatch)
    client = MemoryR2()
    publisher.publish_package(package, client=client)
    key = next(iter(client.objects))
    original = client.objects[key]
    client.objects[key] = bytes([original[0] ^ 1]) + original[1:]
    put_count = len(client.put_calls)

    with pytest.raises(publisher.PublisherError, match="R2_INTEGRITY_VERIFICATION_FAILED"):
        publisher.publish_package(package, client=client)
    assert len(client.put_calls) == put_count


def test_tampered_package_fails_before_any_r2_operation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = build_test_package(tmp_path, monkeypatch)
    artifact = package / "summary.json"
    raw = artifact.read_bytes()
    artifact.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    client = MemoryR2()

    with pytest.raises(publisher.PublisherError, match="PACKAGE_CHECKSUM_INVALID"):
        publisher.publish_package(package, client=client)
    assert client.calls == 0


def test_unlisted_file_is_rejected_before_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = build_test_package(tmp_path, monkeypatch)
    (package / "unexpected.json").write_text("{}", encoding="utf-8")
    client = MemoryR2()

    with pytest.raises(publisher.PublisherError, match="PACKAGE_PATH_INVALID"):
        publisher.publish_package(package, client=client)
    assert client.calls == 0


def test_publisher_configuration_requires_separate_scoped_credentials() -> None:
    valid = {
        "DASHBOARD_ANALYTICS_PUBLISH_ACCESS_KEY_ID": "publisher-id",
        "DASHBOARD_ANALYTICS_PUBLISH_SECRET_ACCESS_KEY": "publisher-secret",
        "DASHBOARD_ANALYTICS_R2_ENDPOINT": "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        "DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID": "dashboard-reader-id",
        "DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY": "dashboard-reader-secret",
    }
    assert publisher._publisher_settings(valid)["bucket"] == publisher.EXPECTED_BUCKET

    with pytest.raises(publisher.PublisherError, match="PUBLISHER_CREDENTIALS_NOT_CONFIGURED"):
        publisher._publisher_settings({})
    with pytest.raises(publisher.PublisherError, match="PUBLISHER_CREDENTIALS_NOT_SEPARATE"):
        publisher._publisher_settings({**valid, "DASHBOARD_ANALYTICS_PUBLISH_ACCESS_KEY_ID": "dashboard-reader-id"})
    with pytest.raises(publisher.PublisherError, match="R2_ENDPOINT_INVALID"):
        publisher._publisher_settings({**valid, "DASHBOARD_ANALYTICS_R2_ENDPOINT": "http://localhost:9000"})
    with pytest.raises(publisher.PublisherError, match="R2_ENDPOINT_INVALID"):
        publisher._publisher_settings({**valid, "DASHBOARD_ANALYTICS_R2_ENDPOINT": "https://host:invalid"})


def test_publisher_cannot_target_another_bucket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = build_test_package(tmp_path, monkeypatch)
    with pytest.raises(publisher.PublisherError, match="R2_BUCKET_NOT_ALLOWED"):
        publisher.publish_package(package, client=MemoryR2(), bucket="some-other-bucket")
