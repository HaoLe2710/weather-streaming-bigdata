"""Publish the frozen dashboard analytics package to a private R2 prefix.

This command uses dedicated publisher credentials and never updates a pointer.
Existing objects are immutable: identical bytes are verified and skipped, while
any conflict fails closed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from pathlib import Path, PurePosixPath
from typing import Any, Mapping
from urllib.parse import urlparse

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
EXPECTED_ARCHIVE_SHA256 = "5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768"
EXPECTED_MANIFEST_SHA256 = "c623b2bbff462780506e8605d2518c3f8fcd0245a94fb22c46d753a0f8b8b4fe"
EXPECTED_COHORT_ID = "prospective-t2h-20261010T120000Z"
EXPECTED_RUN_ID = "20261010T111433Z-prospective-live-t2h-v1"
EXPECTED_PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b"
EXPECTED_BUCKET = "weather-live-forecasts"
PACKAGE_PREFIX = f"dashboard-analytics/{EXPECTED_PACKAGE_ID}"
MAX_MANIFEST_BYTES = 32_768
MAX_ARTIFACT_BYTES = 4_000_000
EXPECTED_ARTIFACTS = frozenset(
    {
        "checksums.json",
        "error-distributions.json",
        "hourly.json",
        "integrity.json",
        "locations.json",
        "summary.json",
        *(f"partitions/2026-10-{day:02d}.json" for day in range(10, 18)),
    }
)


class PublisherError(RuntimeError):
    """Safe, non-sensitive publisher failure category."""


def _fail(category: str) -> None:
    raise PublisherError(category)


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_regular_file(root: Path, relative_name: str, limit: int) -> bytes:
    relative = PurePosixPath(relative_name)
    if relative.is_absolute() or ".." in relative.parts or "\\" in relative_name:
        _fail("PACKAGE_PATH_INVALID")
    candidate = root.joinpath(*relative.parts)
    try:
        info = candidate.lstat()
        resolved = candidate.resolve(strict=True)
    except OSError:
        _fail("PACKAGE_FILE_MISSING")
    if (
        candidate.is_symlink()
        or not candidate.is_file()
        or not resolved.is_relative_to(root)
        or info.st_size <= 0
        or info.st_size > limit
    ):
        _fail("PACKAGE_FILE_INVALID")
    try:
        raw = candidate.read_bytes()
    except OSError:
        _fail("PACKAGE_FILE_UNREADABLE")
    if len(raw) != info.st_size or len(raw) > limit:
        _fail("PACKAGE_FILE_INVALID")
    return raw


def validate_package(package_dir: str | Path) -> tuple[Path, dict[str, Any], dict[str, bytes]]:
    supplied = Path(package_dir)
    if supplied.is_symlink() or not supplied.is_dir():
        _fail("PACKAGE_DIRECTORY_INVALID")
    try:
        root = supplied.resolve(strict=True)
    except OSError:
        _fail("PACKAGE_DIRECTORY_INVALID")
    if root.name != EXPECTED_PACKAGE_ID:
        _fail("PACKAGE_ID_INVALID")

    expected_files = EXPECTED_ARTIFACTS | {"manifest.json"}
    observed_files: set[str] = set()
    try:
        for item in root.rglob("*"):
            relative_name = item.relative_to(root).as_posix()
            if item.is_symlink():
                _fail("PACKAGE_PATH_INVALID")
            if item.is_dir():
                if relative_name != "partitions":
                    _fail("PACKAGE_PATH_INVALID")
            elif item.is_file():
                observed_files.add(relative_name)
            else:
                _fail("PACKAGE_PATH_INVALID")
    except OSError:
        _fail("PACKAGE_DIRECTORY_INVALID")
    if observed_files != expected_files:
        _fail("PACKAGE_PATH_INVALID")

    manifest_bytes = _read_regular_file(root, "manifest.json", MAX_MANIFEST_BYTES)
    if _sha256(manifest_bytes) != EXPECTED_MANIFEST_SHA256:
        _fail("MANIFEST_CHECKSUM_INVALID")
    try:
        manifest = json.loads(manifest_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError):
        _fail("MANIFEST_INVALID")
    if not isinstance(manifest, dict):
        _fail("MANIFEST_INVALID")

    artifacts = manifest.get("artifacts")
    dimensions = manifest.get("dimensions")
    source = manifest.get("source")
    if (
        manifest.get("schema_version") != "weather-dashboard-analytics/v1"
        or manifest.get("package_id") != EXPECTED_PACKAGE_ID
        or manifest.get("cohort_id") != EXPECTED_COHORT_ID
        or manifest.get("run_id") != EXPECTED_RUN_ID
        or not isinstance(source, dict)
        or source.get("archive_sha256") != EXPECTED_ARCHIVE_SHA256
        or dimensions
        != {
            "evaluated_slots": 10_584,
            "expected_slots": 10_584,
            "locations": 63,
            "target_hours": 168,
        }
        or not isinstance(artifacts, dict)
        or set(artifacts) != EXPECTED_ARTIFACTS
    ):
        _fail("MANIFEST_CONTRACT_INVALID")

    payloads: dict[str, bytes] = {}
    normalized_manifest: dict[str, dict[str, Any]] = {}
    for name in sorted(EXPECTED_ARTIFACTS):
        entry = artifacts.get(name)
        if (
            not isinstance(entry, dict)
            or isinstance(entry.get("bytes"), bool)
            or not isinstance(entry.get("bytes"), int)
            or not 0 < entry["bytes"] <= MAX_ARTIFACT_BYTES
            or not isinstance(entry.get("sha256"), str)
            or not re.fullmatch(r"[a-f0-9]{64}", entry["sha256"])
        ):
            _fail("MANIFEST_ARTIFACT_INVALID")
        raw = _read_regular_file(root, name, min(entry["bytes"], MAX_ARTIFACT_BYTES))
        if len(raw) != entry["bytes"] or _sha256(raw) != entry["sha256"]:
            _fail("PACKAGE_CHECKSUM_INVALID")
        payloads[name] = raw
        normalized_manifest[name] = {"bytes": entry["bytes"], "sha256": entry["sha256"]}

    try:
        checksums = json.loads(payloads["checksums.json"])
    except (UnicodeDecodeError, json.JSONDecodeError):
        _fail("CHECKSUMS_MANIFEST_INVALID")
    if (
        not isinstance(checksums, dict)
        or checksums.get("algorithm") != "sha256"
        or checksums.get("source_archive_sha256") != EXPECTED_ARCHIVE_SHA256
        or checksums.get("artifacts") != {
            name: normalized_manifest[name]
            for name in sorted(EXPECTED_ARTIFACTS - {"checksums.json"})
        }
    ):
        _fail("CHECKSUMS_MANIFEST_INVALID")
    payloads["manifest.json"] = manifest_bytes
    return root, manifest, payloads


def _is_missing_object(error: Exception) -> bool:
    response = getattr(error, "response", None)
    if not isinstance(response, Mapping):
        return False
    metadata = response.get("ResponseMetadata")
    error_data = response.get("Error")
    status = metadata.get("HTTPStatusCode") if isinstance(metadata, Mapping) else None
    code = error_data.get("Code") if isinstance(error_data, Mapping) else None
    return status == 404 or code in {"404", "NoSuchKey", "NotFound"}


def _read_remote_object(client: Any, bucket: str, key: str, limit: int) -> bytes:
    try:
        result = client.get_object(Bucket=bucket, Key=key)
        body = result["Body"]
        declared_length = result.get("ContentLength")
        if isinstance(declared_length, int) and declared_length > limit:
            _fail("R2_OBJECT_TOO_LARGE")
        chunks: list[bytes] = []
        length = 0
        while True:
            chunk = body.read(min(65_536, limit + 1 - length))
            if not chunk:
                break
            chunks.append(chunk)
            length += len(chunk)
            if length > limit:
                _fail("R2_OBJECT_TOO_LARGE")
        raw = b"".join(chunks)
        close = getattr(body, "close", None)
        if callable(close):
            close()
    except PublisherError:
        raise
    except Exception:
        _fail("R2_READ_FAILED")
    if len(raw) > limit:
        _fail("R2_OBJECT_TOO_LARGE")
    return raw


def publish_package(
    package_dir: str | Path,
    *,
    client: Any,
    bucket: str = EXPECTED_BUCKET,
) -> dict[str, Any]:
    if bucket != EXPECTED_BUCKET:
        _fail("R2_BUCKET_NOT_ALLOWED")
    _, _, payloads = validate_package(package_dir)
    uploaded = 0
    total_bytes = 0

    # The manifest is the server-side package discovery marker; publish it only
    # after every immutable artifact has been uploaded and read back verified.
    ordered_names = sorted(set(payloads) - {"manifest.json"}) + ["manifest.json"]
    for artifact_name in ordered_names:
        raw = payloads[artifact_name]
        key = f"{PACKAGE_PREFIX}/{artifact_name}"
        try:
            head = client.head_object(Bucket=bucket, Key=key)
        except Exception as error:
            if not _is_missing_object(error):
                _fail("R2_READ_FAILED")
            try:
                client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=raw,
                    ContentLength=len(raw),
                    ContentType="application/json; charset=utf-8",
                    CacheControl="private, max-age=31536000, immutable",
                    Metadata={"package-id": EXPECTED_PACKAGE_ID, "sha256": _sha256(raw)},
                )
            except Exception:
                _fail("R2_WRITE_FAILED")
            uploaded += 1
            total_bytes += len(raw)
        else:
            content_length = head.get("ContentLength") if isinstance(head, Mapping) else None
            if content_length != len(raw):
                _fail("R2_IMMUTABLE_OBJECT_CONFLICT")

        remote = _read_remote_object(client, bucket, key, len(raw))
        if len(remote) != len(raw) or _sha256(remote) != _sha256(raw):
            _fail("R2_INTEGRITY_VERIFICATION_FAILED")

    return {
        "status": "PUBLISHED_VERIFIED" if uploaded else "NO_CHANGE",
        "package_id": EXPECTED_PACKAGE_ID,
        "object_count": len(payloads),
        "uploaded_object_count": uploaded,
        "uploaded_bytes": total_bytes,
        "prefix": PACKAGE_PREFIX,
    }


def _publisher_settings(environ: Mapping[str, str]) -> dict[str, str]:
    access_key_id = environ.get("DASHBOARD_ANALYTICS_PUBLISH_ACCESS_KEY_ID", "")
    secret_access_key = environ.get("DASHBOARD_ANALYTICS_PUBLISH_SECRET_ACCESS_KEY", "")
    endpoint = environ.get("DASHBOARD_ANALYTICS_R2_ENDPOINT", "")
    bucket = environ.get("DASHBOARD_ANALYTICS_R2_BUCKET", EXPECTED_BUCKET)
    read_access_key = environ.get("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "")
    read_secret_key = environ.get("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "")
    if not access_key_id.strip() or not secret_access_key.strip():
        _fail("PUBLISHER_CREDENTIALS_NOT_CONFIGURED")
    if (read_access_key and access_key_id == read_access_key) or (
        read_secret_key and secret_access_key == read_secret_key
    ):
        _fail("PUBLISHER_CREDENTIALS_NOT_SEPARATE")
    if bucket != EXPECTED_BUCKET:
        _fail("R2_BUCKET_NOT_ALLOWED")
    parsed = urlparse(endpoint)
    try:
        port = parsed.port
    except ValueError:
        _fail("R2_ENDPOINT_INVALID")
    if (
        parsed.scheme != "https"
        or not re.fullmatch(r"[a-f0-9]{32}\.r2\.cloudflarestorage\.com", parsed.hostname or "")
        or parsed.path not in {"", "/"}
        or parsed.params
        or parsed.query
        or parsed.fragment
        or parsed.username
        or parsed.password
        or port is not None
    ):
        _fail("R2_ENDPOINT_INVALID")
    return {
        "endpoint": endpoint,
        "bucket": bucket,
        "access_key_id": access_key_id,
        "secret_access_key": secret_access_key,
    }


def _make_client(settings: Mapping[str, str]) -> Any:
    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        _fail("R2_SDK_MISSING")
    try:
        return boto3.client(
            "s3",
            endpoint_url=settings["endpoint"],
            region_name="auto",
            aws_access_key_id=settings["access_key_id"],
            aws_secret_access_key=settings["secret_access_key"],
            config=Config(
                signature_version="s3v4",
                connect_timeout=5,
                read_timeout=15,
                retries={"max_attempts": 2, "mode": "standard"},
                s3={"addressing_style": "path"},
            ),
        )
    except Exception:
        _fail("R2_CLIENT_CONFIGURATION_FAILED")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--package-dir",
        type=Path,
        default=REPOSITORY_ROOT
        / "data"
        / "runtime"
        / "dashboard-export"
        / EXPECTED_PACKAGE_ID,
    )
    args = parser.parse_args(argv)
    try:
        settings = _publisher_settings(os.environ)
        result = publish_package(
            args.package_dir,
            client=_make_client(settings),
            bucket=settings["bucket"],
        )
    except PublisherError as error:
        print(f"Dashboard analytics publish failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
