"""Poll the approved live Delta table and deliver verified snapshots to private R2."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Mapping
import uuid

from ops.azure_t2h.live_weather_r2_publisher import (
    FEATURE_LIST_SHA256,
    MODEL_SHA256,
    RUN_ID,
    R2PublishError,
    publish_from_environment,
    publish_status_document,
    verify_local_snapshot,
)
from ops.azure_t2h.live_weather_observability import (
    build_status_document,
    collect_runtime_telemetry,
    configured_ttls,
    unknown_runtime_telemetry,
)


EXPECTED_COMPOSE_FILE = "docker-compose.yml:compose.azure.yaml:compose.azure.resources.yaml"
INFERENCE_SERVICE = "streaming-inference-t2h-live"
EXPECTED_TOPIC = (
    "weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1"
)
EXPECTED_MODEL_ID = "WEATHER_XGBOOST_GLOBAL_T2H_V1_1"
EXPECTED_FEATURE_SET_ID = "WEATHER_FORECAST_FE_T2H_V1_1"
DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_LOCK_PATH = Path("/run/lock/weather-live-snapshot-delivery.lock")
MAX_INFERENCE_CONTAINER_CPU_PERCENT = 85.0
MAX_INFERENCE_CONTAINER_MEMORY_PERCENT = 80.0


class DeliveryError(RuntimeError):
    def __init__(self, category: str, message: str):
        super().__init__(message)
        self.category = category


class DeliveryLockBusy(DeliveryError):
    def __init__(self):
        super().__init__("LOCK_BUSY", "another live snapshot delivery attempt holds the process lock")


@contextmanager
def exclusive_process_lock(path: str | Path) -> Iterator[None]:
    """Acquire a non-blocking OS lock; the kernel releases it on process exit/crash."""
    lock_path = Path(path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    stream = lock_path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            stream.seek(0, os.SEEK_END)
            if stream.tell() == 0:
                stream.write(b"\0")
                stream.flush()
            stream.seek(0)
            try:
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise DeliveryLockBusy() from exc
            try:
                yield
            finally:
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise DeliveryLockBusy() from exc
            try:
                yield
            finally:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    finally:
        stream.close()


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _emit(payload: Mapping[str, Any]) -> None:
    print(json.dumps(dict(payload), ensure_ascii=False, sort_keys=True), flush=True)


def validate_azure_compose(repo_root: Path, env: Mapping[str, str], run: Callable[..., subprocess.CompletedProcess[str]]) -> None:
    if env.get("WEATHER_AZURE_RUNTIME") != "1":
        raise DeliveryError("AZURE_RUNTIME_NOT_CONFIGURED", "Azure runtime marker is missing")
    if env.get("COMPOSE_FILE") != EXPECTED_COMPOSE_FILE:
        raise DeliveryError("COMPOSE_CONFIGURATION_INVALID", "Azure requires the complete three-file Compose stack")
    for file_name in EXPECTED_COMPOSE_FILE.split(":"):
        candidate = repo_root / file_name
        if not candidate.is_file() or candidate.is_symlink():
            raise DeliveryError("COMPOSE_CONFIGURATION_MISSING", "an Azure Compose overlay is missing or unsafe")
    result = run(
        ["docker", "compose", "--profile", "t2h-live", "config", "--quiet"],
        cwd=repo_root,
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode != 0:
        raise DeliveryError("COMPOSE_CONFIGURATION_INVALID", "Azure Compose validation failed")


def _inspect_container(
    repo_root: Path,
    env: Mapping[str, str],
    run: Callable[..., subprocess.CompletedProcess[str]],
) -> dict[str, Any]:
    ps = run(
        ["docker", "compose", "--profile", "t2h-live", "ps", "--all", "--quiet", INFERENCE_SERVICE],
        cwd=repo_root,
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if ps.returncode != 0:
        raise DeliveryError("INFERENCE_CONTAINER_UNAVAILABLE", "could not inspect the live inference service")
    container_ids = [line.strip() for line in ps.stdout.splitlines() if line.strip()]
    if len(container_ids) != 1:
        raise DeliveryError("INFERENCE_CONTAINER_UNAVAILABLE", "the configured live inference service is not a single container")
    inspected = run(
        ["docker", "inspect", container_ids[0]],
        cwd=repo_root,
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if inspected.returncode != 0:
        raise DeliveryError("INFERENCE_CONTAINER_UNAVAILABLE", "could not read live inference container state")
    try:
        payload = json.loads(inspected.stdout)
        container = payload[0]
        state = container["State"]
        config = container["Config"]
    except (json.JSONDecodeError, IndexError, KeyError, TypeError) as exc:
        raise DeliveryError("INFERENCE_CONTAINER_UNAVAILABLE", "live inference container metadata is malformed") from exc
    if state.get("Status") != "running" or state.get("Running") is not True or state.get("Restarting") is True:
        raise DeliveryError("INFERENCE_CONTAINER_UNAVAILABLE", "live inference container is not stably running")
    health = state.get("Health")
    if isinstance(health, dict) and health.get("Status") != "healthy":
        raise DeliveryError("INFERENCE_CONTAINER_UNHEALTHY", "live inference container health check is not healthy")
    environment = {}
    for entry in config.get("Env", []):
        if isinstance(entry, str) and "=" in entry:
            key, value = entry.split("=", 1)
            if key in {
                "WEATHER_INFERENCE_RUN_ID",
                "WEATHER_INFERENCE_TOPIC",
                "WEATHER_INFERENCE_EXECUTION_ORIGIN",
                "WEATHER_T2H_PROVIDER_MODEL",
                "WEATHER_T2H_MODEL_ID",
                "WEATHER_T2H_MODEL_SHA256",
                "WEATHER_T2H_FEATURE_SET_ID",
                "WEATHER_T2H_FEATURE_LIST_SHA256",
                "WEATHER_T2H_FORECAST_HORIZON_HOURS",
            }:
                environment[key] = value
    if environment != {
        "WEATHER_INFERENCE_RUN_ID": RUN_ID,
        "WEATHER_INFERENCE_TOPIC": EXPECTED_TOPIC,
        "WEATHER_INFERENCE_EXECUTION_ORIGIN": "LIVE_PROSPECTIVE",
        "WEATHER_T2H_PROVIDER_MODEL": "ecmwf_ifs",
        "WEATHER_T2H_MODEL_ID": EXPECTED_MODEL_ID,
        "WEATHER_T2H_MODEL_SHA256": MODEL_SHA256,
        "WEATHER_T2H_FEATURE_SET_ID": EXPECTED_FEATURE_SET_ID,
        "WEATHER_T2H_FEATURE_LIST_SHA256": FEATURE_LIST_SHA256,
        "WEATHER_T2H_FORECAST_HORIZON_HOURS": "2",
    }:
        raise DeliveryError("INFERENCE_RUN_IDENTITY_MISMATCH", "live inference container does not match the approved run contract")
    command = config.get("Cmd") or []
    if not isinstance(command, list) or not any("weather_streaming_inference.py" in str(part) for part in command):
        raise DeliveryError("INFERENCE_PROCESS_MISMATCH", "live container is not configured for the streaming inference job")
    if "stream" not in command:
        raise DeliveryError("INFERENCE_PROCESS_MISMATCH", "live container is not configured in stream mode")
    return {"container_id": container_ids[0], "status": state["Status"]}


def _verify_container_resources(
    repo_root: Path,
    env: Mapping[str, str],
    container_id: str,
    run: Callable[..., subprocess.CompletedProcess[str]],
) -> dict[str, float]:
    stats = run(
        ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}|{{.MemPerc}}", container_id],
        cwd=repo_root,
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if stats.returncode != 0:
        raise DeliveryError("INFERENCE_RESOURCE_STATE_UNKNOWN", "could not read inference container resource usage")
    try:
        cpu_text, memory_text = stats.stdout.strip().split("|", 1)
        cpu_percent = float(cpu_text.strip().rstrip("%"))
        memory_percent = float(memory_text.strip().rstrip("%"))
    except (ValueError, TypeError) as exc:
        raise DeliveryError("INFERENCE_RESOURCE_STATE_UNKNOWN", "inference container resource output is malformed") from exc
    if (
        not (0 <= cpu_percent < float("inf"))
        or not (0 <= memory_percent < float("inf"))
        or cpu_percent > MAX_INFERENCE_CONTAINER_CPU_PERCENT
        or memory_percent > MAX_INFERENCE_CONTAINER_MEMORY_PERCENT
    ):
        raise DeliveryError("INFERENCE_RESOURCE_PRESSURE", "inference container exceeds snapshot-export resource guard")
    return {"cpu_percent": cpu_percent, "memory_percent": memory_percent}


def _export_command() -> list[str]:
    return [
        "docker",
        "compose",
        "--profile",
        "t2h-live",
        "exec",
        "-T",
        INFERENCE_SERVICE,
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[1]",
        "--deploy-mode",
        "client",
        "--driver-memory",
        "2g",
        "--packages",
        "io.delta:delta-spark_2.13:4.0.0",
        "--conf",
        "spark.jars.ivy=/tmp/weather-spark-ivy",
        "--conf",
        "spark.sql.session.timeZone=UTC",
        "--conf",
        "spark.dynamicAllocation.enabled=false",
        "--conf",
        "spark.executor.instances=1",
        "--conf",
        "spark.cores.max=1",
        "--conf",
        "spark.sql.shuffle.partitions=2",
        "--conf",
        "spark.ui.enabled=false",
        "/opt/project/spark/jobs/live_weather_snapshot_export.py",
        "--run-id",
        RUN_ID,
        "--forecast-delta",
        f"/opt/project/data/streaming/t2h_v1_1/{RUN_ID}/forecasts",
        "--receipts",
        f"/opt/project/results/streaming-inference-t2h/{RUN_ID}/spark_live/forecast_persistence_receipts.jsonl",
        "--output-root",
        "/opt/project/results/dashboard-live-weather",
        "--only-if-newer",
    ]


def _verify_source_paths(
    repo_root: Path,
    env: Mapping[str, str],
    run: Callable[..., subprocess.CompletedProcess[str]],
) -> None:
    forecast_delta = f"/opt/project/data/streaming/t2h_v1_1/{RUN_ID}/forecasts"
    receipt = f"/opt/project/results/streaming-inference-t2h/{RUN_ID}/spark_live/forecast_persistence_receipts.jsonl"
    check = (
        "from pathlib import Path; import sys; "
        f"delta=Path({forecast_delta!r}); receipt=Path({receipt!r}); "
        "sys.exit(0 if delta.is_dir() and (delta/'_delta_log').is_dir() and receipt.is_file() else 1)"
    )
    result = run(
        [
            "docker",
            "compose",
            "--profile",
            "t2h-live",
            "exec",
            "-T",
            INFERENCE_SERVICE,
            "/usr/local/bin/python3.12",
            "-c",
            check,
        ],
        cwd=repo_root,
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if result.returncode != 0:
        raise DeliveryError("DELTA_OR_RECEIPT_UNAVAILABLE", "approved Delta table or persistence receipts are unavailable")


def _export_result(result: subprocess.CompletedProcess[str]) -> dict[str, Any]:
    for line in reversed(result.stdout.splitlines()):
        try:
            candidate = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(candidate, dict) and candidate.get("status") in {"PASS", "NO_CHANGE"}:
            return candidate
    raise DeliveryError("SPARK_EXPORT_FAILED", "Spark exporter did not return a recognized result")


def run_delivery(
    repo_root: str | Path,
    *,
    env: Mapping[str, str] | None = None,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    publish: Callable[..., Mapping[str, Any]] = publish_from_environment,
    publish_status: Callable[..., Mapping[str, Any]] | None = None,
    now: Callable[[], datetime] = _utc_now,
    timeout_seconds: int = 900,
    dry_run: bool = False,
) -> dict[str, Any]:
    root = Path(repo_root).resolve(strict=True)
    environ = dict(os.environ if env is None else env)
    started = now()
    execution_id = str(uuid.uuid4())
    ttl_seconds, ttl_configuration_valid = configured_ttls(environ)
    telemetry: dict[str, Any] = unknown_runtime_telemetry()
    result: dict[str, Any] = {
        "run_id": RUN_ID,
        "execution_id": execution_id,
        "started_at_utc": _iso_utc(started),
        "delta_version": None,
        "snapshot_id": None,
        "local_validation_status": "NOT_RUN",
        "resource_guard_status": "NOT_RUN",
        "upload_status": "NOT_RUN",
        "remote_verification_status": "NOT_RUN",
        "pointer_publication_status": "NOT_RUN",
        "duration_ms": None,
        "retry_count": 0,
        "error_category": None,
    }
    try:
        validate_azure_compose(root, environ, run)
        container = _inspect_container(root, environ, run)
        result["inference_container_status"] = container["status"]
        resources = _verify_container_resources(root, environ, container["container_id"], run)
        result["resource_guard_status"] = "PASS"
        result["inference_cpu_percent"] = resources["cpu_percent"]
        result["inference_memory_percent"] = resources["memory_percent"]
        _verify_source_paths(root, environ, run)
        if dry_run:
            result.update(
                {
                    "status": "DRY_RUN_PASS",
                    "local_validation_status": "SKIPPED",
                    "upload_status": "SKIPPED",
                    "remote_verification_status": "SKIPPED",
                    "pointer_publication_status": "SKIPPED",
                }
            )
            return result

        telemetry = collect_runtime_telemetry(
            str(root),
            environ,
            run,
            now(),
            producer_ttl_seconds=ttl_seconds["producer"],
            inference_ttl_seconds=ttl_seconds["inference"],
        )

        exported = run(
            _export_command(),
            cwd=root,
            env=dict(environ),
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
        if exported.returncode != 0:
            raise DeliveryError("SPARK_EXPORT_FAILED", "read-only local Spark exporter failed")
        export_result = _export_result(exported)
        if export_result["status"] == "PASS":
            result["local_validation_status"] = "PENDING"
            result["delta_version"] = export_result.get("delta_table_version")
            result["snapshot_id"] = export_result.get("snapshot_id")
        else:
            result["delta_version"] = export_result.get("delta_table_version")
            result["snapshot_id"] = export_result.get("snapshot_id")

        local_root = root / "results" / "dashboard-live-weather" / RUN_ID
        verified = verify_local_snapshot(local_root)
        if result["delta_version"] is not None and verified.delta_version != result["delta_version"]:
            raise DeliveryError("LOCAL_INTEGRITY_FAILURE", "verified local snapshot does not match Spark Delta version")
        if result["snapshot_id"] is not None and verified.snapshot_id != result["snapshot_id"]:
            raise DeliveryError("LOCAL_INTEGRITY_FAILURE", "verified local snapshot identity does not match Spark result")
        result["delta_version"] = verified.delta_version
        result["snapshot_id"] = verified.snapshot_id
        result["delta_observed_at_utc"] = _iso_utc(now())
        result["latest_source_timestamp_utc"] = verified.snapshot.get("latest_source_timestamp_utc")
        result["latest_source_retrieved_at_utc"] = verified.snapshot.get("latest_source_retrieved_at_utc")
        result["delta_commit_at_utc"] = verified.snapshot.get("delta_commit_at_utc")
        result["snapshot_exported_at_utc"] = verified.snapshot.get("snapshot_exported_at_utc")
        result["local_validation_status"] = "PASS"

        published = publish(local_root)
        for key in (
            "upload_status",
            "remote_verification_status",
            "pointer_publication_status",
            "retry_count",
        ):
            if key in published:
                result[key] = published[key]
        if published.get("pointer_publication_status") == "SKIPPED_NEWER_REMOTE":
            result["status"] = "FAIL"
            result["error_category"] = "REMOTE_POINTER_AHEAD"
            return result
        if published.get("pointer_publication_status") in {"PUBLISHED_VERIFIED", "ALREADY_CURRENT"}:
            pointer_confirmed_at = _iso_utc(now())
            result["published_delta_version"] = verified.delta_version
            result["pointer_confirmed_at_utc"] = pointer_confirmed_at
            if published.get("pointer_publication_status") == "PUBLISHED_VERIFIED":
                result["last_successful_delivery_at_utc"] = pointer_confirmed_at
        result["status"] = "PASS" if export_result["status"] == "PASS" else "NO_CHANGE"
        return result
    except DeliveryError as exc:
        result["status"] = "FAIL"
        result["error_category"] = exc.category
        if exc.category.startswith("INFERENCE_RESOURCE_"):
            result["resource_guard_status"] = "FAIL"
        return result
    except R2PublishError as exc:
        result["status"] = "FAIL"
        result["error_category"] = exc.category
        result["retry_count"] = exc.retry_count
        if exc.category in {"LOCAL_INTEGRITY_FAILURE", "LOCAL_POINTER_CHANGED"}:
            result["local_validation_status"] = "FAIL"
        elif exc.category.startswith("REMOTE_"):
            result["upload_status"] = "PASS"
            result["remote_verification_status"] = "FAIL"
        elif exc.category in {"SAME_VERSION_CONFLICT", "POINTER_CONTENTION"}:
            result["upload_status"] = "PASS"
            result["remote_verification_status"] = "PASS"
            result["pointer_publication_status"] = "FAIL"
        elif exc.category == "IMMUTABLE_OBJECT_CONFLICT":
            result["upload_status"] = "FAIL"
            result["remote_verification_status"] = "FAIL"
        elif exc.category in {
            "R2_UNAVAILABLE",
            "R2_REQUEST_FAILED",
            "R2_UNAUTHORIZED",
            "R2_TIMEOUT",
            "R2_CREDENTIALS_NOT_CONFIGURED",
            "R2_CONFIGURATION_INVALID",
        }:
            result["upload_status"] = "FAIL"
        return result
    except subprocess.TimeoutExpired:
        result["status"] = "FAIL"
        result["error_category"] = "SPARK_EXPORT_TIMEOUT"
        result["local_validation_status"] = "FAIL"
        return result
    except Exception:
        result["status"] = "FAIL"
        result["error_category"] = "UNEXPECTED_FAILURE"
        return result
    finally:
        finished = now()
        result["ended_at_utc"] = _iso_utc(finished)
        result["duration_ms"] = max(0, int((finished - started).total_seconds() * 1_000))
        if dry_run:
            result["status_document_status"] = "SKIPPED_DRY_RUN"
        else:
            try:
                status_document = build_status_document(
                    dict(result),
                    telemetry,
                    reported_at=finished,
                    ttl_seconds=ttl_seconds,
                    ttl_configuration_valid=ttl_configuration_valid,
                )
            except Exception:
                result["status_document_status"] = "UNAVAILABLE"
                result["status_document_error_category"] = "STATUS_DOCUMENT_BUILD_FAILED"
            else:
                writer = publish_status or publish_status_document
                try:
                    status_result = writer(status_document, env=environ)
                    result["status_document_status"] = status_result.get("status_document_status", "UNKNOWN")
                    result["status_document_retry_count"] = status_result.get("retry_count", 0)
                except R2PublishError as exc:
                    safe_categories = {
                        "STATUS_DOCUMENT_INVALID",
                        "STATUS_DOCUMENT_INTEGRITY_FAILURE",
                        "STATUS_DOCUMENT_CONTENTION",
                        "R2_UNAVAILABLE",
                        "R2_REQUEST_FAILED",
                        "R2_UNAUTHORIZED",
                        "R2_TIMEOUT",
                        "R2_CREDENTIALS_NOT_CONFIGURED",
                        "R2_CONFIGURATION_INVALID",
                        "R2_SDK_MISSING",
                    }
                    category = exc.category
                    result["status_document_status"] = "UNAVAILABLE"
                    result["status_document_error_category"] = (
                        category
                        if isinstance(category, str) and category in safe_categories
                        else "STATUS_PUBLISH_FAILED"
                    )
                except Exception:
                    result["status_document_status"] = "UNAVAILABLE"
                    result["status_document_error_category"] = "STATUS_PUBLISH_FAILED"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=DEFAULT_REPO_ROOT)
    parser.add_argument("--lock-path", type=Path, default=DEFAULT_LOCK_PATH)
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--dry-run", action="store_true", help="validate Compose and the active inference container only")
    args = parser.parse_args(argv)
    if args.timeout_seconds < 60 or args.timeout_seconds > 1_200:
        _emit({"status": "FAIL", "run_id": RUN_ID, "error_category": "INVALID_TIMEOUT"})
        return 2
    try:
        with exclusive_process_lock(args.lock_path):
            result = run_delivery(
                args.repo_root,
                timeout_seconds=args.timeout_seconds,
                dry_run=args.dry_run,
            )
    except DeliveryLockBusy:
        _emit({"status": "FAIL", "run_id": RUN_ID, "error_category": "LOCK_BUSY"})
        return 3
    except OSError:
        _emit({"status": "FAIL", "run_id": RUN_ID, "error_category": "LOCK_UNAVAILABLE"})
        return 2
    _emit(result)
    return 0 if result.get("status") in {"PASS", "NO_CHANGE", "DRY_RUN_PASS"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
