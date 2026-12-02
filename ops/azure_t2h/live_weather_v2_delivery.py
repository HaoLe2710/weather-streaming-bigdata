"""Bounded, isolated Delta-to-R2 delivery for the live dashboard V2 snapshot."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Mapping
import uuid


RUN_ID = "20261128T184335Z-dashboard-live-t2h"
INFERENCE_CONTAINER = "weather-streaming-bigdata-streaming-inference-t2h-live-1"
DELTA_RELATIVE_PATH = f"streaming/t2h_v1_1/{RUN_ID}/forecasts"
RECEIPTS_RELATIVE_PATH = f"streaming-inference-t2h/{RUN_ID}/spark_live/forecast_persistence_receipts.jsonl"
DELTA_CONTAINER_PATH = f"/opt/project/data/{DELTA_RELATIVE_PATH}"
RECEIPTS_CONTAINER_PATH = f"/opt/project/results/{RECEIPTS_RELATIVE_PATH}"
CONTAINER_RESULTS_PATH = "/opt/project/results"
CONTAINER_OUTPUT_ROOT = "/opt/project/results/dashboard-live-weather-v2-prep"
CONTAINER_PREP_ROOT = "/opt/weatherstream-v2-prep"
CONTAINER_DELTA_PYTHON_WHEEL = f"{CONTAINER_PREP_ROOT}/dependencies/delta_spark-4.0.0-py3-none-any.whl"
CONTAINER_EXPORTER = f"{CONTAINER_PREP_ROOT}/spark/jobs/live_weather_snapshot_v2_export.py"
CONTAINER_CATALOG = f"{CONTAINER_PREP_ROOT}/dashboard/public/maps/vietnam-province-crosswalk-63.json"
DELTA_LOG_PATTERN = re.compile(r"^(?P<version>[0-9]{20})\.json$")
SNAPSHOT_ID_PATTERN = re.compile(r"^delta-v(?P<version>[0-9]+)-[a-f0-9]{20}$")
IMAGE_ID_PATTERN = re.compile(r"^sha256:[a-f0-9]{64}$")
DOCKER_VOLUME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
SAFE_CATEGORY_PATTERN = re.compile(r"^[A-Z][A-Z0-9_]{0,79}$")
TRANSIENT_PUBLISH_CATEGORIES = {"R2_UNAVAILABLE", "R2_TIMEOUT", "R2_THROTTLED"}


class V2DeliveryError(RuntimeError):
    def __init__(self, category: str) -> None:
        safe = category if SAFE_CATEGORY_PATTERN.fullmatch(category) else "V2_DELIVERY_FAILED"
        super().__init__(safe)
        self.category = safe


class V2DeliveryLockBusy(V2DeliveryError):
    def __init__(self) -> None:
        super().__init__("LOCK_BUSY")


@contextmanager
def exclusive_delivery_lock(path: str | Path) -> Iterator[None]:
    """Use the same non-blocking kernel lock path as V1; the OS releases it on exit."""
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
                raise V2DeliveryLockBusy() from exc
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
                raise V2DeliveryLockBusy() from exc
            try:
                yield
            finally:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    finally:
        stream.close()


@dataclass(frozen=True)
class V2DeliveryConfig:
    lock_path: Path
    prep_root: Path
    results_root: Path
    output_root: Path
    data_volume: str
    image_id: str
    spark_home: str = "/opt/spark"
    inference_container: str = INFERENCE_CONTAINER
    docker: str = "docker"
    timeout_seconds: int = 900
    export_memory: str = "2048m"
    export_cpus: str = "1.0"
    publish_attempts: int = 2
    publish_backoff_seconds: float = 5.0

    @classmethod
    def from_environment(cls, env: Mapping[str, str] | None = None) -> V2DeliveryConfig:
        source = os.environ if env is None else env
        return cls(
            lock_path=Path(source.get("WEATHER_V2_LOCK_PATH", "/run/lock/weather-live-snapshot-delivery.lock")),
            prep_root=Path(source.get("WEATHER_V2_PREP_ROOT", f"/opt/weather-streaming/weatherstream-v2-prep/{RUN_ID}")),
            results_root=Path(source.get("WEATHER_V2_RESULTS_ROOT", "/opt/weather-streaming/weather-streaming-bigdata/results")),
            output_root=Path(source.get("WEATHER_V2_OUTPUT_ROOT", "/opt/weather-streaming/weather-streaming-bigdata/results/dashboard-live-weather-v2-prep")),
            data_volume=source.get("WEATHER_V2_DATA_VOLUME", "weather-streaming-bigdata_weather-data"),
            image_id=source.get("WEATHER_V2_SPARK_IMAGE_ID", ""),
            spark_home=source.get("WEATHER_V2_SPARK_HOME", "/opt/spark"),
            inference_container=source.get("WEATHER_V2_INFERENCE_CONTAINER", INFERENCE_CONTAINER),
            docker=source.get("WEATHER_V2_DOCKER", "docker"),
            timeout_seconds=_bounded_int(source.get("WEATHER_V2_TIMEOUT_SECONDS", "900"), 60, 900),
        )


def _bounded_int(value: str, minimum: int, maximum: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return maximum
    return min(max(number, minimum), maximum)


def _validate_config(config: V2DeliveryConfig) -> None:
    if not IMAGE_ID_PATTERN.fullmatch(config.image_id):
        raise V2DeliveryError("SPARK_IMAGE_ID_INVALID")
    if not DOCKER_VOLUME_PATTERN.fullmatch(config.data_volume):
        raise V2DeliveryError("DELTA_VOLUME_INVALID")
    if not config.spark_home.startswith("/") or "\x00" in config.spark_home:
        raise V2DeliveryError("SPARK_HOME_INVALID")
    if config.timeout_seconds < 1 or config.timeout_seconds > 900:
        raise V2DeliveryError("EXPORT_TIMEOUT_INVALID")
    if config.publish_attempts < 1 or config.publish_attempts > 2:
        raise V2DeliveryError("PUBLISH_RETRY_LIMIT_INVALID")
    if config.prep_root.is_symlink() or not config.prep_root.is_dir():
        raise V2DeliveryError("PREP_ROOT_UNAVAILABLE")
    if config.results_root.is_symlink() or not config.results_root.is_dir():
        raise V2DeliveryError("RESULTS_ROOT_UNAVAILABLE")
    if config.output_root.is_symlink() or not config.output_root.is_dir():
        raise V2DeliveryError("V2_OUTPUT_ROOT_UNAVAILABLE")
    if config.output_root.parent.resolve() != config.results_root.resolve():
        raise V2DeliveryError("V2_OUTPUT_ROOT_NOT_ISOLATED")
    if config.output_root.name != "dashboard-live-weather-v2-prep":
        raise V2DeliveryError("V2_OUTPUT_ROOT_NOT_ISOLATED")


def _run(command: list[str], *, timeout: int, runner: Callable[..., Any]) -> Any:
    try:
        return runner(command, capture_output=True, text=True, timeout=timeout, check=False)
    except subprocess.TimeoutExpired as exc:
        raise V2DeliveryError("DOCKER_COMMAND_TIMEOUT") from exc
    except OSError as exc:
        raise V2DeliveryError("DOCKER_COMMAND_UNAVAILABLE") from exc


def _verify_image(config: V2DeliveryConfig, runner: Callable[..., Any]) -> None:
    result = _run(
        [config.docker, "inspect", "--format", "{{.Image}}", config.inference_container],
        timeout=15,
        runner=runner,
    )
    if result.returncode != 0:
        raise V2DeliveryError("INFERENCE_IMAGE_UNAVAILABLE")
    if result.stdout.strip() != config.image_id:
        raise V2DeliveryError("INFERENCE_IMAGE_CHANGED")


def _head_check_command(config: V2DeliveryConfig) -> list[str]:
    script = (
        "set -eu; "
        f"ls -1 {DELTA_CONTAINER_PATH}/_delta_log 2>/dev/null "
        "| grep -E '^[0-9]{20}\\.json$' | sort | tail -n 1"
    )
    return [
        config.docker,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        "weather-live-snapshot-v2-headcheck",
        "--network",
        "none",
        "--cpus",
        "0.10",
        "--memory",
        "64m",
        "--memory-swap",
        "64m",
        "--pids-limit",
        "16",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,nosuid,nodev,size=8m",
        "--mount",
        f"type=volume,source={config.data_volume},target=/opt/project/data,readonly",
        "--entrypoint",
        "/bin/sh",
        config.image_id,
        "-c",
        script,
    ]


def read_delta_head_version(
    config: V2DeliveryConfig,
    *,
    runner: Callable[..., Any] = subprocess.run,
) -> int:
    _validate_config(config)
    _verify_image(config, runner)
    result = _run(_head_check_command(config), timeout=30, runner=runner)
    if result.returncode != 0:
        raise V2DeliveryError("DELTA_HEAD_UNAVAILABLE")
    candidate = next((line.strip() for line in reversed(result.stdout.splitlines()) if line.strip()), "")
    match = DELTA_LOG_PATTERN.fullmatch(candidate)
    if not match:
        raise V2DeliveryError("DELTA_HEAD_INVALID")
    return int(match.group("version"))


def _export_command(config: V2DeliveryConfig) -> list[str]:
    jars = (
        f"{CONTAINER_PREP_ROOT}/dependencies/delta-spark_2.13-4.0.0.jar,"
        f"{CONTAINER_PREP_ROOT}/dependencies/delta-storage-4.0.0.jar"
    )
    return [
        config.docker,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        "weather-live-snapshot-v2-export",
        "--label",
        "weatherstream.role=live-weather-v2-export",
        "--label",
        f"weatherstream.run_id={RUN_ID}",
        "--network",
        "none",
        "--hostname",
        "localhost",
        "--cpus",
        config.export_cpus,
        "--memory",
        config.export_memory,
        "--memory-swap",
        config.export_memory,
        "--pids-limit",
        "384",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,nosuid,nodev,exec,size=512m",
        "--env",
        f"PYTHONPATH={CONTAINER_PREP_ROOT}:{CONTAINER_DELTA_PYTHON_WHEEL}",
        "--env",
        "SPARK_LOCAL_HOSTNAME=localhost",
        "--env",
        "SPARK_LOCAL_IP=127.0.0.1",
        "--mount",
        f"type=volume,source={config.data_volume},target=/opt/project/data,readonly",
        "--mount",
        f"type=bind,source={config.results_root.resolve()},target={CONTAINER_RESULTS_PATH},readonly",
        "--mount",
        f"type=bind,source={config.output_root.resolve()},target={CONTAINER_OUTPUT_ROOT}",
        "--mount",
        f"type=bind,source={config.prep_root.resolve()},target={CONTAINER_PREP_ROOT},readonly",
        "--entrypoint",
        f"{config.spark_home}/bin/spark-submit",
        config.image_id,
        "--master",
        "local[1]",
        "--jars",
        jars,
        "--conf",
        "spark.cores.max=1",
        "--conf",
        "spark.executor.cores=1",
        "--conf",
        "spark.executor.memory=512m",
        "--driver-memory",
        "1280m",
        "--conf",
        "spark.sql.shuffle.partitions=1",
        "--conf",
        "spark.sql.sources.parallelPartitionDiscovery.parallelism=4",
        "--conf",
        "spark.default.parallelism=1",
        "--conf",
        "spark.local.dir=/tmp",
        CONTAINER_EXPORTER,
        "--run-id",
        RUN_ID,
        "--forecast-delta",
        DELTA_CONTAINER_PATH,
        "--receipts",
        RECEIPTS_CONTAINER_PATH,
        "--output-root",
        CONTAINER_OUTPUT_ROOT,
        "--location-catalog",
        CONTAINER_CATALOG,
    ]


def build_export_command(config: V2DeliveryConfig) -> list[str]:
    """Expose the exact isolated command for unit tests and deployment review."""
    _validate_config(config)
    return _export_command(config)


def _last_json_object(text: str) -> dict[str, Any] | None:
    for line in reversed(text.splitlines()):
        candidate = line.strip()
        if not candidate.startswith("{"):
            continue
        try:
            payload = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            return payload
    return None


def run_export_job(
    config: V2DeliveryConfig,
    *,
    runner: Callable[..., Any] = subprocess.run,
) -> dict[str, Any]:
    _validate_config(config)
    _verify_image(config, runner)
    result = _run(_export_command(config), timeout=config.timeout_seconds, runner=runner)
    payload = _last_json_object(result.stdout) or _last_json_object(result.stderr)
    if result.returncode != 0:
        category = payload.get("error_category") if payload else None
        raise V2DeliveryError(category if isinstance(category, str) else "SPARK_EXPORT_FAILED")
    if payload is None or not isinstance(payload.get("status"), str):
        raise V2DeliveryError("SPARK_EXPORT_RESULT_MISSING")
    return payload


def _state_path(config: V2DeliveryConfig) -> Path:
    return config.output_root / RUN_ID / "v2" / "index_state.json"


def _pending_path(config: V2DeliveryConfig) -> Path:
    return config.output_root / RUN_ID / "v2" / "pending.json"


def _read_state(config: V2DeliveryConfig) -> dict[str, Any] | None:
    path = _state_path(config)
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 2_000_000:
        raise V2DeliveryError("V2_INDEX_STATE_INVALID")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise V2DeliveryError("V2_INDEX_STATE_INVALID") from exc
    if (
        not isinstance(value, dict)
        or value.get("schema_version") != "weather-live-v2-index-state/v1"
        or value.get("run_id") != RUN_ID
        or not isinstance(value.get("delta_table_version"), int)
        or isinstance(value.get("delta_table_version"), bool)
        or not isinstance(value.get("snapshot_id"), str)
        or not SNAPSHOT_ID_PATTERN.fullmatch(value["snapshot_id"])
    ):
        raise V2DeliveryError("V2_INDEX_STATE_INVALID")
    return value


def _bundle_for_snapshot(config: V2DeliveryConfig, snapshot_id: str) -> Path:
    if not SNAPSHOT_ID_PATTERN.fullmatch(snapshot_id):
        raise V2DeliveryError("V2_PENDING_STATE_INVALID")
    version = int(SNAPSHOT_ID_PATTERN.fullmatch(snapshot_id).group("version"))
    candidate = config.output_root / RUN_ID / "v2" / "snapshots" / snapshot_id / "publish_bundle.json"
    expected_parent = (config.output_root / RUN_ID / "v2" / "snapshots").resolve()
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(expected_parent)
    except (OSError, ValueError) as exc:
        raise V2DeliveryError("V2_PUBLISH_BUNDLE_UNAVAILABLE") from exc
    if candidate.is_symlink() or not resolved.is_file() or resolved.stat().st_size > 2_000_000:
        raise V2DeliveryError("V2_PUBLISH_BUNDLE_UNAVAILABLE")
    try:
        bundle = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise V2DeliveryError("V2_PUBLISH_BUNDLE_INVALID") from exc
    if (
        not isinstance(bundle, dict)
        or bundle.get("run_id") != RUN_ID
        or bundle.get("snapshot_id") != snapshot_id
        or bundle.get("delta_table_version") != version
    ):
        raise V2DeliveryError("V2_PUBLISH_BUNDLE_INVALID")
    return resolved


def _pending_bundle(config: V2DeliveryConfig) -> Path | None:
    path = _pending_path(config)
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 8_192:
        raise V2DeliveryError("V2_PENDING_STATE_INVALID")
    try:
        pending = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise V2DeliveryError("V2_PENDING_STATE_INVALID") from exc
    if (
        not isinstance(pending, dict)
        or pending.get("schema_version") != "weather-live-v2-pending/v1"
        or pending.get("run_id") != RUN_ID
        or pending.get("published_at_utc") is not None
    ):
        return None
    return _bundle_for_snapshot(config, str(pending.get("snapshot_id", "")))


def _publisher_from_environment(bundle_path: Path, env: Mapping[str, str]) -> dict[str, Any]:
    from ops.azure_t2h.live_weather_v2_publisher import publish_v2_bundle

    bucket = env.get("WEATHER_LIVE_R2_BUCKET", "")
    endpoint = env.get("WEATHER_LIVE_R2_ENDPOINT", "")
    access_key_id = env.get("WEATHER_LIVE_R2_ACCESS_KEY_ID", "")
    secret_access_key = env.get("WEATHER_LIVE_R2_SECRET_ACCESS_KEY", "")
    if not all((bucket, endpoint, access_key_id, secret_access_key)):
        raise V2DeliveryError("R2_CREDENTIALS_NOT_CONFIGURED")
    try:
        return publish_v2_bundle(
            bundle_path,
            bucket=bucket,
            endpoint=endpoint,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
        )
    except Exception as exc:
        category = getattr(exc, "category", "V2_PUBLISH_FAILED")
        raise V2DeliveryError(category if isinstance(category, str) else "V2_PUBLISH_FAILED") from exc


def _publish_with_retry(
    bundle_path: Path,
    env: Mapping[str, str],
    *,
    publisher: Callable[[Path, Mapping[str, str]], dict[str, Any]],
    attempts: int,
    backoff_seconds: float,
    sleeper: Callable[[float], None],
) -> dict[str, Any]:
    for attempt in range(1, attempts + 1):
        try:
            return publisher(bundle_path, env)
        except V2DeliveryError as exc:
            if exc.category not in TRANSIENT_PUBLISH_CATEGORIES or attempt >= attempts:
                raise
            sleeper(backoff_seconds)
    raise V2DeliveryError("V2_PUBLISH_FAILED")


def _safe_result(payload: Mapping[str, Any], fallback_status: str) -> dict[str, Any]:
    raw_status = payload.get("status")
    allowed_statuses = {"NO_CHANGE", "PUBLISHED_VERIFIED", "PENDING_PUBLICATION", "SKIPPED_LOCK_BUSY"}
    status = raw_status if isinstance(raw_status, str) and raw_status in allowed_statuses else fallback_status
    result: dict[str, Any] = {"status": status}
    for name in ("snapshot_id", "delta_table_version", "historical_record_count", "timeline_page_count", "retry_count"):
        value = payload.get(name)
        if isinstance(value, (str, int)) and not isinstance(value, bool):
            result[name] = value
    return result


def run_v2_delivery(
    config: V2DeliveryConfig,
    *,
    environ: Mapping[str, str] | None = None,
    lock_factory: Callable[[str | Path], Any] = exclusive_delivery_lock,
    head_reader: Callable[[V2DeliveryConfig], int] = read_delta_head_version,
    export_runner: Callable[[V2DeliveryConfig], dict[str, Any]] = run_export_job,
    publisher: Callable[[Path, Mapping[str, str]], dict[str, Any]] = _publisher_from_environment,
    emit: Callable[[Mapping[str, Any]], None] | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    env = os.environ if environ is None else environ
    _validate_config(config)
    output = emit or _emit_json
    try:
        with lock_factory(config.lock_path):
            pending = _pending_bundle(config)
            if pending is not None:
                result = _publish_with_retry(
                    pending,
                    env,
                    publisher=publisher,
                    attempts=config.publish_attempts,
                    backoff_seconds=config.publish_backoff_seconds,
                    sleeper=sleeper,
                )
                if result.get("status") not in {"PUBLISHED_VERIFIED", "NO_CHANGE"}:
                    raise V2DeliveryError("V2_PUBLISH_STATUS_INVALID")
                safe = _safe_result(result, "PUBLISHED_VERIFIED")
                output(safe)
                return safe

            head_version = head_reader(config)
            if head_version < 0:
                raise V2DeliveryError("DELTA_HEAD_INVALID")
            state = _read_state(config)
            if state is not None:
                current_version = int(state["delta_table_version"])
                if head_version < current_version:
                    raise V2DeliveryError("DELTA_VERSION_ROLLBACK")
                if head_version == current_version:
                    safe = {"status": "NO_CHANGE", "delta_table_version": head_version, "snapshot_id": state["snapshot_id"]}
                    output(safe)
                    return safe

            exported = export_runner(config)
            status = exported.get("status")
            if status == "NO_CHANGE":
                safe = _safe_result(exported, "NO_CHANGE")
                output(safe)
                return safe
            if status == "PENDING_PUBLICATION":
                bundle_path = _pending_bundle(config)
                if bundle_path is None:
                    raise V2DeliveryError("V2_PENDING_STATE_INVALID")
            elif status == "READY_TO_PUBLISH":
                bundle_path = _bundle_for_snapshot(config, str(exported.get("snapshot_id", "")))
            else:
                raise V2DeliveryError("SPARK_EXPORT_STATUS_INVALID")

            published = _publish_with_retry(
                bundle_path,
                env,
                publisher=publisher,
                attempts=config.publish_attempts,
                backoff_seconds=config.publish_backoff_seconds,
                sleeper=sleeper,
            )
            if published.get("status") not in {"PUBLISHED_VERIFIED", "NO_CHANGE"}:
                raise V2DeliveryError("V2_PUBLISH_STATUS_INVALID")
            safe = _safe_result(published, "PUBLISHED_VERIFIED")
            output(safe)
            return safe
    except V2DeliveryLockBusy:
        safe = {"status": "SKIPPED_LOCK_BUSY", "run_id": RUN_ID}
        output(safe)
        return safe


def _emit_json(payload: Mapping[str, Any]) -> None:
    print(json.dumps(payload, sort_keys=True, separators=(",", ":")), flush=True)


def main(argv: list[str] | None = None) -> int:
    del argv
    try:
        config = V2DeliveryConfig.from_environment()
        run_v2_delivery(config)
        return 0
    except V2DeliveryError as exc:
        _emit_json({"status": "FAIL", "error_category": exc.category, "run_id": RUN_ID})
        return 2
    except Exception as exc:  # error type only; never forward exception text or runtime values
        category = type(exc).__name__
        safe_category = category if SAFE_CATEGORY_PATTERN.fullmatch(category.upper()) else "V2_DELIVERY_FAILED"
        _emit_json({"status": "FAIL", "error_category": safe_category.upper(), "run_id": RUN_ID})
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
