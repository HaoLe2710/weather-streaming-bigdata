from __future__ import annotations

from datetime import datetime, timezone
import json
import multiprocessing
from pathlib import Path
import subprocess
import time
from types import SimpleNamespace

import pytest

from ops.azure_t2h import live_weather_delivery as delivery
from ops.azure_t2h.live_weather_r2_publisher import RUN_ID


AZURE_ENV = {
    "WEATHER_AZURE_RUNTIME": "1",
    "COMPOSE_FILE": delivery.EXPECTED_COMPOSE_FILE,
}


def _active_container_json() -> str:
    return json.dumps(
        [
            {
                "State": {"Status": "running", "Running": True, "Restarting": False},
                "Config": {
                    "Env": [
                        f"WEATHER_INFERENCE_RUN_ID={RUN_ID}",
                        f"WEATHER_INFERENCE_TOPIC={delivery.EXPECTED_TOPIC}",
                        "WEATHER_INFERENCE_EXECUTION_ORIGIN=LIVE_PROSPECTIVE",
                        "WEATHER_T2H_PROVIDER_MODEL=ecmwf_ifs",
                        "WEATHER_T2H_MODEL_ID=WEATHER_XGBOOST_GLOBAL_T2H_V1_1",
                        "WEATHER_T2H_MODEL_SHA256=bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a",
                        "WEATHER_T2H_FEATURE_SET_ID=WEATHER_FORECAST_FE_T2H_V1_1",
                        "WEATHER_T2H_FEATURE_LIST_SHA256=20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2",
                        "WEATHER_T2H_FORECAST_HORIZON_HOURS=2",
                    ],
                    "Cmd": [
                        "--master",
                        "spark://spark-master:7077",
                        "/opt/project/spark/jobs/weather_streaming_inference.py",
                        "--mode",
                        "stream",
                    ],
                },
            }
        ]
    )


def _fake_compose_root(tmp_path: Path) -> Path:
    for name in delivery.EXPECTED_COMPOSE_FILE.split(":"):
        (tmp_path / name).write_text("services: {}\n", encoding="utf-8")
    return tmp_path


def _run_delivery_with_status_failure(
    tmp_path: Path,
    monkeypatch,
    forecast_status: str,
    status_writer,
) -> dict:
    root = _fake_compose_root(tmp_path)
    now = datetime(2026, 11, 29, 6, 0, tzinfo=timezone.utc)
    snapshot_id = "delta-v12-" + "a" * 20

    def fake_run(command, **_kwargs):
        if "config" in command or "logs" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "ps" in command:
            return subprocess.CompletedProcess(command, 0, "container-123\n", "")
        if command[:2] == ["docker", "inspect"]:
            return subprocess.CompletedProcess(command, 0, _active_container_json(), "")
        if "stats" in command:
            return subprocess.CompletedProcess(command, 0, "10.00%|20.00%\n", "")
        if "/usr/local/bin/python3.12" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "/opt/spark/bin/spark-submit" in command:
            payload = {"status": forecast_status}
            if forecast_status != "FAIL":
                payload.update({"delta_table_version": 12, "snapshot_id": snapshot_id})
            return subprocess.CompletedProcess(
                command,
                2 if forecast_status == "FAIL" else 0,
                json.dumps(payload),
                "export failed" if forecast_status == "FAIL" else "",
            )
        raise AssertionError(f"unexpected operational command: {command}")

    monkeypatch.setattr(
        delivery,
        "verify_local_snapshot",
        lambda _path: SimpleNamespace(
            delta_version=12,
            snapshot_id=snapshot_id,
            snapshot={
                "latest_source_timestamp_utc": "2026-11-29T05:00:00.000Z",
                "latest_source_retrieved_at_utc": "2026-11-29T05:01:00.000Z",
                "delta_commit_at_utc": "2026-11-29T05:00:00.000Z",
                "snapshot_exported_at_utc": "2026-11-29T05:10:00.000Z",
            },
        ),
    )

    def fake_publish(_path):
        if forecast_status == "PASS":
            return {
                "upload_status": "PASS",
                "remote_verification_status": "PASS",
                "pointer_publication_status": "PUBLISHED_VERIFIED",
                "retry_count": 0,
            }
        return {
            "upload_status": "SKIPPED",
            "remote_verification_status": "SKIPPED",
            "pointer_publication_status": "ALREADY_CURRENT",
            "retry_count": 0,
        }

    return delivery.run_delivery(
        root,
        env=AZURE_ENV,
        run=fake_run,
        publish=fake_publish,
        publish_status=status_writer,
        now=lambda: now,
    )


def _hold_lock(path: str, ready: multiprocessing.synchronize.Event, release: multiprocessing.synchronize.Event):
    with delivery.exclusive_process_lock(path):
        ready.set()
        release.wait(30)


def test_azure_compose_validation_requires_all_three_exact_overlays(tmp_path: Path) -> None:
    root = _fake_compose_root(tmp_path)
    calls: list[list[str]] = []

    def fake_run(command, **_kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, "", "")

    delivery.validate_azure_compose(root, AZURE_ENV, fake_run)
    assert calls == [["docker", "compose", "--profile", "t2h-live", "config", "--quiet"]]

    calls.clear()
    with pytest.raises(delivery.DeliveryError) as wrong:
        delivery.validate_azure_compose(root, {**AZURE_ENV, "COMPOSE_FILE": "docker-compose.yml"}, fake_run)
    assert wrong.value.category == "COMPOSE_CONFIGURATION_INVALID"
    assert calls == []

    (root / "compose.azure.resources.yaml").unlink()
    with pytest.raises(delivery.DeliveryError) as missing:
        delivery.validate_azure_compose(root, AZURE_ENV, fake_run)
    assert missing.value.category == "COMPOSE_CONFIGURATION_MISSING"
    assert calls == []


def test_export_command_uses_local_one_core_and_never_standalone_master() -> None:
    command = delivery._export_command()
    assert "local[1]" in command
    assert "--driver-memory" in command and "2g" in command
    assert "--only-if-newer" in command
    assert not any(str(part).startswith("spark://") for part in command)
    assert command[command.index("--run-id") + 1] == RUN_ID


def test_no_delta_change_verifies_current_snapshot_and_retries_remote_convergence(tmp_path: Path, monkeypatch):
    root = _fake_compose_root(tmp_path)
    calls: list[list[str]] = []
    publish_calls: list[Path] = []
    now = datetime(2026, 11, 29, 6, 0, tzinfo=timezone.utc)

    def fake_run(command, **_kwargs):
        calls.append(command)
        if command[:3] == ["docker", "compose", "--profile"] and "config" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "ps" in command:
            return subprocess.CompletedProcess(command, 0, "container-123\n", "")
        if command[:2] == ["docker", "inspect"]:
            return subprocess.CompletedProcess(command, 0, _active_container_json(), "")
        if "stats" in command:
            return subprocess.CompletedProcess(command, 0, "10.00%|20.00%\n", "")
        if "/usr/local/bin/python3.12" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "/opt/spark/bin/spark-submit" in command:
            return subprocess.CompletedProcess(
                command,
                0,
                json.dumps({"status": "NO_CHANGE", "delta_table_version": 12, "snapshot_id": "delta-v12-" + "a" * 20}),
                "",
            )
        raise AssertionError(f"unexpected operational command: {command}")

    monkeypatch.setattr(
        delivery,
        "verify_local_snapshot",
        lambda _path: SimpleNamespace(
            delta_version=12,
            snapshot_id="delta-v12-" + "a" * 20,
            snapshot={
                "latest_source_timestamp_utc": "2026-11-29T05:00:00.000Z",
                "latest_source_retrieved_at_utc": "2026-11-29T05:01:00.000Z",
                "delta_commit_at_utc": "2026-11-29T05:00:00.000Z",
                "snapshot_exported_at_utc": "2026-11-29T05:10:00.000Z",
            },
        ),
    )

    def fake_publish(path):
        publish_calls.append(path)
        return {
            "upload_status": "SKIPPED",
            "remote_verification_status": "SKIPPED",
            "pointer_publication_status": "ALREADY_CURRENT",
            "retry_count": 0,
        }

    status_documents = []

    def fake_publish_status(document, *, env):
        status_documents.append(document)
        assert env == AZURE_ENV
        return {"status_document_status": "PUBLISHED_VERIFIED", "retry_count": 0}

    result = delivery.run_delivery(
        root,
        env=AZURE_ENV,
        run=fake_run,
        publish=fake_publish,
        publish_status=fake_publish_status,
        now=lambda: now,
    )

    assert result["status"] == "NO_CHANGE"
    assert result["local_validation_status"] == "PASS"
    assert result["pointer_publication_status"] == "ALREADY_CURRENT"
    assert len(publish_calls) == 1
    assert len(status_documents) == 1
    assert status_documents[0]["execution_status"] == "NO_CHANGE"
    assert status_documents[0]["delivery"]["pointer_status"] == "ALREADY_CURRENT"
    assert result["status_document_status"] == "PUBLISHED_VERIFIED"
    assert any("--only-if-newer" in command for command in calls)
    assert not any(any(part in command for part in ("up", "restart", "start", "stop")) for command in calls)


def test_exporter_failure_never_calls_r2_publisher(tmp_path: Path, monkeypatch):
    root = _fake_compose_root(tmp_path)
    calls: list[list[str]] = []

    def fake_run(command, **_kwargs):
        calls.append(command)
        if "config" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "ps" in command:
            return subprocess.CompletedProcess(command, 0, "container-123\n", "")
        if "inspect" in command:
            return subprocess.CompletedProcess(command, 0, _active_container_json(), "")
        if "stats" in command:
            return subprocess.CompletedProcess(command, 0, "10.00%|20.00%\n", "")
        if "/usr/local/bin/python3.12" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        return subprocess.CompletedProcess(command, 2, "", "spark failed")

    def forbidden_publish(_path):
        pytest.fail("R2 publisher must not run after exporter failure")

    result = delivery.run_delivery(root, env=AZURE_ENV, run=fake_run, publish=forbidden_publish)
    assert result["status"] == "FAIL"
    assert result["error_category"] == "SPARK_EXPORT_FAILED"
    assert result["local_validation_status"] == "NOT_RUN"
    assert len(calls) == 8


def test_status_document_builder_exception_does_not_override_forecast_success(tmp_path: Path, monkeypatch):
    def fail_builder(delivery_result, *_args, **_kwargs):
        delivery_result["status"] = "FAIL"
        delivery_result["error_category"] = "secret=mutated-forecast-result"
        raise RuntimeError("secret=raw-builder-detail")

    def forbidden_status_publish(*_args, **_kwargs):
        pytest.fail("status publisher must not run when document construction fails")

    monkeypatch.setattr(delivery, "build_status_document", fail_builder)
    result = _run_delivery_with_status_failure(
        tmp_path,
        monkeypatch,
        "PASS",
        forbidden_status_publish,
    )

    assert result["status"] == "PASS"
    assert result["error_category"] is None
    assert result["status_document_status"] == "UNAVAILABLE"
    assert result["status_document_error_category"] == "STATUS_DOCUMENT_BUILD_FAILED"
    assert "raw-builder-detail" not in json.dumps(result)
    assert "mutated-forecast-result" not in json.dumps(result)


def test_status_publisher_exception_does_not_override_no_change(tmp_path: Path, monkeypatch):
    def fail_publisher(*_args, **_kwargs):
        raise RuntimeError("token=raw-publisher-detail")

    result = _run_delivery_with_status_failure(tmp_path, monkeypatch, "NO_CHANGE", fail_publisher)

    assert result["status"] == "NO_CHANGE"
    assert result["error_category"] is None
    assert result["status_document_status"] == "UNAVAILABLE"
    assert result["status_document_error_category"] == "STATUS_PUBLISH_FAILED"
    assert "raw-publisher-detail" not in json.dumps(result)


@pytest.mark.parametrize("forecast_status", ["PASS", "NO_CHANGE", "FAIL"])
def test_status_failure_preserves_forecast_outcome_and_sanitizes_error_category(
    tmp_path: Path,
    monkeypatch,
    forecast_status: str,
):
    def fail_publisher(*_args, **_kwargs):
        raise delivery.R2PublishError("secret=raw-category", "secret=raw-message")

    result = _run_delivery_with_status_failure(tmp_path, monkeypatch, forecast_status, fail_publisher)

    assert result["status"] == forecast_status
    assert result["status_document_status"] == "UNAVAILABLE"
    assert result["status_document_error_category"] == "STATUS_PUBLISH_FAILED"
    assert "raw-category" not in json.dumps(result)
    assert "raw-message" not in json.dumps(result)
    if forecast_status == "FAIL":
        assert result["error_category"] == "SPARK_EXPORT_FAILED"
    else:
        assert result["error_category"] is None


def test_compose_and_inference_identity_fail_closed_before_export(tmp_path: Path):
    root = _fake_compose_root(tmp_path)
    calls: list[list[str]] = []

    def fake_run(command, **_kwargs):
        calls.append(command)
        if "config" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "ps" in command:
            return subprocess.CompletedProcess(command, 0, "container-123\n", "")
        if "inspect" in command:
            payload = json.loads(_active_container_json())
            payload[0]["Config"]["Env"][0] = "WEATHER_INFERENCE_RUN_ID=other-run"
            return subprocess.CompletedProcess(command, 0, json.dumps(payload), "")
        raise AssertionError("export/source commands must not run after identity mismatch")

    result = delivery.run_delivery(root, env=AZURE_ENV, run=fake_run)
    assert result["error_category"] == "INFERENCE_RUN_IDENTITY_MISMATCH"
    assert len(calls) == 3


def test_resource_pressure_skips_export_and_remote_publication(tmp_path: Path):
    root = _fake_compose_root(tmp_path)
    calls: list[list[str]] = []

    def fake_run(command, **_kwargs):
        calls.append(command)
        if "config" in command:
            return subprocess.CompletedProcess(command, 0, "", "")
        if "ps" in command:
            return subprocess.CompletedProcess(command, 0, "container-123\n", "")
        if "inspect" in command:
            return subprocess.CompletedProcess(command, 0, _active_container_json(), "")
        if "stats" in command:
            return subprocess.CompletedProcess(command, 0, "95.00%|81.00%\n", "")
        raise AssertionError("source check and exporter must not run under resource pressure")

    result = delivery.run_delivery(root, env=AZURE_ENV, run=fake_run)
    assert result["status"] == "FAIL"
    assert result["error_category"] == "INFERENCE_RESOURCE_PRESSURE"
    assert result["resource_guard_status"] == "FAIL"
    assert len(calls) == 4


def test_exclusive_lock_rejects_concurrent_attempt_and_releases_after_exception(tmp_path: Path):
    lock = tmp_path / "delivery.lock"
    ready = multiprocessing.Event()
    release = multiprocessing.Event()
    process = multiprocessing.Process(target=_hold_lock, args=(str(lock), ready, release))
    process.start()
    try:
        assert ready.wait(10)
        with pytest.raises(delivery.DeliveryLockBusy):
            with delivery.exclusive_process_lock(lock):
                pytest.fail("second process acquired an occupied lock")
    finally:
        release.set()
        process.join(10)
        if process.is_alive():
            process.terminate()
            process.join(5)
    assert process.exitcode == 0
    with pytest.raises(RuntimeError, match="controlled exit"):
        with delivery.exclusive_process_lock(lock):
            raise RuntimeError("controlled exit")
    with delivery.exclusive_process_lock(lock):
        pass


def test_kernel_releases_lock_after_holder_process_is_killed(tmp_path: Path):
    lock = tmp_path / "delivery.lock"
    ready = multiprocessing.Event()
    release = multiprocessing.Event()
    process = multiprocessing.Process(target=_hold_lock, args=(str(lock), ready, release))
    process.start()
    assert ready.wait(10)
    process.terminate()
    process.join(10)
    assert not process.is_alive()
    with delivery.exclusive_process_lock(lock):
        pass


def test_process_lock_is_nonblocking_and_does_not_wait_for_first_attempt(tmp_path: Path):
    lock = tmp_path / "delivery.lock"
    started = time.monotonic()
    with delivery.exclusive_process_lock(lock):
        with pytest.raises(delivery.DeliveryLockBusy):
            with delivery.exclusive_process_lock(lock):
                pass
    assert time.monotonic() - started < 1
