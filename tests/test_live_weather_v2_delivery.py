from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from ops.azure_t2h.live_weather_v2_delivery import (
    CONTAINER_OUTPUT_ROOT,
    CONTAINER_RESULTS_PATH,
    RUN_ID,
    V2DeliveryConfig,
    V2DeliveryError,
    V2DeliveryLockBusy,
    _export_command,
    exclusive_delivery_lock,
    read_delta_head_version,
    run_v2_delivery,
)


SNAPSHOT_ID = "delta-v96-0123456789abcdef0123"


def _config(tmp_path: Path) -> V2DeliveryConfig:
    prep = tmp_path / "prep"
    results = tmp_path / "results"
    output = results / "dashboard-live-weather-v2-prep"
    prep.mkdir()
    output.mkdir(parents=True)
    return V2DeliveryConfig(
        lock_path=tmp_path / "shared.lock",
        prep_root=prep,
        results_root=results,
        output_root=output,
        data_volume="weather-data-volume",
        image_id=f"sha256:{'a' * 64}",
    )


def _write_bundle(config: V2DeliveryConfig, snapshot_id: str = SNAPSHOT_ID) -> Path:
    bundle_path = (
        config.output_root
        / RUN_ID
        / "v2"
        / "snapshots"
        / snapshot_id
        / "publish_bundle.json"
    )
    bundle_path.parent.mkdir(parents=True)
    bundle_path.write_text(
        json.dumps(
            {
                "run_id": RUN_ID,
                "snapshot_id": snapshot_id,
                "delta_table_version": 96,
            }
        ),
        encoding="utf-8",
    )
    return bundle_path


def _write_state(config: V2DeliveryConfig, version: int = 95) -> None:
    state = config.output_root / RUN_ID / "v2" / "index_state.json"
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text(
        json.dumps(
            {
                "schema_version": "weather-live-v2-index-state/v1",
                "run_id": RUN_ID,
                "snapshot_id": f"delta-v{version}-0123456789abcdef0123",
                "delta_table_version": version,
            }
        ),
        encoding="utf-8",
    )


def test_lock_is_exclusive_and_released_after_exception(tmp_path: Path) -> None:
    lock_path = tmp_path / "v2.lock"
    with pytest.raises(RuntimeError):
        with exclusive_delivery_lock(lock_path):
            with pytest.raises(V2DeliveryLockBusy):
                with exclusive_delivery_lock(lock_path):
                    pytest.fail("second lock must not be acquired")
            raise RuntimeError("simulated process failure")

    with exclusive_delivery_lock(lock_path):
        pass


def test_same_delta_version_skips_spark_and_publisher(tmp_path: Path) -> None:
    config = _config(tmp_path)
    _write_state(config, 96)
    called: list[str] = []
    emitted: list[dict[str, Any]] = []

    result = run_v2_delivery(
        config,
        head_reader=lambda _: 96,
        export_runner=lambda _: called.append("export") or {},
        publisher=lambda *_: called.append("publish") or {},
        emit=lambda payload: emitted.append(dict(payload)),
    )

    assert result["status"] == "NO_CHANGE"
    assert result["delta_table_version"] == 96
    assert called == []
    assert emitted == [result]


def test_pending_bundle_is_published_without_starting_spark(tmp_path: Path) -> None:
    config = _config(tmp_path)
    bundle_path = _write_bundle(config)
    pending = config.output_root / RUN_ID / "v2" / "pending.json"
    pending.write_text(
        json.dumps(
            {
                "schema_version": "weather-live-v2-pending/v1",
                "run_id": RUN_ID,
                "snapshot_id": SNAPSHOT_ID,
                "published_at_utc": None,
            }
        ),
        encoding="utf-8",
    )
    calls: list[str] = []

    result = run_v2_delivery(
        config,
        head_reader=lambda _: pytest.fail("pending publication must precede the head check"),
        export_runner=lambda _: pytest.fail("pending publication must not run Spark"),
        publisher=lambda path, _: calls.append(str(path))
        or {"status": "PUBLISHED_VERIFIED", "snapshot_id": SNAPSHOT_ID, "delta_table_version": 96},
    )

    assert calls == [str(bundle_path)]
    assert result["status"] == "PUBLISHED_VERIFIED"


def test_new_delta_head_exports_then_publishes_verified_bundle(tmp_path: Path) -> None:
    config = _config(tmp_path)
    bundle_path = _write_bundle(config)
    called: list[str] = []

    result = run_v2_delivery(
        config,
        head_reader=lambda _: 96,
        export_runner=lambda _: called.append("export")
        or {"status": "READY_TO_PUBLISH", "snapshot_id": SNAPSHOT_ID},
        publisher=lambda path, _: called.append(f"publish:{path.name}")
        or {"status": "PUBLISHED_VERIFIED", "snapshot_id": SNAPSHOT_ID, "delta_table_version": 96},
    )

    assert bundle_path.is_file()
    assert called == ["export", "publish:publish_bundle.json"]
    assert result == {"status": "PUBLISHED_VERIFIED", "snapshot_id": SNAPSHOT_ID, "delta_table_version": 96}


def test_transient_publish_error_retries_once_with_backoff(tmp_path: Path) -> None:
    config = _config(tmp_path)
    _write_bundle(config)
    calls: list[int] = []
    delays: list[float] = []

    def publish(*_: Any) -> dict[str, Any]:
        calls.append(1)
        if len(calls) == 1:
            raise V2DeliveryError("R2_UNAVAILABLE")
        return {"status": "PUBLISHED_VERIFIED", "snapshot_id": SNAPSHOT_ID, "delta_table_version": 96}

    result = run_v2_delivery(
        config,
        head_reader=lambda _: 96,
        export_runner=lambda _: {"status": "READY_TO_PUBLISH", "snapshot_id": SNAPSHOT_ID},
        publisher=publish,
        sleeper=delays.append,
    )

    assert result["status"] == "PUBLISHED_VERIFIED"
    assert len(calls) == 2
    assert delays == [5.0]


def test_lock_busy_skips_without_touching_evidence_or_services(tmp_path: Path) -> None:
    config = _config(tmp_path)
    emitted: list[dict[str, Any]] = []

    with exclusive_delivery_lock(config.lock_path):
        result = run_v2_delivery(
            config,
            head_reader=lambda _: pytest.fail("a held shared lock must skip before checking Delta"),
            export_runner=lambda _: pytest.fail("a held shared lock must not launch Spark"),
            publisher=lambda *_: pytest.fail("a held shared lock must not publish"),
            emit=lambda payload: emitted.append(dict(payload)),
        )

    assert result == {"status": "SKIPPED_LOCK_BUSY", "run_id": RUN_ID}
    assert emitted == [result]
    assert not (config.output_root / RUN_ID / "v2").exists()


def test_export_command_is_read_only_except_dedicated_output_and_isolated_local_spark(tmp_path: Path) -> None:
    config = _config(tmp_path)
    command = _export_command(config)
    joined = " ".join(command)

    assert command[command.index("--master") + 1] == "local[1]"
    assert "--network none" in joined
    assert command[command.index("--hostname") + 1] == "localhost"
    assert command[command.index("--pids-limit") + 1] == "384"
    assert "SPARK_LOCAL_HOSTNAME=localhost" in joined
    assert "SPARK_LOCAL_IP=127.0.0.1" in joined
    tmpfs = command[command.index("--tmpfs") + 1]
    assert tmpfs == "/tmp:rw,nosuid,nodev,exec,size=512m"
    assert (
        "PYTHONPATH=/opt/weatherstream-v2-prep:/opt/weatherstream-v2-prep/dependencies/"
        "delta_spark-4.0.0-py3-none-any.whl"
    ) in joined
    assert "--cpus 1.0" in joined
    assert "--memory 2048m" in joined
    assert "--memory-swap 2048m" in joined
    assert "--driver-memory 1280m" in joined
    assert "spark.driver.memory=1280m" not in joined
    assert "spark.sql.sources.parallelPartitionDiscovery.parallelism=4" in joined
    assert "--jars" in command
    mount_specs = [command[index + 1] for index, value in enumerate(command[:-1]) if value == "--mount"]
    output_mount = next(spec for spec in mount_specs if f"target={CONTAINER_OUTPUT_ROOT}" in spec)
    assert output_mount.endswith(f"target={CONTAINER_OUTPUT_ROOT}")
    assert "readonly" not in output_mount
    assert f"target={CONTAINER_RESULTS_PATH},readonly" in joined
    assert "--forecast-delta /opt/project/data/streaming/t2h_v1_1/20261128T184335Z-dashboard-live-t2h/forecasts" in joined
    assert "--output-root /opt/project/results/dashboard-live-weather-v2-prep" in joined
    assert "WEATHER_LIVE_R2_SECRET_ACCESS_KEY" not in joined


def test_delta_head_uses_pinned_image_and_validates_delta_log_commit_file(tmp_path: Path) -> None:
    config = _config(tmp_path)
    commands: list[list[str]] = []

    def runner(command: list[str], **_: Any) -> SimpleNamespace:
        commands.append(command)
        if command[1] == "inspect":
            return SimpleNamespace(returncode=0, stdout=config.image_id, stderr="")
        return SimpleNamespace(returncode=0, stdout=f"00000000000000000096.json\n", stderr="")

    assert read_delta_head_version(config, runner=runner) == 96
    assert commands[0][1:3] == ["inspect", "--format"]
    assert "--network" in commands[1] and commands[1][commands[1].index("--network") + 1] == "none"


def test_invalid_or_missing_publish_status_fails_closed(tmp_path: Path) -> None:
    config = _config(tmp_path)
    _write_bundle(config)

    with pytest.raises(V2DeliveryError, match="V2_PUBLISH_STATUS_INVALID"):
        run_v2_delivery(
            config,
            head_reader=lambda _: 96,
            export_runner=lambda _: {"status": "READY_TO_PUBLISH", "snapshot_id": SNAPSHOT_ID},
            publisher=lambda *_: {"snapshot_id": SNAPSHOT_ID, "delta_table_version": 96},
        )


def test_systemd_v2_service_and_timer_are_isolated_and_enableable() -> None:
    systemd_root = Path(__file__).parents[1] / "ops" / "azure_t2h" / "systemd"
    service = (systemd_root / "weather-live-snapshot-v2.service.in").read_text(encoding="utf-8")
    timer = (systemd_root / "weather-live-snapshot-v2.timer.in").read_text(encoding="utf-8")

    assert "User=azureuser" in service
    assert "EnvironmentFile=-/etc/weather-live-snapshot-delivery.env" in service
    assert "WEATHER_V2_LOCK_PATH=/run/lock/weather-live-snapshot-delivery.lock" in service
    assert "WEATHER_V2_OUTPUT_ROOT=/opt/weather-streaming/weather-streaming-bigdata/results/dashboard-live-weather-v2-prep" in service
    assert "ProtectHome=true" in service
    assert "ExecStopPost=-/usr/bin/docker rm -f weather-live-snapshot-v2-export weather-live-snapshot-v2-headcheck" in service
    assert "WEATHER_LIVE_R2_SECRET_ACCESS_KEY=" not in service
    assert "OnCalendar=*-*-* *:06,16,26,36,46,56:30" in timer
    assert "AccuracySec=1s" in timer
    assert "OnUnitActiveSec=" not in timer
    assert "[Install]" in timer and "WantedBy=timers.target" in timer
