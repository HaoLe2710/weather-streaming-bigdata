from __future__ import annotations

import json
from pathlib import Path

import pytest

from analysis import dashboard_export as exporter


def test_validate_slot_grid_returns_complete_unique_grid() -> None:
    rows = [
        {"location_id": "A", "target_time": "2026-01-01T00:00:00Z"},
        {"location_id": "B", "target_time": "2026-01-01T00:00:00Z"},
        {"location_id": "A", "target_time": "2026-01-01T01:00:00Z"},
        {"location_id": "B", "target_time": "2026-01-01T01:00:00Z"},
    ]

    grid = exporter.validate_slot_grid(
        ["2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z"],
        ["A", "B"],
        rows,
    )

    assert len(grid) == 4
    assert grid[("A", "2026-01-01T00:00:00Z")] == rows[0]


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        (
            [{"location_id": "A", "target_time": "2026-01-01T00:00:00Z"}],
            "Missing 1 logical slots",
        ),
        (
            [
                {"location_id": "A", "target_time": "2026-01-01T00:00:00Z"},
                {"location_id": "A", "target_time": "2026-01-01T00:00:00Z"},
                {"location_id": "B", "target_time": "2026-01-01T00:00:00Z"},
            ],
            "Duplicate logical forecast slot",
        ),
        (
            [
                {"location_id": "OTHER", "target_time": "2026-01-01T00:00:00Z"},
                {"location_id": "B", "target_time": "2026-01-01T00:00:00Z"},
            ],
            "Unknown location",
        ),
    ],
)
def test_validate_slot_grid_rejects_missing_duplicate_or_unknown_rows(
    rows: list[dict[str, str]], message: str
) -> None:
    with pytest.raises(exporter.EvidenceError, match=message):
        exporter.validate_slot_grid(["2026-01-01T00:00:00Z"], ["A", "B"], rows)


def test_official_archive_builds_verified_immutable_dashboard_package(
    tmp_path: Path,
) -> None:
    archive = exporter.DEFAULT_ARCHIVE
    if not archive.is_file():
        pytest.skip("Official recovered cohort archive is not available in this checkout.")

    source_hash_before = exporter.sha256_file(archive)
    output_root = tmp_path / "analytics"
    package = exporter.build_dashboard_package(archive, output_root)
    manifest = json.loads((package / "manifest.json").read_text(encoding="utf-8"))
    summary = json.loads((package / "summary.json").read_text(encoding="utf-8"))
    hourly = json.loads((package / "hourly.json").read_text(encoding="utf-8"))
    locations = json.loads((package / "locations.json").read_text(encoding="utf-8"))
    integrity = json.loads((package / "integrity.json").read_text(encoding="utf-8"))

    assert manifest["cohort_id"] == exporter.EXPECTED_COHORT_ID
    assert manifest["run_id"] == exporter.EXPECTED_RUN_ID
    assert manifest["dimensions"] == {
        "target_hours": 168,
        "locations": 63,
        "expected_slots": 10584,
        "evaluated_slots": 10584,
    }
    assert summary["population"]["n"] == 10584
    assert summary["population"]["status_counts"] == {"EVALUATED": 10584}
    assert summary["metrics"]["model"]["mae_c"] == pytest.approx(1.0765182909961912)
    assert summary["metrics"]["model"]["rmse_c"] == pytest.approx(1.3318941735361507)
    assert summary["metrics"]["model"]["bias_c"] == pytest.approx(0.8977669494222351)
    assert summary["metrics"]["model"]["r2"] == pytest.approx(0.7916679069493944)
    assert summary["metrics"]["persistence"]["mae_c"] == pytest.approx(1.2073885109599396)
    assert summary["metrics"]["persistence"]["rmse_c"] == pytest.approx(1.6299643629972307)
    assert summary["metrics"]["location_wins"] == 44
    assert summary["metrics"]["hour_wins"] == 80
    assert summary["operational"]["issuance_cycles_passed"] == 0
    assert summary["operational"]["issuance_cycles_total"] == 168
    assert summary["operational"]["restart_count"] == 0
    assert len(hourly["hours"]) == 168
    assert sum(row["evaluated"] for row in hourly["hours"]) == 10584
    assert len(locations["locations"]) == 63
    assert all(len(row["status_by_hour"]) == 168 for row in locations["locations"])
    assert integrity["passed_count"] == 202
    assert {item["path"] for item in integrity["mismatches"]} == set(
        exporter.KNOWN_RUNTIME_CHECKSUM_EXCEPTIONS
    )
    assert integrity["parquet_state_reconciliation"]["matching_row_content"] == 10584

    partition_files = sorted((package / "partitions").glob("*.json"))
    assert len(partition_files) == 8
    assert sum(
        json.loads(path.read_text(encoding="utf-8"))["row_count"]
        for path in partition_files
    ) == 10584
    generated_json = "\n".join(
        path.read_text(encoding="utf-8") for path in package.rglob("*.json")
    )
    assert "/opt/project" not in generated_json
    assert "NEXT_PUBLIC_MONITOR_READ_API_TOKEN" not in generated_json
    assert source_hash_before == exporter.sha256_file(archive)

    before = (package / "manifest.json").read_bytes()
    rebuilt = exporter.build_dashboard_package(archive, output_root)
    assert rebuilt == package
    assert (package / "manifest.json").read_bytes() == before
