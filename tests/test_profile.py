"""Tests for `htprovenance-query profile` and its report formatting."""

from pathlib import Path

import pytest
from typer.testing import CliRunner

from htprovenance.profile_report import (
    fmt_amount,
    fmt_secs,
    normalize_reason,
    percentile,
)
from htprovenance.query import app

runner = CliRunner()

LOG = """\
000 (10.000.000) 2026-07-20 08:00:00 Job submitted from host: <1.2.3.4:9618>
...
000 (20.000.000) 2026-07-20 08:00:00 Job submitted from host: <1.2.3.4:9618>
...
001 (10.000.000) 2026-07-20 08:10:40 Job executing on host: <1.2.3.5:9618?alias=gpu1.example>
...
012 (20.000.000) 2026-07-20 08:11:00 Job was held.
\tTransfer input files failure at execution point slot1@gpu1.example using protocol osdf.
...
005 (10.000.000) 2026-07-20 09:10:52 Job terminated.
\t(1) Normal termination (return value 0)
...
"""


@pytest.fixture
def log(tmp_path: Path) -> Path:
    path = tmp_path / "logs" / "job.log"
    path.parent.mkdir()
    path.write_text(LOG)
    return path


def profile(*args: str):
    return runner.invoke(app, ["profile", *args], env={"COLUMNS": "200"})


def test_reports_every_section(log: Path) -> None:
    result = profile(str(log))

    assert result.exit_code == 0, result.output
    assert "2 job(s) in 2 cluster(s)" in result.output
    assert "1 exit 0" in result.output and "1 held" in result.output
    assert "Where the time went" in result.output
    assert "held 1x: Transfer input files failure at execution point <slot>" in result.output


def test_summary_spans_submission_to_last_event_and_flags_unfinished(log: Path) -> None:
    result = profile(str(log))

    assert "still running: 1 of 2 job(s) finished in 1h10m" in result.output
    assert "2026-07-20 08:00 → 09:10 (first submission → last event)" in result.output
    assert "1 job(s) still in the queue at the last event" in result.output


def test_summary_per_cluster(log: Path) -> None:
    result = profile(str(log))

    rows = {line.split()[1]: line for line in result.output.splitlines() if line.startswith("│")}
    assert "1h10m" in rows["10"] and "done" in rows["10"]
    assert "11m00s" in rows["20"] and "still running" in rows["20"]


def test_summary_done_when_every_job_left_the_queue(log: Path) -> None:
    result = profile(str(log), "--cluster-id", "10")

    assert "done: 1 of 1 job(s) finished in 1h10m" in result.output
    assert "still in the queue" not in result.output


def test_cluster_filter(log: Path) -> None:
    result = profile(str(log), "--cluster-id", "10")

    assert result.exit_code == 0, result.output
    assert "1 job(s) in 1 cluster(s)" in result.output
    assert "Clusters" not in result.output


def test_directory_finds_logs_and_warns_on_non_event_files(log: Path) -> None:
    (log.parent / "condor.log").write_text("this is a daemon log\n")

    result = profile(str(log.parent))

    assert result.exit_code == 0, result.output
    assert "no job events" in result.output
    assert "2 job(s)" in result.output


def test_missing_path_fails() -> None:
    result = profile("/nonexistent/job.log")

    assert result.exit_code == 1
    assert "no such file" in result.output


def test_no_jobs_fails(tmp_path: Path) -> None:
    empty = tmp_path / "empty.log"
    empty.write_text("")

    result = profile(str(empty))

    assert result.exit_code == 1
    assert "no jobs found" in result.output


def test_cluster_filter_matching_nothing_fails(log: Path) -> None:
    assert profile(str(log), "--cluster-id", "999").exit_code == 1


@pytest.mark.parametrize(
    ("secs", "text"),
    [
        (0, "0.0s"),
        (42, "42.0s"),
        (245, "4m05s"),
        (3 * 3600 + 420, "3h07m"),
        (2 * 86400 + 4 * 3600, "2d04h"),
    ],
)
def test_fmt_secs(secs: float, text: str) -> None:
    assert fmt_secs(secs) == text


def test_fmt_amount() -> None:
    assert fmt_amount(None, "MB") == "-"
    assert fmt_amount(512, "MB") == "512 MB"
    assert fmt_amount(31457280, "KB") == "30.0 GB"
    assert fmt_amount(0.84, "") == "0.84"


def test_percentile() -> None:
    assert percentile([], 0.5) == 0.0
    assert percentile([3, 1, 2], 0.5) == 2
    assert percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 0.9) == 10


def test_normalize_reason_groups_across_slots() -> None:
    first = normalize_reason("Error from slot2_4@gpu5001.chtc.wisc.edu: over memory")
    second = normalize_reason("Error from slot1_1@gpu4000.chtc.wisc.edu: over memory")

    assert first == second == "Error from <slot>: over memory"
