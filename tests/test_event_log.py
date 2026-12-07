"""Tests for the shared HTCondor event log reader."""

from datetime import datetime

from htprovenance.event_log import read_event_log, read_events

SUBMIT = """\
000 (123.004.000) 2026-07-20 08:58:06 Job submitted from host: <128.105.68.113:9618>
...
"""


def test_reads_header_and_body() -> None:
    lines = (
        "005 (7.001.000) 2026-07-20 09:04:39 Job terminated.\n"
        "\t(1) Normal termination (return value 0)\n"
        "...\n"
    ).splitlines()

    [event] = read_events(lines)

    assert (event.code, event.cluster, event.proc) == (5, 7, 1)
    assert event.time == datetime(2026, 7, 20, 9, 4, 39)
    assert event.text == "Job terminated."
    assert event.body == ("\t(1) Normal termination (return value 0)",)


def test_iso_timestamps_with_fraction_and_zone() -> None:
    [event] = read_events(["001 (1.000.000) 2026-07-20T08:58:06.123Z Job executing", "..."])

    assert event.time == datetime(2026, 7, 20, 8, 58, 6)


def test_yearless_dates_take_start_year_and_roll_over() -> None:
    lines = [
        "000 (1.000.000) 12/31 23:59:00 Job submitted",
        "...",
        "001 (1.000.000) 01/01 00:01:00 Job executing",
        "...",
    ]

    submit, execute = read_events(lines, start_year=2025)

    assert submit.time == datetime(2025, 12, 31, 23, 59)
    assert execute.time == datetime(2026, 1, 1, 0, 1)


def test_skips_stray_text_and_keeps_unterminated_event() -> None:
    lines = [
        "not an event",
        "006 (1.000.000) 2026-07-20 09:00:00 Image size of job updated: 12",
        "	12  -  MemoryUsage of job (MB)",
        *SUBMIT.splitlines(),
    ]

    image_size, submit = read_events(lines)

    assert image_size.code == 6
    assert image_size.body == ("	12  -  MemoryUsage of job (MB)",)
    assert (submit.code, submit.proc) == (0, 4)


def test_keeps_event_cut_off_at_end_of_file() -> None:
    lines = [*SUBMIT.splitlines(), "001 (123.004.000) 2026-07-20 09:00:00 Job executing"]

    assert [e.code for e in read_events(lines)] == [0, 1]


def test_header_without_text() -> None:
    [event] = read_events(["009 (5.000.000) 2026-07-20 09:00:00", "..."])

    assert event.text == ""


def test_read_event_log_reads_file(tmp_path) -> None:
    path = tmp_path / "job.log"
    path.write_text(SUBMIT)

    assert [e.cluster for e in read_event_log(path)] == [123]


def test_empty_input() -> None:
    assert list(read_events([])) == []
