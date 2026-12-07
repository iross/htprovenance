"""Split an HTCondor job event log (a submit file's ``log``) into events.

The one reader of the event-log format for whole-file consumers (event_log_scan and
job_history). log_monitor tails a growing log incrementally and keeps its own reader.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

HEADER_RE = re.compile(
    r"^(?P<code>\d{3}) \((?P<cluster>\d+)\.(?P<proc>\d+)\.\d+\) "
    r"(?:(?P<year>\d{4})-)?(?P<month>\d{2})[-/](?P<day>\d{2})[ T]"
    r"(?P<clock>\d{2}:\d{2}:\d{2})(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?(?: (?P<text>.*))?$"
)
END_OF_EVENT = "..."
# Yearless (MM/DD) timestamps jumping back further than this mean the log crossed New Year.
YEAR_ROLLOVER_DAYS = 180


@dataclass(frozen=True)
class Event:
    """One event: its header line plus the indented lines up to the ``...`` marker.

    ``time`` is naive: the log records local time on the access point without a zone.
    ``text`` is the header after the timestamp; ``body`` keeps its lines unstripped.
    """

    code: int
    cluster: int
    proc: int
    time: datetime
    text: str
    body: tuple[str, ...]


class _YearTracker:
    """Supplies the year that old-style ``MM/DD`` timestamps leave out."""

    def __init__(self, start_year: int) -> None:
        self.year = start_year
        self.last: datetime | None = None

    def resolve(self, month: int, day: int, clock: str) -> datetime:
        stamp = datetime.fromisoformat(f"{self.year:04d}-{month:02d}-{day:02d}T{clock}")
        if self.last and (self.last - stamp).days > YEAR_ROLLOVER_DAYS:
            self.year += 1
            stamp = stamp.replace(year=self.year)
        self.last = stamp
        return stamp


def _event(header: re.Match[str], body: list[str], years: _YearTracker) -> Event:
    month, day, clock = int(header["month"]), int(header["day"]), header["clock"]
    if header["year"]:
        time = datetime.fromisoformat(f"{header['year']}-{month:02d}-{day:02d}T{clock}")
    else:
        time = years.resolve(month, day, clock)
    return Event(
        code=int(header["code"]),
        cluster=int(header["cluster"]),
        proc=int(header["proc"]),
        time=time,
        text=header["text"] or "",
        body=tuple(body),
    )


def read_events(lines: Iterable[str], start_year: int | None = None) -> Iterator[Event]:
    """Parse event log lines into events, in log order.

    Lines outside any event are skipped. An event missing its ``...`` marker (the log
    was truncated mid-write, or the next header follows directly) still counts, ending
    where the next header or the input does.

    Args:
        lines: The log's lines, with or without trailing newlines.
        start_year: Year for logs written with ``MM/DD`` dates; defaults to this year.
    """
    years = _YearTracker(start_year or date.today().year)
    header: re.Match[str] | None = None
    body: list[str] = []
    for raw in lines:
        line = raw.rstrip("\n")
        if line.strip() == END_OF_EVENT:
            if header is not None:
                yield _event(header, body, years)
            header, body = None, []
        elif new_header := HEADER_RE.match(line):
            if header is not None:
                yield _event(header, body, years)
            header, body = new_header, []
        elif header is not None:
            body.append(line)
    if header is not None:
        yield _event(header, body, years)


def read_event_log(path: str | Path, start_year: int | None = None) -> list[Event]:
    """Read every event from one event log file."""
    with Path(path).open(errors="replace") as handle:
        return list(read_events(handle, start_year))
