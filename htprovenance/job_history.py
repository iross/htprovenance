"""Fold job event log events into per-job histories: attempts, holds and outcome.

The model behind `htprovenance-query profile`. Where event_log_scan keeps one flat
record per job for the provenance database, this keeps every attempt and hold with
its timestamps, so a job's turnaround can be split into phases.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime

from htprovenance.event_log import Event

SUBMIT, EXECUTE, SHADOW_EXCEPTION, EVICTED, TERMINATED, IMAGE_SIZE = 0, 1, 7, 4, 5, 6
ABORTED, HELD, RELEASED, REMOTE_ERROR = 9, 12, 13, 21
DISCONNECTED, RECONNECT_FAILED, FILE_TRANSFER = 22, 24, 40

# Phases a job's turnaround divides into, in the order a job goes through them.
PHASES = ("queued", "input transfer", "executing", "output transfer", "other", "held")

ALIAS_RE = re.compile(r"alias=(?P<host>[^&>]+)")
ADDRESS_RE = re.compile(r"<(?P<host>[^:>?]+)")
GPU_RE = re.compile(r'DeviceName = "(?P<gpu>[^"]+)"')
TRANSFER_RE = re.compile(r"(?P<edge>Started|Finished) transferring (?P<way>input|output) files")
NORMAL_RE = re.compile(r"Normal termination \(return value (?P<code>-?\d+)\)")
SIGNAL_RE = re.compile(r"Abnormal termination \(signal (?P<signal>\d+)\)")
MEMORY_USAGE_RE = re.compile(r"^\s*(?P<mb>\d+)\s+-\s+MemoryUsage of job \(MB\)")
RESOURCE_COLUMNS = ("usage", "request", "allocated", "assigned")
NUMBER_RE = re.compile(r"-?\d+(?:\.\d+)?")


def _secs(start: datetime | None, end: datetime | None) -> float:
    if start is None or end is None:
        return 0.0
    return max((end - start).total_seconds(), 0.0)


@dataclass
class Run:
    """One attempt at running a job, from input transfer (or execute) to its end."""

    start: datetime
    host: str | None = None
    gpu: str | None = None
    execute: datetime | None = None
    input_start: datetime | None = None
    input_end: datetime | None = None
    output_start: datetime | None = None
    output_end: datetime | None = None
    end: datetime | None = None
    outcome: str | None = None

    def close(self, when: datetime, outcome: str) -> None:
        """End this attempt."""
        self.end, self.outcome = when, outcome

    def phases(self, log_end: datetime) -> dict[str, float]:
        """Seconds spent in each phase; an attempt still open runs to the end of the log."""
        end = self.end or log_end
        input_secs = _secs(self.input_start, self.input_end)
        output_secs = _secs(self.output_start, self.output_end or end)
        # Older HTCondor logs execute before transferring input, so execution starts at
        # whichever of the two came later.
        exec_start = max(filter(None, (self.execute, self.input_end)), default=None)
        executing = _secs(exec_start, self.output_start or end) if self.execute else 0.0
        wall = _secs(self.start, end)
        other = max(wall - input_secs - executing - output_secs, 0.0)
        return {
            "input transfer": input_secs,
            "executing": executing,
            "output transfer": output_secs,
            "other": other,
        }


@dataclass
class Hold:
    """A period on hold, and why."""

    start: datetime
    reason: str
    end: datetime | None = None


@dataclass
class Resource:
    """One row of the "Partitionable Resources" table in a termination event."""

    usage: float | None = None
    request: float | None = None
    allocated: float | None = None


@dataclass
class Job:
    """Everything the log says about one job (cluster.proc)."""

    cluster: int
    proc: int
    first_seen: datetime
    last_seen: datetime
    submit: datetime | None = None
    end: datetime | None = None
    runs: list[Run] = field(default_factory=list)
    holds: list[Hold] = field(default_factory=list)
    exit_code: int | None = None
    signal: int | None = None
    abort_reason: str | None = None
    evictions: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    disconnects: int = 0
    reconnect_failures: int = 0
    peak_memory_mb: float | None = None
    resources: dict[str, Resource] = field(default_factory=dict)

    @property
    def name(self) -> str:
        """``cluster.proc``, as condor_q shows it."""
        return f"{self.cluster}.{self.proc}"

    @property
    def open_run(self) -> Run | None:
        """The attempt in progress, if any."""
        if self.runs and self.runs[-1].end is None:
            return self.runs[-1]
        return None

    @property
    def open_hold(self) -> Hold | None:
        """The hold in effect, if any."""
        if self.holds and self.holds[-1].end is None:
            return self.holds[-1]
        return None

    @property
    def status(self) -> str:
        """How the job ended, or where it stood when the log ends."""
        if self.exit_code is not None:
            return f"exit {self.exit_code}"
        if self.signal is not None:
            return f"signal {self.signal}"
        if self.abort_reason is not None:
            return "removed"
        if self.open_hold:
            return "held"
        if self.open_run:
            return "running"
        return "idle"

    @property
    def finished(self) -> bool:
        """Whether the job left the queue within the log."""
        return self.end is not None

    @property
    def succeeded(self) -> bool:
        """Whether the job ran to completion with exit code 0."""
        return self.exit_code == 0

    def phases(self, log_end: datetime) -> dict[str, float]:
        """Seconds in each of :data:`PHASES`, plus ``total`` turnaround."""
        end = self.end or log_end
        totals = dict.fromkeys(PHASES, 0.0)
        for run in self.runs:
            for phase, secs in run.phases(log_end).items():
                totals[phase] += secs
        totals["held"] = sum(_secs(hold.start, hold.end or end) for hold in self.holds)
        total = _secs(self.submit or self.first_seen, end)
        totals["queued"] = max(total - sum(totals.values()), 0.0)
        totals["total"] = total
        return totals

    def wasted_seconds(self, log_end: datetime) -> float:
        """Wall time of attempts that ended without the job terminating (badput)."""
        return sum(
            _secs(run.start, run.end or log_end)
            for run in self.runs
            if run.outcome not in (None, "terminated")
        )


def _host(text: str) -> str | None:
    match = ALIAS_RE.search(text) or ADDRESS_RE.search(text)
    return match["host"] if match else None


def _first_line(body: tuple[str, ...], default: str) -> str:
    return next((line.strip() for line in body if line.strip()), default)


def parse_resources(body: tuple[str, ...]) -> dict[str, Resource]:
    """Parse a "Partitionable Resources" table out of an event body.

    Columns are right-aligned under their headings but not reliably padded (a large
    integer usage can end short of its heading), and empty cells are blank, so each
    value goes to the first column whose heading ends at or after the value does.
    """
    lines = iter(body)
    heading = next((line for line in lines if "Partitionable Resources" in line), None)
    if heading is None:
        return {}
    column_ends = [heading.index(name) + len(name) for name in ("Usage", "Request", "Allocated")]
    resources: dict[str, Resource] = {}
    for line in lines:
        label, colon, values = line.partition(":")
        if not colon:
            break
        row = Resource()
        offset = len(label) + 1
        for match in NUMBER_RE.finditer(values):
            column = next(
                (i for i, end in enumerate(column_ends) if offset + match.end() <= end), 3
            )
            if column < 3:
                setattr(row, RESOURCE_COLUMNS[column], float(match[0]))
        resources[label.strip()] = row
    return resources


class JobBuilder:
    """Applies events in log order to build :class:`Job` records."""

    def __init__(self) -> None:
        self.jobs: list[Job] = []
        self._live: dict[tuple[int, int], Job] = {}
        self.log_end: datetime | None = None
        self._handlers: dict[int, Callable[[Job, datetime, str, tuple[str, ...]], None]] = {
            SUBMIT: self._submit,
            EXECUTE: self._execute,
            SHADOW_EXCEPTION: self._shadow_exception,
            EVICTED: self._evicted,
            TERMINATED: self._terminated,
            IMAGE_SIZE: self._image_size,
            ABORTED: self._aborted,
            HELD: self._held,
            RELEASED: self._released,
            REMOTE_ERROR: self._remote_error,
            DISCONNECTED: self._disconnected,
            RECONNECT_FAILED: self._reconnect_failed,
            FILE_TRANSFER: self._file_transfer,
        }

    def add(self, code: int, key: tuple[int, int], when: datetime, text: str, body=()) -> None:
        """Apply one event to the job it belongs to."""
        self.log_end = max(self.log_end or when, when)
        job = self._live.get(key)
        # A second submit under the same id is a different job: logs from several access
        # points, or a schedd whose cluster ids restarted, can reuse cluster.proc.
        if job is None or (code == SUBMIT and job.submit is not None):
            job = Job(cluster=key[0], proc=key[1], first_seen=when, last_seen=when)
            self._live[key] = job
            self.jobs.append(job)
        job.last_seen = max(job.last_seen, when)
        if handler := self._handlers.get(code):
            handler(job, when, text, body)

    @staticmethod
    def _new_run(job: Job, when: datetime, lost_if: Callable[[Run], bool]) -> Run:
        """The open attempt, or a new one if there is none or ``lost_if`` says it ended.

        An attempt can end with no event for it (the log was lost or rotated), which
        shows up as a fresh attempt starting while the old one still looks open.
        """
        run = job.open_run
        if run is not None and not lost_if(run):
            return run
        if run is not None:
            run.close(when, "lost")
        run = Run(start=when)
        job.runs.append(run)
        return run

    def _submit(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        job.submit = when

    def _execute(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        run = self._new_run(job, when, lambda r: r.execute is not None)
        run.execute = when
        run.host = _host(text) or run.host
        for line in body:
            if gpu := GPU_RE.search(line):
                run.gpu = gpu["gpu"]
                break

    def _file_transfer(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        match = TRANSFER_RE.search(text)
        if match is None:
            return
        if (match["way"], match["edge"]) == ("input", "Started"):
            run = self._new_run(job, when, lambda r: r.execute is not None or bool(r.input_start))
            run.input_start = when
            run.host = _host(" ".join(body)) or run.host
            return
        run = job.open_run
        if run is not None:
            setattr(run, f"{match['way']}_{'start' if match['edge'] == 'Started' else 'end'}", when)

    def _end_run(self, job: Job, when: datetime, outcome: str) -> None:
        if run := job.open_run:
            run.close(when, outcome)

    def _shadow_exception(self, job: Job, when: datetime, text: str, body: tuple[str, ...]):
        job.errors.append(f"shadow exception: {_first_line(body, text)}")
        self._end_run(job, when, "shadow exception")

    def _evicted(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        reason = next((ln.strip().removeprefix("Reason: ") for ln in body if "Reason:" in ln), "")
        job.evictions.append(reason or text.removeprefix("Job was evicted.").strip() or "evicted")
        self._end_run(job, when, "evicted")

    def _terminated(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        for line in body:
            if normal := NORMAL_RE.search(line):
                job.exit_code = int(normal["code"])
            elif abnormal := SIGNAL_RE.search(line):
                job.signal = int(abnormal["signal"])
        job.resources = parse_resources(body)
        if memory := job.resources.get("Memory (MB)"):
            job.peak_memory_mb = max(filter(None, (job.peak_memory_mb, memory.usage)), default=None)
        self._end_run(job, when, "terminated")
        job.end = when

    def _image_size(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        for line in body:
            if match := MEMORY_USAGE_RE.match(line):
                job.peak_memory_mb = max(job.peak_memory_mb or 0.0, float(match["mb"]))

    def _aborted(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        job.abort_reason = _first_line(body, "no reason given")
        self._end_run(job, when, "removed")
        if hold := job.open_hold:
            hold.end = when
        job.end = when

    def _held(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        self._end_run(job, when, "held")
        job.holds.append(Hold(start=when, reason=_first_line(body, "no reason given")))

    def _released(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        if hold := job.open_hold:
            hold.end = when

    def _remote_error(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        job.errors.append(_first_line(body, text))

    def _disconnected(self, job: Job, when: datetime, text: str, body: tuple[str, ...]) -> None:
        job.disconnects += 1

    def _reconnect_failed(self, job: Job, when: datetime, text: str, body: tuple[str, ...]):
        job.reconnect_failures += 1


def build_jobs(events: Iterable[Event]) -> tuple[list[Job], datetime | None]:
    """Build jobs from events (in log order), returning them and the last event time."""
    builder = JobBuilder()
    for event in events:
        builder.add(event.code, (event.cluster, event.proc), event.time, event.text, event.body)
    return builder.jobs, builder.log_end
