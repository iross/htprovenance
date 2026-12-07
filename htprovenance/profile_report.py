"""Render job histories (job_history) as the `htprovenance-query profile` report."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from datetime import datetime

from rich.console import Console
from rich.table import Table

from htprovenance.job_history import PHASES, Job

PHASE_STYLES = {
    "queued": "blue",
    "input transfer": "cyan",
    "executing": "green",
    "output transfer": "yellow",
    "other": "bright_black",
    "held": "red",
}
REASON_CHARS = 100
SLOT_RE = re.compile(r"\S+@[\w.-]+\w")
# Resources worth comparing against what was requested, and the unit each is shown in.
RESOURCES = {
    "Memory (MB)": "MB",
    "Disk (KB)": "KB",
    "Cpus": "",
    "GPUs": "",
    "GpusMemory (MB)": "MB",
}


def fmt_secs(secs: float) -> str:
    """Format a duration compactly: ``42.0s``, ``4m05s``, ``3h07m``, ``2d04h``."""
    if secs < 60:
        return f"{secs:.1f}s"
    minutes, seconds = divmod(round(secs), 60)
    if minutes < 60:
        return f"{minutes}m{seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    if hours < 24:
        return f"{hours}h{minutes:02d}m"
    days, hours = divmod(hours, 24)
    return f"{days}d{hours:02d}h"


def fmt_amount(value: float | None, unit: str) -> str:
    """Format a resource amount, scaling KB and MB up to GB where it reads better."""
    if value is None:
        return "-"
    if unit == "KB":
        value, unit = value / 1024, "MB"
    if unit == "MB" and value >= 1024:
        return f"{value / 1024:.1f} GB"
    if unit == "MB":
        return f"{value:.0f} MB"
    return f"{value:g}"


def percentile(values: Sequence[float], fraction: float) -> float:
    """Nearest-rank percentile; 0 for no values."""
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(int(fraction * len(ordered)), len(ordered) - 1)]


def bar(fraction: float, width: int = 24) -> str:
    """Draw a proportional bar; always shows a sliver for anything non-zero."""
    filled = round(fraction * width)
    if fraction > 0:
        filled = max(filled, 1)
    return "█" * filled + "░" * (width - filled)


def where_ran(job: Job) -> str:
    """The GPU model, else the host, of the job's last attempt."""
    if not job.runs:
        return "-"
    run = job.runs[-1]
    return run.gpu or run.host or "-"


OUTCOME_STYLES = {"exit 0": "green", "failed": "red", "removed": "yellow", "unfinished": "blue"}


def outcome_group(job: Job) -> str:
    """Which column of the cluster table a job counts under."""
    if job.succeeded:
        return "exit 0"
    if not job.finished:
        return "unfinished"
    if job.abort_reason is not None:
        return "removed"
    return "failed"


def status_markup(job: Job) -> str:
    """The job's status, coloured by whether it is good news."""
    status = job.status
    if job.succeeded:
        return f"[green]{status}[/]"
    if status in ("running", "idle"):
        return f"[blue]{status}[/]"
    return f"[red]{status}[/]"


def render_header(console: Console, jobs: Sequence[Job], sources: Sequence[str]) -> None:
    """What was read: how many jobs, and from where."""
    clusters = {job.cluster for job in jobs}
    console.print(
        f"[bold]{len(jobs)}[/] job(s) in [bold]{len(clusters)}[/] cluster(s) "
        f"from [bold]{', '.join(sources)}[/]"
    )


def time_span(jobs: Sequence[Job]) -> tuple[datetime, datetime]:
    """From the first job's submission to the last event any of the jobs logged."""
    return min(job.submit or job.first_seen for job in jobs), max(job.last_seen for job in jobs)


def state_markup(jobs: Sequence[Job]) -> str:
    """``done`` once every job has left the queue, else ``still running``."""
    if all(job.finished for job in jobs):
        return "[green]done[/]"
    return "[blue]still running[/]"


def render_summary(console: Console, jobs: Sequence[Job]) -> None:
    """How many jobs finished over how long, and whether any are still in the queue."""
    start, end = time_span(jobs)
    finished = sum(job.finished for job in jobs)
    end_format = "%H:%M" if end.date() == start.date() else "%Y-%m-%d %H:%M"
    console.print(
        f"{state_markup(jobs)}: [bold]{finished}[/] of [bold]{len(jobs)}[/] job(s) finished "
        f"in [bold]{fmt_secs((end - start).total_seconds())}[/], "
        f"{start:%Y-%m-%d %H:%M} → {end:{end_format}} (first submission → last event)"
    )
    if finished < len(jobs):
        console.print(
            f"[blue]{len(jobs) - finished} job(s) still in the queue[/] at the last event, "
            "so the span is not final"
        )
    console.print()


def render_outcomes(console: Console, jobs: Sequence[Job]) -> None:
    """One line counting how jobs ended."""
    counts = Counter(job.status for job in jobs)
    parts = []
    for status, count in sorted(counts.items(), key=lambda item: (-item[1], item[0])):
        style = (
            "green" if status == "exit 0" else "blue" if status in ("running", "idle") else "red"
        )
        parts.append(f"[{style}]{count} {status}[/]")
    console.print("Outcomes: " + ", ".join(parts) + "\n")


def render_clusters(console: Console, jobs: Sequence[Job], log_end: datetime) -> None:
    """One row per cluster, when the log holds more than one."""
    by_cluster: dict[int, list[Job]] = defaultdict(list)
    for job in jobs:
        by_cluster[job.cluster].append(job)
    if len(by_cluster) < 2:
        return
    table = Table(
        title="Clusters",
        title_style="bold",
        header_style="bold",
        caption="span: first submission to the cluster's last event",
    )
    for name in ("cluster", "submitted", "span", "state"):
        table.add_column(name, justify="right" if name == "span" else "left")
    for name in ("jobs", "exit 0", "failed", "removed", "unfinished"):
        table.add_column(name, justify="right")
    table.add_column("median executing", justify="right", style=PHASE_STYLES["executing"])
    table.add_column("median total", justify="right", style="bold")
    for cluster, members in sorted(by_cluster.items(), key=lambda item: item[1][0].first_seen):
        phases = [job.phases(log_end) for job in members]
        counts = Counter(outcome_group(job) for job in members)
        start, end = time_span(members)
        table.add_row(
            str(cluster),
            f"{start:%Y-%m-%d %H:%M}",
            fmt_secs((end - start).total_seconds()),
            state_markup(members),
            str(len(members)),
            *(
                f"[{OUTCOME_STYLES[group]}]{counts[group]}[/]" if counts[group] else "0"
                for group in OUTCOME_STYLES
            ),
            fmt_secs(percentile([p["executing"] for p in phases], 0.5)),
            fmt_secs(percentile([p["total"] for p in phases], 0.5)),
        )
    console.print(table)
    console.print()


def render_phases(console: Console, jobs: Sequence[Job], log_end: datetime) -> None:
    """Where the time went, summed over every job and as per-job spread."""
    phases = [job.phases(log_end) for job in jobs]
    grand_total = sum(p["total"] for p in phases)
    table = Table(title="Where the time went", title_style="bold", header_style="bold")
    table.add_column("phase")
    for name in ("sum", "median", "p90", "max", "share"):
        table.add_column(name, justify="right")
    table.add_column("")
    for phase in (*PHASES, "total"):
        values = [p[phase] for p in phases]
        summed = sum(values)
        if not summed and phase != "total":
            continue
        style = PHASE_STYLES.get(phase, "bold")
        share = summed / grand_total if grand_total else 0.0
        table.add_row(
            f"[{style}]{phase}[/]",
            fmt_secs(summed),
            fmt_secs(percentile(values, 0.5)),
            fmt_secs(percentile(values, 0.9)),
            fmt_secs(max(values, default=0.0)),
            f"{share:.0%}",
            f"[{style}]{bar(share)}[/]" if phase != "total" else "",
        )
    console.print(table)
    console.print(
        "[bright_black]queued: submit to first attempt, and between attempts; "
        "other: an attempt's setup and teardown outside transfer and execution[/]\n"
    )


def render_slowest(console: Console, jobs: Sequence[Job], log_end: datetime, top: int) -> None:
    """The jobs with the longest turnaround."""
    ranked = sorted(jobs, key=lambda job: job.phases(log_end)["total"], reverse=True)[:top]
    if not ranked:
        return
    title = "Per-job timings" if len(ranked) == len(jobs) else f"Slowest {len(ranked)} jobs"
    table = Table(title=title, title_style="bold", header_style="bold")
    table.add_column("job", no_wrap=True)
    table.add_column("ran on")
    for phase in PHASES:
        table.add_column(phase, justify="right", style=PHASE_STYLES[phase])
    table.add_column("total", justify="right", style="bold")
    table.add_column("tries", justify="right")
    table.add_column("status")
    for job in ranked:
        phases = job.phases(log_end)
        table.add_row(
            job.name,
            where_ran(job),
            *(fmt_secs(phases[p]) if phases[p] else "-" for p in PHASES),
            fmt_secs(phases["total"]),
            str(len(job.runs)),
            status_markup(job),
        )
    console.print(table)
    console.print()


def render_resources(console: Console, jobs: Sequence[Job]) -> None:
    """Requested against used, from jobs that reported their usage on termination."""
    table = Table(title="Resources (jobs that terminated)", title_style="bold", header_style="bold")
    for name in ("resource", "requested", "median used", "p90 used", "max used", "max/request"):
        table.add_column(name, justify="left" if name == "resource" else "right")
    for resource, unit in RESOURCES.items():
        rows = [job.resources[resource] for job in jobs if resource in job.resources]
        used = [row.usage for row in rows if row.usage is not None]
        requests = Counter(row.request for row in rows if row.request is not None)
        if not used:
            continue
        request = requests.most_common(1)[0][0] if requests else None
        ratio = f"{max(used) / request:.0%}" if request else "-"
        table.add_row(
            resource.split(" (")[0],
            fmt_amount(request, unit) + (" (varies)" if len(requests) > 1 else ""),
            fmt_amount(percentile(used, 0.5), unit),
            fmt_amount(percentile(used, 0.9), unit),
            fmt_amount(max(used), unit),
            ratio,
        )
    if table.row_count:
        console.print(table)
        console.print()


def group_by_machine(
    jobs: Sequence[Job], log_end: datetime
) -> tuple[dict[str, list[float]], Counter[str]]:
    """Executing seconds of completed attempts, and count of interrupted ones, per machine."""
    groups: dict[str, list[float]] = defaultdict(list)
    failures: Counter[str] = Counter()
    for job in jobs:
        for run in job.runs:
            where = run.gpu or run.host or "unknown"
            if run.outcome == "terminated":
                groups[where].append(run.phases(log_end)["executing"])
            elif run.outcome is not None:
                failures[where] += 1
    return groups, failures


def render_machines(console: Console, jobs: Sequence[Job], log_end: datetime) -> None:
    """Attempts grouped by GPU model (or host), to show whether placement mattered."""
    groups, failures = group_by_machine(jobs, log_end)
    if len(groups) + len(failures) < 2:
        return
    table = Table(title="Where jobs ran", title_style="bold", header_style="bold")
    table.add_column("GPU / host")
    for name in ("completed", "interrupted", "median executing", "max executing"):
        table.add_column(name, justify="right")
    places = sorted(set(groups) | set(failures), key=lambda w: -len(groups[w]) - failures[w])
    for where in places[:15]:
        runs = groups[where]
        table.add_row(
            where,
            str(len(runs)),
            f"[red]{failures[where]}[/]" if failures[where] else "0",
            fmt_secs(percentile(runs, 0.5)) if runs else "-",
            fmt_secs(max(runs)) if runs else "-",
        )
    if len(places) > 15:
        table.caption = f"{len(places) - 15} more not shown"
    console.print(table)
    console.print()


def normalize_reason(reason: str) -> str:
    """Reduce a reason to what identifies the failure, so repeats group together.

    ``slot@host`` names are masked, and only the start is kept: the tail of a message
    tends to carry per-attempt detail (which cache was tried, elapsed milliseconds).
    """
    return SLOT_RE.sub("<slot>", reason)[:REASON_CHARS]


def _print_reasons(console: Console, label: str, reasons: Iterable[str]) -> None:
    counts = Counter(normalize_reason(reason) for reason in reasons)
    for reason, count in counts.most_common(3):
        console.print(f"  [red]{label} {count}x:[/] {reason}")


def peak_concurrency(jobs: Sequence[Job], log_end: datetime) -> int:
    """Most attempts executing at the same moment."""
    edges: list[tuple[datetime, int]] = []
    for job in jobs:
        for run in job.runs:
            if run.execute:
                edges += [(run.execute, 1), (run.end or log_end, -1)]
    peak = running = 0
    for _, step in sorted(edges):
        running += step
        peak = max(peak, running)
    return peak


def render_insights(console: Console, jobs: Sequence[Job], log_end: datetime) -> None:
    """Call out the things worth acting on."""
    wasted = sum(job.wasted_seconds(log_end) for job in jobs)
    interrupted = sum(1 for job in jobs for run in job.runs if run.outcome != "terminated")
    finished = [job for job in jobs if job.finished]
    console.print(f"Peak concurrency: [bold]{peak_concurrency(jobs, log_end)}[/] jobs executing")
    if finished:
        span = max(job.end for job in finished if job.end) - min(
            job.submit or job.first_seen for job in jobs
        )
        hours = span.total_seconds() / 3600
        if hours:
            console.print(f"Throughput: [bold]{len(finished) / hours:.1f}[/] jobs/hour finished")
    if wasted:
        console.print(
            f"[red]{fmt_secs(wasted)}[/] of wall time went to {interrupted} attempt(s) "
            "that were evicted, held, removed or lost before finishing"
        )
    failed = [job for job in jobs if outcome_group(job) == "failed"]
    if failed:
        names = ", ".join(f"{job.name} ({job.status})" for job in failed[:5])
        more = f" and {len(failed) - 5} more" if len(failed) > 5 else ""
        console.print(f"[red]{len(failed)} job(s) failed[/]: {names}{more}")
    _print_reasons(console, "held", (hold.reason for job in jobs for hold in job.holds))
    _print_reasons(console, "evicted", (reason for job in jobs for reason in job.evictions))
    _print_reasons(console, "error", (error for job in jobs for error in job.errors))
    _print_reasons(console, "removed", (job.abort_reason for job in jobs if job.abort_reason))
    disconnects = sum(job.disconnects for job in jobs)
    if disconnects:
        failures = sum(job.reconnect_failures for job in jobs)
        console.print(f"  [yellow]{disconnects} disconnect(s)[/], {failures} failed to reconnect")


def render(
    console: Console, jobs: Sequence[Job], log_end: datetime, sources: Sequence[str], top: int
) -> None:
    """Print the full report."""
    render_header(console, jobs, sources)
    render_summary(console, jobs)
    render_outcomes(console, jobs)
    render_clusters(console, jobs, log_end)
    render_phases(console, jobs, log_end)
    render_slowest(console, jobs, log_end, top)
    render_resources(console, jobs)
    render_machines(console, jobs, log_end)
    render_insights(console, jobs, log_end)
