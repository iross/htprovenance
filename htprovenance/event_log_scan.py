"""Standalone HTCondor event log scanner -- no DAGMan provenance instrumentation required.

log_monitor.py's parsing (timestamps, the 005 resource-usage banner, DAGNodeName
lookup) is wired directly into DAGMan-specific run_id resolution and NDJSON
emission. A batch of jobs run without the PRE/POST provenance scripts (no
job.submitted NDJSON, no run_id) still produces a normal HTCondor event log,
and there's no way to get duration/site/resource-usage out of that log without
the full pipeline.

scan_event_log() splits the log into events with event_log.read_event_log (the
reader job_history's profile report uses too) and pulls fields out of each event
with log_monitor.py's regexes/helpers (so the two never drift on event-log
syntax), but needs neither NDJSON events nor a run_id: it summarizes each job's
lifecycle straight from the event log. Jobs are keyed
by (cluster_id, proc_id), not cluster_id alone -- a single cluster can hold
many procs (e.g. `queue N` job arrays; confirmed against a real production
log with 11 clusters spanning 275 cluster.proc pairs), whereas log_monitor.py's
own _ANY_HEADER_RE discards proc_id entirely since DAGMan-submitted jobs are
(at least today) always cluster.0, so it never needed it.

Enrichment with run_id/job_name is opportunistic -- pass log_dir (a
classad/.run_id marker directory) and/or provenance_log_dir (an NDJSON
directory) if they exist for the run that produced this log, and matching
jobs are enriched; anything that doesn't resolve (no directories passed, no
matching files, job never went through the provenance pipeline) is left keyed
by bare cluster_id/proc_id, silently. Note run_id/.ad resolution is still
cluster_id-keyed (matching how post.py/log_monitor.py write `<cluster_id>.ad`
and `.run_id` files), so every proc in a cluster resolves to the same run_id.

schedd: ClusterIds are only unique per schedd, and provenance.db's
condor_history is keyed by (schedd, cluster_id, proc_id). The event log has
no GlobalJobId, so the schedd is taken from the `alias=` host name in the
submit event's "Job submitted from host: <...>" address, which matches the
schedd's name for a default schedd. Callers can pass schedd explicitly to
set or override it (needed when the log has no alias, or the schedd's name
differs from its host name).
"""

from __future__ import annotations

import re
from datetime import timezone
from pathlib import Path

from htprovenance.event_log import read_event_log
from htprovenance.log_monitor import (
    _DAGNODE_RE,
    _SLOTNAME_RE,
    _accumulate_usage_field,
    _refresh_job_submitted_index,
    _resolve_run_id,
    site_from_slotname,
)

_HELD_CODE = "012"
_RELEASED_CODE = "013"
_ABORTED_CODE = "009"

# The submitting host's alias in a 000 event's address, e.g.
#   000 (123.000.000) ... Job submitted from host:
#       <128.104.100.44:9618?addrs=...&alias=ap2002.chtc.wisc.edu&noUDP&sock=schedd_1_2>
# (one line in the log; wrapped here)
_SUBMIT_ALIAS_RE = re.compile(r"Job submitted from host:\s*<[^>]*[?&]alias=([^&>]+)")


def _new_record(cluster_id: int, proc_id: int) -> dict:
    return {
        "cluster_id": cluster_id,
        "proc_id": proc_id,
        "held_count": 0,
        "released_count": 0,
        "aborted": False,
    }


def _flush_block(
    records: dict[tuple[int, int], dict],
    code: str,
    cluster_id: int,
    proc_id: int,
    ts: str | None,
    lines: list[str],
) -> None:
    rec = records.setdefault((cluster_id, proc_id), _new_record(cluster_id, proc_id))
    if code == "000":
        for line in lines:
            m = _DAGNODE_RE.search(line)
            if m:
                rec["job_name"] = m.group(1)
                break
        for line in lines:
            m = _SUBMIT_ALIAS_RE.search(line)
            if m:
                rec["schedd"] = m.group(1)
                break
    elif code == "001":
        rec["executing_ts"] = ts
        for line in lines:
            m = _SLOTNAME_RE.match(line)
            if m:
                rec["execute_host"] = m.group(1)
                rec["site"] = site_from_slotname(m.group(1))
                break
    elif code == "005":
        usage: dict = {}
        for line in lines:
            _accumulate_usage_field(line, usage)
        rec["terminated_ts"] = ts
        rec.update(usage)
    elif code == _HELD_CODE:
        rec["held_count"] += 1
    elif code == _RELEASED_CODE:
        rec["released_count"] += 1
    elif code == _ABORTED_CODE:
        rec["aborted"] = True


def _status(rec: dict) -> str:
    if rec.get("aborted"):
        return "aborted"
    if "terminated_ts" in rec:
        return "completed"
    if rec["held_count"] > rec["released_count"]:
        return "held"
    if "executing_ts" in rec:
        return "executing"
    return "submitted"


def scan_event_log(
    log_path: str | Path,
    *,
    log_dir: str | Path | None = None,
    provenance_log_dir: str | Path | None = None,
    cluster_ids: list[int] | None = None,
    schedd: str | None = None,
) -> list[dict]:
    """Summarize every job in log_path: duration, execute host/site, resource usage.

    Works on any HTCondor event log, instrumented by the DAGMan provenance
    pipeline or not -- unlike log_monitor.monitor_once, this never touches
    NDJSON or emits provenance events; it only reads log_path.

    Args:
        log_path: HTCondor event log to scan (read once, in full).
        log_dir: Optional directory of per-cluster `<id>.run_id` markers
            and/or `<id>.ad` ClassAds (as written by the DAGMan provenance
            pipeline). If given and a match exists for a cluster_id, its
            run_id and any resource fields (e.g. resource_name) are merged
            in. Silently skipped for any cluster_id with no match.
        provenance_log_dir: Optional NDJSON event directory. If given, a
            job_name recovered from this log's own DAGNodeName lines is
            looked up against `job.submitted` records there to resolve a
            run_id. Silently skipped when unavailable or unmatched.
        cluster_ids: Optional allowlist of cluster_ids to include; every
            proc of a matching cluster_id is kept. All others are skipped
            without being parsed into a record at all. None (the default)
            scans every cluster_id in the log.
        schedd: Optional schedd name to record on every job, overriding the
            one read from the submit events. Without it, a job whose submit
            event isn't in the log (or names no alias) has no "schedd".

    Returns:
        One dict per (cluster_id, proc_id) seen, sorted by cluster_id then
        proc_id, containing at least "cluster_id", "proc_id", and "status";
        other keys ("schedd", "run_id", "job_name", "site", "execute_host",
        "executing_ts", "terminated_ts", "wall_time_s", "cpu_usage",
        "peak_memory_mb", "gpu_usage", "gpu_ids", "resource_name") are
        present only when resolved.
    """
    log_path = Path(log_path)
    records: dict[tuple[int, int], dict] = {}
    wanted = set(cluster_ids) if cluster_ids is not None else None

    for event in read_event_log(log_path):
        if wanted is not None and event.cluster not in wanted:
            continue
        ts = event.time.replace(tzinfo=timezone.utc).isoformat()
        # The header's text leads, as the submit host's alias is on the header line.
        lines = [event.text, *(line.strip() for line in event.body if line.strip())]
        _flush_block(records, f"{event.code:03d}", event.cluster, event.proc, ts, lines)

    if provenance_log_dir is not None:
        job_index: dict[str, str] = {}
        _refresh_job_submitted_index(Path(provenance_log_dir), job_index, {})
        for rec in records.values():
            job_name = rec.get("job_name")
            if job_name and job_name in job_index:
                rec["run_id"] = job_index[job_name]

    if log_dir is not None:
        log_dir = Path(log_dir)
        cache: dict[int, str] = {}
        for rec in records.values():
            run_id, resource = _resolve_run_id(rec["cluster_id"], log_dir, cache)
            if not run_id.startswith("unknown:"):
                rec.setdefault("run_id", run_id)
            for key, value in resource.items():
                rec.setdefault(key, value)

    for rec in records.values():
        rec["status"] = _status(rec)
        if schedd:
            rec["schedd"] = schedd

    return [records[key] for key in sorted(records)]
