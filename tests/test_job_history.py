"""Tests for job_history: folding event log events into per-job attempts and phases."""

import pytest

from htprovenance.event_log import read_events
from htprovenance.job_history import Job, build_jobs, parse_resources

RESOURCES = (
    "\tPartitionable Resources :       Usage  Request Allocated Assigned",
    "\t   Cpus                 :        0.00        1         1 ",
    "\t   Disk (KB)            : 12293156    31457280  31457280 ",
    '\t   GPUs                 :        0.84        1         1 "GPU-516b29b8"',
    "\t   GpusMemory (MB)      :      771                       ",
    "\t   IoHeavy              :                              0 ",
    "\t   Memory (MB)          :       12       16384     16384 ",
)

HOST = "<128.105.68.97:9618?addrs=128.105.68.97-9618&alias=gpu2005.chtc.wisc.edu&noUDP>"
GPU_LINE = '\tGPUs_GPU_1 = [ Id = "GPU-1"; DeviceName = "NVIDIA A100-SXM4-80GB"; Capability = 8.0 ]'

COMPLETED = f"""\
000 (10.000.000) 2026-07-20 08:00:00 Job submitted from host: <1.2.3.4:9618>
...
040 (10.000.000) 2026-07-20 08:10:00 Started transferring input files
\tTransferring to host: {HOST}
...
040 (10.000.000) 2026-07-20 08:10:30 Finished transferring input files
...
001 (10.000.000) 2026-07-20 08:10:40 Job executing on host: {HOST}
\tSlotName: slot2_1@gpu2005.chtc.wisc.edu
{GPU_LINE}
...
006 (10.000.000) 2026-07-20 08:30:00 Image size of job updated: 12
\t900  -  MemoryUsage of job (MB)
\t13172  -  ResidentSetSize of job (KB)
...
040 (10.000.000) 2026-07-20 09:10:40 Started transferring output files
...
040 (10.000.000) 2026-07-20 09:10:50 Finished transferring output files
...
005 (10.000.000) 2026-07-20 09:10:52 Job terminated.
\t(1) Normal termination (return value 3)
{chr(10).join(RESOURCES)}
...
"""

EVICTED_HELD_RELEASED_RERUN = """\
000 (11.000.000) 2026-07-20 08:00:00 Job submitted from host: <1.2.3.4:9618>
...
001 (11.000.000) 2026-07-20 08:01:00 Job executing on host: <5.6.7.8:9618>
...
021 (11.000.000) 2026-07-20 08:59:58 Error from starter on slot2_4@gpu5001.chtc.wisc.edu:
\tDocker job has gone over memory limit of 16384 Mb
...
004 (11.000.000) 2026-07-20 09:00:00 Job was evicted. Code 34 Subcode 102
\t(0) CPU times
\tReason: Error from slot2_4@gpu5001: Docker job has gone over memory limit of 16384 Mb
...
012 (11.000.000) 2026-07-20 09:00:01 Job was held.
\tError from slot2_4@gpu5001: Docker job has gone over memory limit of 16384 Mb
\tCode 34 Subcode 102
...
013 (11.000.000) 2026-07-20 10:00:01 Job was released.
\tvia condor_release (by user me)
...
001 (11.000.000) 2026-07-20 10:30:01 Job executing on host: <5.6.7.9:9618>
...
005 (11.000.000) 2026-07-20 11:00:01 Job terminated.
\t(0) Abnormal termination (signal 9)
\t(0) No core file
...
"""


def jobs_from(text: str) -> list[Job]:
    jobs, _ = build_jobs(read_events(text.splitlines()))
    return jobs


def test_parse_resources_places_unaligned_and_blank_cells() -> None:
    resources = parse_resources(RESOURCES)

    assert resources["Disk (KB)"].usage == 12293156
    assert resources["Disk (KB)"].request == 31457280
    assert resources["GpusMemory (MB)"].usage == 771
    assert resources["GpusMemory (MB)"].request is None
    assert resources["IoHeavy"].usage is None
    assert resources["IoHeavy"].allocated == 0
    assert resources["GPUs"].usage == 0.84
    assert resources["Memory (MB)"].request == 16384


def test_parse_resources_without_table() -> None:
    assert parse_resources(("\t(1) Normal termination (return value 0)",)) == {}


def test_completed_job_phases() -> None:
    [job] = jobs_from(COMPLETED)
    assert job.end is not None
    phases = job.phases(job.end)

    assert job.status == "exit 3"
    assert job.finished and not job.succeeded
    assert phases["queued"] == 600
    assert phases["input transfer"] == 30
    assert phases["executing"] == 3600
    assert phases["output transfer"] == 10
    assert phases["other"] == 10 + 2  # input finished -> execute, output finished -> end
    assert phases["held"] == 0
    assert phases["total"] == sum(v for k, v in phases.items() if k != "total")


def test_completed_job_host_gpu_and_memory() -> None:
    [job] = jobs_from(COMPLETED)
    [run] = job.runs

    assert run.host == "gpu2005.chtc.wisc.edu"
    assert run.gpu == "NVIDIA A100-SXM4-80GB"
    assert job.peak_memory_mb == 900
    assert job.resources["Memory (MB)"].usage == 12


def test_eviction_hold_release_and_rerun() -> None:
    [job] = jobs_from(EVICTED_HELD_RELEASED_RERUN)
    end = job.end
    assert end is not None
    phases = job.phases(end)

    assert job.status == "signal 9"
    assert [run.outcome for run in job.runs] == ["evicted", "terminated"]
    assert job.evictions == [
        "Error from slot2_4@gpu5001: Docker job has gone over memory limit of 16384 Mb"
    ]
    assert job.errors == ["Docker job has gone over memory limit of 16384 Mb"]
    assert phases["held"] == 3600
    assert phases["executing"] == 3540 + 1800
    assert phases["queued"] == 60 + 1 + 1800  # before first run, evict->hold, release->rerun
    assert job.wasted_seconds(end) == 3540


def test_removed_while_held_closes_the_hold() -> None:
    text = EVICTED_HELD_RELEASED_RERUN.split("013 (")[0] + (
        "009 (11.000.000) 2026-07-21 09:00:01 Job was aborted.\n\tvia condor_rm (by user me)\n...\n"
    )
    [job] = jobs_from(text)

    assert job.status == "removed"
    assert job.abort_reason == "via condor_rm (by user me)"
    assert job.holds[0].end == job.end
    assert job.end is not None
    assert job.phases(job.end)["held"] == 24 * 3600


def test_unfinished_job_runs_to_end_of_log() -> None:
    text = COMPLETED.split("040 (10.000.000) 2026-07-20 09:10:40")[0]
    jobs, log_end = build_jobs(read_events(text.splitlines()))
    [job] = jobs
    assert log_end is not None

    assert job.status == "running"
    assert not job.finished
    assert job.phases(log_end)["executing"] == pytest.approx(19 * 60 + 20)


def test_new_attempt_without_end_event_marks_previous_lost() -> None:
    text = """\
001 (1.000.000) 2026-07-20 08:00:00 Job executing on host: <5.6.7.8:9618>
...
001 (1.000.000) 2026-07-20 09:00:00 Job executing on host: <5.6.7.9:9618>
...
"""
    [job] = jobs_from(text)

    assert [run.outcome for run in job.runs] == ["lost", None]
    assert job.runs[0].host == "5.6.7.8"
    assert job.submit is None
    assert job.status == "running"


def test_resubmitted_id_is_a_separate_job() -> None:
    text = """\
000 (1.000.000) 2026-07-20 08:00:00 Job submitted from host: <1.2.3.4:9618>
...
009 (1.000.000) 2026-07-20 08:05:00 Job was aborted.
...
000 (1.000.000) 2026-08-20 08:00:00 Job submitted from host: <9.9.9.9:9618>
...
"""
    first, second = jobs_from(text)

    assert first.status == "removed"
    assert first.abort_reason == "no reason given"
    assert second.status == "idle"


def test_disconnects_counted() -> None:
    text = """\
022 (1.000.000) 2026-07-20 08:00:00 Job disconnected, attempting to reconnect
...
024 (1.000.000) 2026-07-20 08:00:05 Job reconnection failed
...
"""
    [job] = jobs_from(text)

    assert (job.disconnects, job.reconnect_failures) == (1, 1)
