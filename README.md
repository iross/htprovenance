# htprovenance

Provenance capture and querying for HTCondor jobs and the artifacts they produce.

Split out of [iross/MLDAG](https://github.com/iross/MLDAG), which now depends on
this package for the provenance half of its job instrumentation while keeping
DAG generation, monitoring and reporting on its own side.

## Installing

```bash
uv add htprovenance

# Or from a pinned git tag
uv add "htprovenance @ git+https://github.com/iross/htprovenance.git@v0.1.0rc1"
```

Dependencies are deliberately minimal — `pyyaml`, `typer`, and `htcondor` (Linux
only) — so this installs cleanly inside a job sandbox without pulling in the
plotting/dataframe stack that DAG generation and reporting need.

## What it does

Provenance is captured from three independent places and merged into one SQLite
database keyed by `(schedd, cluster_id, proc_id)`:

- **Submit side.** `htprovenance-pre` / `htprovenance-post` run as DAGMan
  `SCRIPT PRE`/`POST` and emit `job.submitted` / `job.completed` / `job.failed`
  NDJSON events. `htprovenance-log-monitor` runs as a DAGMan `SERVICE`, tailing
  the HTCondor event log for lifecycle transitions the PRE/POST pair can't see
  (`job.executing`, transfer start/stop, evictions, resource usage).
- **Execute side, zero config.** Once this package is installed in the job's
  Python environment, a `.pth` hook fires at interpreter startup, detects
  `$_CONDOR_JOB_AD`, and records site/hardware/software context plus the job's
  submit-time ClassAd attributes — no code required in the training script. See
  `htprovenance/autocapture.py`. On the access point, DAGMan and its `SERVICE`
  nodes are recorded as `dagman.started` / `service.started` in
  `dagman-<DAGMan cluster>.ndjson` instead.
- **After the fact.** `htprovenance-query db enrich-history` backfills from
  `condor_history`; `htprovenance-query db enrich-jobad` mirrors the in-job
  capture into the same table; a raw event log can be scanned directly for jobs
  that were never instrumented at all.

## Run IDs for jobs outside a generated DAG

The execute-side capture files its `job.assigned` event under a `run_id`,
resolved from the job's environment and ClassAd:

1. `PROVENANCE_RUN_ID`, if set. mldag's generated DAGs set it.
2. `JobBatchName`, if set. Submits that share a batch name share a `run_id`.
   A hand-written DAG gets DAGMan's default batch name
   (`<dagfile>+<DAGMan cluster>`), so its nodes group per DAG run.
3. `cluster-<ClusterId>` otherwise: one `condor_submit` is one run.

Events written inside a job (`job.assigned` and the checkpoint watcher's
`epoch.*` events) go to that job's own `<run_id>.<cluster>.<proc>.ndjson`.
Output transfer replaces a same-named file in the directory it returns to, so
with one shared `<run_id>.ndjson` each finishing job would overwrite the
events of the jobs before it, and the access point's own events for the run.
The access point's DAGMan scripts and log monitor keep appending to
`<run_id>.ndjson`; `db build` and `htprovenance-query events <run_id>` read
both. The file name has unsafe characters in the `run_id` replaced with `_`
and is capped in length; the `run_id` inside each event keeps the original
text, and `db build` reads it from there.

The event also records `schedd` (taken from `GlobalJobId`), since a
`ClusterId` is only unique per access point.

For cases 2 and 3 the file is written at the top level of the job's sandbox
(unless `$PROVENANCE_LOG_DIR` says otherwise), because HTCondor's default
output transfer returns new top-level files but not new subdirectories.
Tested on CHTC's ap2001, 2026-11-04: without `transfer_output_files`, a
top-level file came back and `output/provenance/` did not. So:

- With default output transfer, the `.ndjson` files land in the job's
  submit directory (its `initialdir`) next to its other outputs. Load them with
  `htprovenance-query db build --event-dir <that directory>`.
- If the job lists `transfer_output_files`, add the file to it, e.g.
  `transfer_output_files = results.csv, $(batch_name).$(ClusterId).$(ProcId).ndjson`
  when `batch_name` is set (and contains only letters, digits, `.`, `_` and
  `-`, so the file name isn't altered), or
  `cluster-$(ClusterId).$(ClusterId).$(ProcId).ndjson` when it isn't.

mldag's jobs (which set `PROVENANCE_RUN_ID`) write their per-job file under
`output/provenance/`, which their `transfer_output_files = output` brings back.

## File lineage: hashing inputs and outputs inside the job

HTCondor records the names of the files a job transfers, not their contents,
so a reused or overwritten name can't say which bytes a job read or wrote.
The job's sandbox is the one place that sees the bytes, so they are hashed
there.

**Python jobs with htprovenance installed need no changes.** The same
startup hook that records `job.assigned` hashes the job's inputs when its
first Python process starts, and its outputs each time one of its Python
processes exits. It prints nothing. Things to know:

- Hashing inputs delays the first Python process by the time it takes to
  read them (see the measurement below).
- Outputs are recorded as they stand when a Python process exits. A file
  the job script creates after its last Python process (`tar czf out.tgz
  results/`) is not hashed; add `htprovenance-hash outputs` as the script's
  last line for those.
- A file that existed when a Python process exited is recorded as an output
  even if the script deletes it afterwards.
- Nothing is recorded at exit for a process that is killed by a signal or
  calls `os._exit`.
- A file whose size and modification time are unchanged since the last
  recording is not read again.

To turn automatic hashing off for a job, for example one with very large
inputs, set `HTPROVENANCE_NO_FILE_HASHES` in its submit file. `job.assigned`
is still recorded, and `htprovenance-hash` still works if the script calls
it:

```
environment = "HTPROVENANCE_NO_FILE_HASHES=1"
```

Any other job records them from its script, with two added lines:

```bash
#!/bin/bash
htprovenance-hash inputs      # after inputs have arrived

./analyze --in raw.csv --out result.csv

htprovenance-hash outputs     # last, once outputs are written
```

Each call appends a `files.inputs` / `files.outputs` event, with a SHA-256,
size and role per file, to the job's own `<run_id>.<cluster>.<proc>.ndjson`.
The command always exits 0; a missing or unreadable file is recorded with
that status and reported on stderr.

With no arguments the file lists come from the job ad:

- `inputs`: every `transfer_input_files` entry under its sandbox name (a URL
  such as `osdf:///...` is the file it downloaded to; a directory is every
  file in it), the executable (role `executable`), and the container image
  (role `container`). An image file in the sandbox or on a readable path is
  hashed. Any other image is recorded by reference only, e.g.
  `docker://python:3.12-slim`: a tag can point at different images over
  time, so a reference does not pin the software.
- `outputs`: every `transfer_output_files` entry. When the job doesn't set
  it, every top-level file that is new or changed since the `inputs` call,
  which is what HTCondor's default output transfer returns. An output with a
  `transfer_output_remaps` entry or an `output_destination` also records the
  URL it is sent to.

Paths given on the command line replace the list from the job ad
(`htprovenance-hash outputs results/ model.pt`); the executable and container
are still recorded. Use this for files the job fetches or uploads itself.

A job without htprovenance installed can run the same code from the wheel,
with any Python 3.9 or later and no other packages: add the wheel to
`transfer_input_files` and call

```bash
PYTHONPATH=htprovenance-<version>-py3-none-any.whl python3 -m htprovenance.filehash inputs
```

Hashing reads every byte of every file, so it adds time in proportion to
the data. Two measurements on CHTC execute nodes (submitted from ap2002,
2026-11-16), each hashing a 2 GB file: 5.1 s on e4046 (about 400 MB/s) and
8.0 s on e2485 (about 256 MB/s). The file had just been written in the
job's sandbox, so it was probably served from memory; a large input read
from disk for the first time may hash slower.

`db build` files the hashes in the `file_edges` table, keyed by
`(schedd, cluster_id, proc_id, role, path)`. Files are matched by hash, so
jobs link up wherever one job's output is another's input, whatever the file
was called in each. Three queries read it; each takes a SHA-256, a local
file (hashed on the spot), or a name, transfer source or destination URL
recorded in the database, and each accepts `--db` and `--json`:

```bash
# Which job wrote this file, with which executable, container and environment
htprovenance-query files software result.csv

# The outputs of every job that read this file
htprovenance-query files downstream osdf:///chtc/staging/u/raw.csv

# The series of jobs that leads from one file to another
htprovenance-query files chain raw.csv report.pdf
```

A name recorded with more than one content hash is ambiguous; the error
lists the hashes so you can pass the one you mean. The environment
(`python`, `cuda`, `code_commit`, `htprovenance_version`) comes from the
job's `job.assigned` event, so it is only present when htprovenance is
installed in the job's Python environment.

## Installed packages: which versions a job ran with

A job with htprovenance installed also records the Python packages
installed in its environment, as seen by the first Python interpreter the
job starts. Many jobs share one environment, so the list is stored once per
distinct set, not once per job:

- The job's `job.assigned` event carries `package_set_hash` (a SHA-256 of
  the sorted `name==version` lines) and `package_count`.
- The list itself goes to `packages.<package_set_hash>.json`, written
  beside the job's NDJSON file. Its content depends only on the set, so
  jobs with the same environment return identical files that replace each
  other. A job that lists `transfer_output_files` needs to return this
  file the same way it returns its NDJSON.
- `db build` reads the list files from its `--event-dir` directories into
  the `package_sets` table.

`files software` shows the package count and the first 12 characters of the
set hash, so two outputs made with the same packages show the same value.
To see the packages, or what changed between two jobs:

```bash
# Every package and version in a job's environment
htprovenance-query packages show 8762378.0

# What the second job's environment changed, added or removed
htprovenance-query packages diff 8756942.0 8762378.0
```

A job is named `<cluster>.<proc>`, or `<schedd>#<cluster>.<proc>` when the
database holds the same cluster ID from more than one access point. A job
that runs more than one Python environment has only the first one recorded.

## CLI

| Command | Purpose |
|---|---|
| `htprovenance-pre` | DAGMan `SCRIPT PRE` hook — emits `job.submitted` |
| `htprovenance-post` | DAGMan `SCRIPT POST` hook — emits `job.completed`/`job.failed` |
| `htprovenance-log-monitor` | DAGMan `SERVICE` — tails the HTCondor event log |
| `htprovenance-query` | Build/query the provenance database; lineage and package lookups; scan and profile event logs |
| `htprovenance-repair` | Repair/backfill existing provenance data |
| `htprovenance-hash` | Run inside a job: record SHA-256 hashes of its input or output files |

## Configuring which ClassAd fields land in provenance

`htprovenance-post` captures a curated subset of each job's HTCondor ClassAd (from
`job_ad_file`) into the `job.completed`/`job.failed` provenance events. The
default mapping (used when no file is configured, or the configured file
doesn't exist) is:

| ClassAd attribute | Provenance field |
|---|---|
| `RemoteWallClockTime` | `wall_time_s` |
| `CPUsUsage` | `cpu_usage` |
| `MemoryUsage` | `peak_memory_mb` |
| `GPUsUsage` | `gpu_usage` |
| `GLIDEIN_ResourceName` | `resource_name` |
| `Arguments` | `arguments` |

To capture different or additional fields, add a `classad_fields_file` entry
to `Experiment.yaml` pointing at a YAML file (conventionally
`provenance_fields.yaml`) listing the attributes to extract:

```yaml
fields:
  RequestCpus: num_cpus_requested   # explicit rename
  Cmd                                # bare entry -> auto snake_case ("cmd")
```

The path is baked into the generated DAG at DAG-generation time (`mldag-gen`) (like
`--log-dir`), so it can't drift between runs — but you can edit the file's
*contents* at any time without regenerating the DAG. Some ClassAd attributes
(currently just `Environment`, which can carry secrets like a W&B API key)
are blocked outright; requesting one raises an error when the file is loaded.

## Inspecting jobs without the full provenance pipeline

Two commands work on jobs that were never instrumented with the PRE/POST
provenance scripts (a one-off batch, a hand-submitted `.dag`) — no run_id or
NDJSON events required. Both enrich opportunistically when related data is
available and silently fall back to bare cluster_id/no-op when it isn't:

```bash
# Duration, execute host/site, and resource usage straight from an event log
htprovenance-query scan metl.log

# Filter to specific clusters (repeatable; every proc of a matched cluster is kept)
htprovenance-query scan metl.log --cluster-id 12345 --cluster-id 12399

# Dump results into provenance.db's condor_history table (source='event_log')
# instead of/alongside printing them
htprovenance-query scan metl.log --db provenance.db

# Same, naming the schedd when the log doesn't (see below)
htprovenance-query scan metl.log --db provenance.db --schedd ap2002.chtc.wisc.edu

# Backfill provenance.db's condor_history table from HTCondor job history
# (final host, exit code, hold reasons, requested vs. used resources)
htprovenance-query db enrich-history --schedd <name>

# Mirror job.assigned events (jobad.py's in-job $_CONDOR_JOB_AD capture,
# emitted immediately at job start) into condor_history too
htprovenance-query db enrich-jobad

# Include job.assigned events captured before the schedd was recorded
htprovenance-query db enrich-jobad --schedd ap2002.chtc.wisc.edu
```

`scan` parses any HTCondor event log directly; if `--log-dir`/
`--provenance-log-dir` happen to point at a DAGMan provenance run's classad or
NDJSON directories, matching jobs are enriched with `run_id`/`job_name` too.
Jobs are keyed by `(schedd, cluster_id, proc_id)`: a `queue N` job array puts
many procs under one cluster, and a `ClusterId` is only unique per schedd, so
one database can hold jobs from several access points.

`scan` takes the schedd from the `alias=` host name in each job's submit event
(`Job submitted from host: <...&alias=ap2002.chtc.wisc.edu&...>`), which is the
schedd's name for a default schedd. `--schedd` sets it for every job instead.
Use it when the log has no submit events or no alias, or when your schedd's
name differs from its host name; otherwise `scan` and `enrich-history` rows
for the same job won't merge. `scan --db` refuses to write when any job is
left without a schedd.

`condor_history` holds rows from any of three sources — `db enrich-history`
(queried from HTCondor), `scan --db` (parsed from a raw event log), or
`db enrich-jobad` (mirrored from `job.assigned` events already in the `events`
table) — distinguished by its `source` column, since they can disagree and
none is definitively more current than the others. Writing from more than one
for the same `(schedd, cluster_id, proc_id)` never produces duplicate rows or a
clobber: a write merges column-by-column into any existing row (a column the
new write doesn't know about keeps its previous value), and `source` becomes
e.g. `condor_history,jobad` once both have contributed. `enrich-jobad`
deliberately never writes `remote_wall_clock_s`/`cpus_usage`/`memory_usage_mb`/
`gpus_usage`: the job ad is captured at submission, before the job has run,
so those fields would be near-zero placeholders rather than real usage — use
`enrich-history` or `scan` for those.

`db enrich-history` queries `condor_history` via the HTCondor Python bindings
(not the CLI) for every cluster_id already in `provenance.db` that belongs to
the schedd being queried: recorded on that schedd, or recorded with no schedd
at all (`log_monitor` events and older `job.assigned` events carry none). It
is safe to re-run — cluster_ids already enriched from that schedd are skipped
unless `--full-rescan` is passed. Requires `htcondor2` (Linux only).

Both enrich commands work from what `db build` (or `scan --db`) already put in
the database, so they exit with an error, and create nothing, when `--db`
names a file that doesn't exist or holds no events (`enrich-history` also
accepts `condor_history` rows from `scan --db`).

`job.assigned` events record the schedd from `GlobalJobId`. Events captured
before that have none; `enrich-jobad` skips them with a warning unless
`--schedd` supplies one.

## Profiling an event log

`htprovenance-query profile` reports where a batch of jobs spent its time, from any
HTCondor event log. It needs no instrumentation, database or HTCondor install, so it
runs on a laptop against a log copied off the access point:

```bash
htprovenance-query profile metl.log
htprovenance-query profile logs/                        # every *.log under a directory
htprovenance-query profile metl.log --cluster-id 12345 --top 20
```

The report covers:

- **Summary**: how many jobs finished over how long, from the first submission to the
  last event any job logged, and whether the jobs are `done` (all left the queue) or
  `still running` (some idle, running or held at the last event, so the span will grow).
  The per-cluster table shows the same span and state for each cluster.
- **Outcomes**: exit codes, signals, removals, and jobs still idle, running or held when
  the log ends, plus a per-cluster table when the log holds more than one cluster. A
  log reused across submissions holds every past cluster; `--cluster-id` narrows it.
- **Where the time went**: each job's turnaround split into queued, input transfer,
  executing, output transfer, held and other (an attempt's setup and teardown outside
  transfer and execution), summed and as median, p90 and max per job.
- **Slowest jobs**, with the same split, where each last ran, and how many attempts.
- **Resources**: requested against used for memory, disk, CPUs and GPUs, from the
  usage table in each termination event.
- **Where jobs ran**: completed and interrupted attempts per GPU model (or host when the
  slot has no GPU), with execution times.
- **Problems**: wall time lost to attempts that were evicted, held or removed, failed
  jobs, and the most common hold, eviction, error and removal reasons, with
  `slot@host` names masked so one failure on many machines counts together.

`scan` and `profile` read the log through the same reader (`htprovenance/event_log.py`).
`scan` keeps one flat record per job for the database; `profile` keeps every attempt and
hold with its timestamps (`htprovenance/job_history.py`). On a 2,550-job production log,
`job_history` agreed with `htcondor2.JobEventLog` on every job's submit and end times,
exit code or signal, removal, execution, hold and eviction counts, and memory figures.

Execution starts at whichever of the execute event and finished input transfer comes
later, since older HTCondor versions log execution before input transfer. An attempt
replaced by a new one with no eviction or termination in between is counted as `lost`,
and a `cluster.proc` reused by a later submission is counted as a separate job.

## Relationship to mldag

`mldag` depends on `htprovenance`, not the other way around. It bakes
`python -m htprovenance.pre/post/log_monitor` into the DAGs it generates, and
passes the installed `htprovenance` version into each job's environment as
`HTPROVENANCE_VERSION` so the job can install a matching copy of this package.

Because those `SCRIPT PRE/POST/SERVICE` lines are plain strings in a generated
`.dag` file rather than checked imports, a DAG generated against one module
layout keeps referring to it until the DAG is regenerated. Drain in-flight DAGs
before upgrading the submit-side install across a rename, and regenerate `.dag`
files rather than hand-editing them.

## Development

```bash
uv sync
uv run pytest tests/ -q
```
