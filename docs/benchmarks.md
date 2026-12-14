# Pipeline performance and qualification

## Compare two revisions

Use the same Python, Polars runtime, thread count, machine and filesystem
for both revisions. Install each wheel in its own environment. Generate a
shared input once. Use a fresh process and output directory for each run, with
one warm-up pair and at least ten measured pairs. Alternate execution order
to reduce the effect of warming caches and system load.

```bash
scratch=$(mktemp -d)
export POLARS_MAX_THREADS=1 POLARS_FORCE_PKG=32
"$baseline_python" benchmarks/text_formats.py generate ndjson "$scratch/input.ndjson" \
  --rows 2000000 --reject-every 100
for repeat in {0..10}; do
  order=(baseline candidate)
  if (( repeat % 2 )); then order=(candidate baseline); fi
  for name in "${order[@]}"; do
    if [[ $name == baseline ]]; then
      python=$baseline_python
      revision=$baseline_revision
    else
      python=$candidate_python
      revision=$candidate_revision
    fi
    output=$(mktemp -d "$scratch/output.XXXXXX")
    DATAMORPH_BENCHMARK_REVISION="$revision" "$python" benchmarks/text_formats.py \
      measure ndjson "$scratch/input.ndjson" "$output/result.ndjson" \
      --rows 2000000 --reject-every 100 >> "$scratch/$name.jsonl"
  done
done
"$candidate_python" benchmarks/regression.py \
  "$scratch/baseline.jsonl" "$scratch/candidate.jsonl" --check
```

Set the four shell variables for the two installed interpreters and their
commit SHAs. The worker verifies every published row and diagnostic, and
records input, result and diagnostic SHA-256 digests. The comparator
requires matching digests, row counts, runtimes and limits. It omits the
first sample per file and reports the median, standard deviation, P10 and
P90. With `--check`, a candidate P10 more than 5% above the baseline P90
for time, or 10% for peak RSS, fails the gate. Overlapping ranges need more
measurements on a quiet machine. Keep each accepted baseline explicitly.

The CI performance job builds its pinned baseline and the candidate on the
same runner, compares 100,000-row CSV and NDJSON workloads in both error modes
and retains the JSONL
samples. Update the baseline commit explicitly when accepting a change.

The reported process RSS includes imports. Linux workers in a private
cgroup v2 also record CPU quota, memory and swap limits, cgroup peak,
OOM kills and device I/O counters observed during execution. Cgroup memory
includes file cache. Linux RSS is converted from KiB and macOS RSS is
already in bytes. On Windows the text benchmark reads the process peak
working set in bytes. Linux-specific counters appear as JSON null when
they are unavailable.
[Windows process memory counters](https://learn.microsoft.com/windows/win32/api/psapi/ns-psapi-process_memory_counters)
An unsuccessful worker exits nonzero and produces no verified sample.
Retain its exit status and stderr alongside the JSONL.

### Representative workloads

| Workload | Parameters |
| --- | --- |
| Strict text I/O | CSV and NDJSON, 1 million clean records. Include `--reject-row` on clean input and cases with 0.1%, 1%, 10%, 50% and 100% invalid values by setting `--reject-every` to 1000, 100, 10, 2 and 1. Run the high-reject cases on 100,000 rows as well. |
| Parquet scale and width | Use the Parquet harness below at 1, 10 and 100 million narrow records and a wide binary payload sized above RAM. Pair a reused input with the cold-input cgroup probe. |
| Plugin evaluation | Compare increment at 100,000 and 5 million rows. Use both benchmark scopes, two Python batch sizes, and the same thread settings across backends. P0, Finance and Industry workloads cover multi-step Decimal, lookup, XML/UBL and EDIFACT processing. |
| Stateful operations | Qualify duplicate marking and removal with repeated keys across row groups, fixed `source.max_rows` or RAM limits, and ordered row counts. |
| Host and runtime | Run each comparison on one host. Repeat selected cases on ARM64 and x86-64, UInt32 and UInt64, and with one, two, four and eight Polars threads. For parallel throughput, use private destinations and fixed CPU and memory allocations. |

The direct Polars readers below are clean-input throughput references. Use
the same DataMorph strict reader at the baseline revision for comparisons
that require duplicate-key detection, exact type checks and row diagnostics.

## Checked increment plugin backends

On macOS 27.2.1 ARM64 with an Apple M5 Pro, CPython 3.13.14 and Polars 1.44.2
`UInt32` (four threads), each backend processed the same 5,000,000-row Parquet
input with nulls and 50 `Int64` overflows (10,453,577 input bytes). All three
used `reject_row`, the same Parquet checkpoint and result sinks, and an NDJSON
diagnostic sink. The baseline uses direct Polars expressions for the value
and issue mask under the same compiler and sinks.

Each measurement used a new process and reused the generated input. The
timer covers compilation, execution and publication. Verification of every
output value, row order and diagnostic followed the measurement. Throughput
and time are medians of three runs. Peak RSS is the range of the three
process high-water marks before verification.

| Backend | Seconds | Rows/s | Peak RSS MiB | Python callback row cap |
| --- | ---: | ---: | ---: | ---: |
| Direct Polars expression | 0.245 | 20,374,950 | 233.8–253.9 | — |
| Rust expression | 0.244 | 20,462,144 | 216.3–228.9 | — |
| Python batch | 0.468 | 10,680,087 | 210.5–231.1 | 16,384 |

Separate runs with `POLARS_VERBOSE=1` showed streaming Parquet scans,
`with-columns` nodes and file sinks for each backend. The observed plans
included checkpoint reads for counts, diagnostics and valid rows. Python
callbacks operate on slices within streaming chunks. The table covers
one narrow input on one machine.

Run with the DataMorph and external example wheels installed as described
in the [plugin guide](plugins.md#external-python-batches).

```bash
bench_dir=$(mktemp -d)
export POLARS_MAX_THREADS=4 POLARS_FORCE_PKG=32
python benchmarks/plugin_backends.py generate "$bench_dir/input.parquet"
for run in 1 2 3; do
  for backend in benchmark.polars.increment reference.rust.increment reference.python_batch.increment; do
    python benchmarks/plugin_backends.py measure "$bench_dir/input.parquet" "$backend"
  done
done
```

The default `--scope pipeline` measures compile, read, reject and publication.
Use `--scope compute` on an input that fits in memory to measure the compiled
value and mask expressions on preloaded data. Both scopes verify the overflow
mask and nullable result. Vary `--batch-size` for the Python backends.

For the mixed invoice workload, pass `--workload invoice` to both
`generate` and `measure`. The pipeline strips invoice references, parses
decimal amounts, calculates a 30-day due date and projects a field from
the routing struct. It uses the same checked increment stage for each
backend. A Python reference checks the text, decimal, date and struct
results outside the timer. These shared operations contribute to the
pipeline time. Use the scalar compute scope for isolated timing of the
backend stage.

On Linux ARM64, the installed wheel processed the same 100,000 invoice
rows in all four pipelines with one Polars thread, a 1 GiB cgroup and
zero swap. Python Batch and Bubblewrap used at most 8,192 rows per
callback. The result SHA-256 matched across the four backends. These
are medians over ten runs after one warm-up per backend.

| Backend | Seconds | Parent peak RSS MiB |
| --- | ---: | ---: |
| Direct Polars expression | 0.2453 | 155.85 |
| Rust expression | 0.2452 | 159.24 |
| Python batch | 0.2551 | 160.33 |
| Bubblewrap isolation | 0.8777 | 158.86 |

Parent RSS excludes the isolated workers. Their own cgroups limit each
worker to 256 MiB of memory with no swap.

To compare `benchmark.isolated.increment`, place
`benchmarks/increment_worker.py` at `/increment.py` in a dedicated Python
runtime tree. Pass `--bubblewrap`, `--runtime`, `--cgroup` and, if needed,
`--worker-python`. The [sandbox guide](plugins.md#isolated-batch-plugins)
describes the Linux namespace and cgroup requirements. The compute
measurement includes IPC serialization and worker launch.

## Earlier engine benchmarks

Engine revision `b81fc4eab08409835c0e2296d66731ad0c497a9a`. The host was an
Apple M5 Pro (18 cores, 64 GiB RAM) with an APPLE SSD AP1024Z. The comparison
ran on macOS ARM64 with CPython 3.13.14. The limited runs used an ARM64 Debian
12 Docker Desktop VM with CPython 3.13.18 and an ext4 Docker volume on the same
SSD. Both used locked Polars 1.44.2.

## CSV and NDJSON streaming

The text benchmark generates a deterministic integer ID, a string to cast to
`Int64` and a 256-byte ASCII payload per row. Source and result use the same
format in each run. Abort runs process 1,000,000 valid records. Reject runs
process 2,000,000 records, including 20,000 invalid casts, and write an NDJSON
diagnostic file. Each worker verifies the published rows, order, values and
diagnostic positions with Python's standard-library readers after measuring.

Single measured runs at revision `e2e3ebe` on macOS ARM64, CPython 3.13.14 and Polars 1.44.2
`UInt32` with four Polars threads. The timer includes configuration, compilation,
processing and publication. Input generation and independent verification
are outside the timer. The runs reused inputs generated on the local
filesystem. Peak RSS is for the worker process. Staging sizes are logical file
bytes measured every 10 ms with the Parquet harness sampler. Total staging
includes the result and diagnostic files. The checkpoint column is scratch
space beyond those files.

| Format | Mode | Input MB | Seconds | Rows/s | Input MB/s | Peak RSS MiB | Total staging MiB | Checkpoint MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | Abort | 271.8 | 1.56 | 640,889 | 174.2 | 127.3 | 264.9 | 0 |
| CSV | Reject | 545.7 | 3.35 | 597,015 | 162.9 | 635.7 | 770.5 | 266.3 |
| NDJSON | Abort | 304.8 | 2.59 | 386,421 | 117.8 | 141.0 | 284.0 | 0 |
| NDJSON | Reject | 611.7 | 5.32 | 375,694 | 114.9 | 629.1 | 806.5 | 266.3 |

```bash
bench_dir=$(mktemp -d)
export POLARS_MAX_THREADS=4
for format in csv ndjson; do
  uv run --frozen --no-sync python benchmarks/text_formats.py generate "$format" \
    "$bench_dir/abort.$format" --rows 1000000
  uv run --frozen --no-sync python benchmarks/text_formats.py measure "$format" \
    "$bench_dir/abort.$format" "$bench_dir/abort-out.$format" --rows 1000000
  uv run --frozen --no-sync python benchmarks/text_formats.py generate "$format" \
    "$bench_dir/reject.$format" --rows 2000000 --reject-every 100
  uv run --frozen --no-sync python benchmarks/text_formats.py measure "$format" \
    "$bench_dir/reject.$format" "$bench_dir/reject-out.$format" --rows 2000000 --reject-every 100
done
```

### Wide records under a memory limit

The probe at revision `7c7513a` used 192 valid records in each text format, with a
zero-based ID and a 7 MiB string of ASCII `Z` characters per record. Each
source was 1.31 GiB. One `core.cast` step converted the ID from `String` to
`Int64`. The ARM64 Linux workers used Polars 1.44.2 and two Polars threads.
Docker set equal `--memory` and `--memory-swap` values, with `memory.swap.max`
confirmed at zero. Independent readers verified every ID and payload in
order. The report counted 192 input and output records in each run, with zero
rejects and zero cgroup OOM kills.

| Source → output | Mode | RAM cap MiB | Worker peak RSS MiB |
| --- | --- | ---: | ---: |
| CSV → CSV | Abort | 512 | 329.8 |
| NDJSON → NDJSON | Abort | 512 | 409.6 |
| CSV → Parquet | Abort | 1,024 | 549.5 |
| NDJSON → Parquet | Reject | 1,024 | 592.2 |
| NDJSON → NDJSON | Reject | 1,024 | 637.9 |

### Width-based Parquet row groups

The CSV source had 4,000,000 rows with a zero-based ID and 290 ASCII `z`
characters per row (1,194,888,901 input bytes). The NDJSON source reused the
192-row fixture with 7 MiB per payload (1,409,291,026 input bytes). Both
workers ran `reject_row` with the ID cast, a Parquet checkpoint and a
Parquet result. The ARM64 Linux containers used Polars 1.44.2, two Polars
threads, `--memory=1g --memory-swap=1g` and no network. The cgroup reported a
1 GiB memory limit, zero swap allowance and zero OOM kills. Independent
PyArrow reads verified the result IDs and payloads and counted the
checkpoint and result row groups. Footer bytes exclude the eight-byte trailer.

| Input | Checkpoint groups / footer bytes | Result groups / footer bytes | Max rows per group | Worker peak RSS MiB |
| --- | ---: | ---: | ---: | ---: |
| Narrow CSV | 489 / 220,268 | 489 / 140,233 | 8,192 | 220.2 |
| Wide NDJSON | 96 / 42,113 | 96 / 27,026 | 2 | 775.0 |

Both cgroups reached 1,024 MiB peak including filesystem cache. The table
reports measured runs on the stated inputs.

## Comparison with direct Polars

The source contained 1,000,000 rows, 16 row groups (16,960–65,536 rows,
327,415–1,339,874 uncompressed bytes per group), 3,672,789 physical bytes and
19,866,378 uncompressed Parquet bytes. Inputs include padded and unpadded
signed numbers and genuine nulls. Both variants used two threads, the UInt32
runtime, Zstandard and 8,192-row sink groups.

Each worker process timed configuration/plan construction through Parquet
publication. Data generation, imports and output verification ran outside the
timer. Each variant had one warm-up and five measured runs in alternating
order. Process peak RSS is `getrusage(RUSAGE_SELF).ru_maxrss`, in bytes on
macOS and reported here in MiB. It includes imports.

| Variant | Median | Rows/s | Median peak RSS | Highest peak RSS |
| --- | ---: | ---: | ---: | ---: |
| DataMorph | 43.691 ms | 22,887,878 | 109.67 MiB | 110.39 MiB |
| Direct Polars | 38.896 ms | 25,709,446 | 100.41 MiB | 101.72 MiB |
| DataMorph relative to Polars | +12.3% | −11.0% | +9.2% | +8.5% |

All 12 output files passed independent Arrow checks against the same ordered
expected values, row count and schema. Every output was 2,076,110 bytes.
Both plans use one scan and one native keyed sink. DataMorph also does
Pydantic validation, registry binding, per-step schema checks, source and
destination checks and generic issue-key construction. The comparison includes
those costs and does not isolate their individual contributions.

```bash
uv sync --frozen
run_dir=$(mktemp -d)
POLARS_FORCE_PKG=32 POLARS_MAX_THREADS=2 uv run --frozen --no-sync \
  --with pyarrow==24.0.0 python benchmarks/parquet_engine.py \
  baseline "$run_dir/rows" --repeats 5
```

## Review revision

Engine revision `505a32f6b199001a7fbcae2f2bb9ba4907197e19` distinguishes null
issue masks from true masks in the native partition key. The same
one-million-row harness, hardware, runtime and sink settings were used on
macOS 27.2.1. The host was busier during this repeat. The standalone rerun
measured 140.910 ms and 113.88 MiB for DataMorph, and 127.375 ms and 101.58 MiB
for direct Polars, with one warm-up and five measurements per variant.

To compare engine revisions under the same load, a second series alternated
the review base (`97f9fe3`), the corrected code and direct Polars on the same
input file. Each variant ran once to warm up and five times for measurement,
in its own process. This used the harness's `measure` command with the
matching engine source on `PYTHONPATH` and the same installed native runtime.

| Variant | Median | Observed range | Rows/s | Median peak RSS | Highest peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| DataMorph before review | 98.004 ms | 76.949–143.451 ms | 10,203,639 | 112.47 MiB | 114.92 MiB |
| DataMorph after review | 86.064 ms | 79.829–104.344 ms | 11,619,322 | 113.45 MiB | 114.70 MiB |
| Direct Polars | 79.505 ms | 75.605–169.821 ms | 12,577,792 | 102.00 MiB | 103.16 MiB |

The corrected engine's median was 8.2% slower and its median peak RSS was
11.2% higher than direct Polars in the paired series. The overlapping time
ranges and the loaded host limit conclusions about the timing difference
between engine revisions. Arrow verified the schema, order, values and counts
of each output in both repeats.

The `POLARS_VERBOSE=1` runtime trace showed one `multi-scan[parquet]`, one
reader and one keyed Parquet sink in the benchmark. The `true` plus `null`
regression case also executed one input scan before the contract error.

## Out-of-core runs

Each worker ran in a fresh cgroup v2 with `memory.max=1073741824` (1 GiB),
`memory.swap.max=0`, one Polars thread, UInt64 indices, one prefetched row
group and one in-flight sink batch. For these runs the harness requested
eviction of the input file's cached pages before timing. Device I/O is the
difference in cgroup `io.stat`; a result-only `fsync` occurs outside the timer
to account for its dirty pages. The process RSS includes mapped input pages
and can exceed the cgroup's accounted peak. The verifier ran separately under
the same memory and swap limits and checked every row in Arrow batches of up
to 8,192 rows, including the 256-byte binary payload.

| File | Rows | Physical bytes | Uncompressed bytes | Row groups | Rows/group | Uncompressed bytes/group |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Smaller source | 5,600,000 | 1,477,780,590 | 1,566,919,717 | 342 | 13,056–16,384 | 3,648,854–4,593,791 |
| Smaller output | 5,600,000 | 1,468,542,907 | 1,544,693,002 | 684 | 4,864–8,192 | 1,341,751–2,259,672 |
| Larger source | 11,200,000 | 2,955,557,591 | 3,133,838,902 | 684 | 9,728–16,384 | 2,718,813–4,593,791 |
| Larger output | 11,200,000 | 2,937,078,798 | 3,089,390,152 | 1,368 | 1,536–8,192 | 427,985–2,259,672 |
| Late-invalid source | 5,600,000 | 1,477,780,599 | 1,566,919,713 | 342 | 13,056–16,384 | 3,648,850–4,593,791 |

| Run | Time | Rows/s | Input MB/s | cgroup peak / process peak (MiB) | Device read bytes | Device written bytes | Peak staging bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Smaller | 8.684 s | 644,837 | 170.2 | 1,024 / 1,000 | 1,482,047,488 | 1,475,764,224 | 1,468,542,907 |
| Larger | 9.791 s | 1,143,877 | 301.9 | 1,024 / 1,046 | 2,959,822,848 | 2,943,696,896 | 2,937,078,798 |
| Invalid final row | 5.242 s | — | 281.9 | 1,024 / 1,011 | 1,482,047,488 | 1,421,352,960 | ≥1,464,482,171 sampled |

The final invalid value returned `CAST_INVALID` and left neither a destination
nor a staging directory. Aborted staging was sampled every 10 ms. For a
successful run the final file size gives the staging peak directly. The
hard link publishes the same blocks. If a target is being replaced, budget
for the old target as well.

The initial multiplexer implementation hit the cgroup limit with wide inputs.
Its writer branch could buffer behind the reduction branch. The final physical
trace shows one `multi-scan[parquet]`, native projection and expression nodes,
and one `io-sink[partition-keyed[parquet]]`. The successful larger run reported
one partition, one opened output and zero forced closes. A UInt64 key selects
the first failing rule on a row or the valid partition. The file-path callback
receives one key per partition and aborts before opening a file for an invalid
key. The completion callback gets sink metadata, including the row count.
The file data stays in native code. The device totals match one input pass
and one staged output, plus filesystem overhead.
[Locked Polars multiplexer source](https://github.com/pola-rs/polars/blob/py-1.44.2/crates/polars-stream/src/nodes/multiplexer.rs)

## Index-width boundary

A 9,829,436-byte Parquet with 4,294,967,297 nullable String rows and 4,097
row groups exercised both locked runtimes. UInt32 rejected the input with a
Polars `ComputeError` before publication. UInt64 ran the full strip/cast
pipeline in 55.266 s with two Polars threads, 5 GiB of cgroup RAM and no swap.
The cgroup peaked at 3,671,838,720 bytes and process RSS at 3,357,400 KiB.
A 2 GiB pilot hit the cgroup limit.

Both report counts were 4,294,967,297. The independent Parquet footer check
confirmed that count, an Int64 column and 4,294,967,297 nulls across 524,289
row groups. The output was 115,921,107 bytes. This highly compressible fixture
tests row counters. The physical-size runs are measured separately above.

For the reject engine, a five-row checkpoint test offset the native UInt64
row index to 4,294,967,294. It verified the stored diagnostic indices
4,294,967,294, 4,294,967,296 and 4,294,967,298 across source row groups.

## Reproduce the limited runs

From a clean checkout, build a Linux worker with the locked runtime and PyArrow
for dataset creation and verification. Use a scratch volume on the drive under
test.

```bash
context=$(mktemp -d)
git archive HEAD | tar -x -C "$context"
docker build -t datamorph-bench:local -f - "$context" <<'DOCKERFILE'
FROM rust:1.95.0-bookworm AS rust
FROM python:3.13-bookworm
COPY --from=rust /usr/local/cargo /usr/local/cargo
COPY --from=rust /usr/local/rustup /usr/local/rustup
COPY --from=ghcr.io/astral-sh/uv:0.11.21 /uv /usr/local/bin/uv
ENV CARGO_HOME=/usr/local/cargo RUSTUP_HOME=/usr/local/rustup PATH="/usr/local/cargo/bin:$PATH"
WORKDIR /app
COPY . .
RUN uv sync --frozen --no-dev --extra big-index && \
    uv pip install --python .venv/bin/python pyarrow==24.0.0
ENTRYPOINT ["/app/.venv/bin/python", "/app/benchmarks/parquet_engine.py"]
DOCKERFILE

scratch=/mnt/benchmark/datamorph
mkdir -p "$scratch"/{small,large,late}
export DATAMORPH_BENCHMARK_REVISION=$(git rev-parse HEAD)

bench() {
    local memory=$1
    shift
    docker run --rm --network none --memory "$memory" --memory-swap "$memory" \
      -e POLARS_FORCE_PKG=64 -e POLARS_MAX_THREADS=1 \
      -e POLARS_ROW_GROUP_PREFETCH_SIZE=1 -e POLARS_INFLIGHT_SINK_MORSEL_LIMIT=1 \
      -e POLARS_MEMORY_PREFETCH=no_prefetch \
      -e POLARS_VERBOSE="${POLARS_VERBOSE:-0}" -e DATAMORPH_BENCHMARK_REVISION \
      --mount "type=bind,source=$scratch,target=/data" datamorph-bench:local "$@"
}

bench 1g generate /data/small/input.parquet --rows 5600000 \
  --row-group-size 16384 --payload-bytes 256
bench 1g generate /data/large/input.parquet --rows 11200000 \
  --row-group-size 16384 --payload-bytes 256
bench 1g generate /data/late/input.parquet --rows 5600000 \
  --row-group-size 16384 --payload-bytes 256 --invalid-last

for size in small large late; do
    bench 1g describe "/data/$size/input.parquet"
done
for size in small large; do
    bench 1g measure engine "/data/$size/input.parquet" "/data/$size/out.parquet" --require-limit
    bench 1g describe "/data/$size/out.parquet"
    bench 1g verify "/data/$size/input.parquet" "/data/$size/out.parquet" \
      --min-input-bytes 1073741825
done
bench 1g measure engine /data/late/input.parquet /data/late/out.parquet \
  --require-limit --expect-abort
```

## Reject-row qualification

The benchmark fixture gives every row a 512-byte deterministic binary payload
and sends every fourth row through its cast rule successfully. Three rows
per four produce a single `CAST_INVALID` event each. The verifier checks the
driver's report against the source footer, reads the result and compares every
valid row and payload. Diagnostic verification uses a bitmap to require every
rejected index exactly once regardless of file order.

Revision `0337dbf35a98cdc61d7f06f4c30dba11063792b1` ran on the Apple M5 Pro
host with 64 GiB of RAM and an ext4 Docker volume. The ARM64 Debian 12.15
worker used CPython 3.13.18, Polars 1.44.2 with UInt64 indices, one Polars
thread, one prefetched row group and one in-flight sink batch. The macOS host
reported 1,107.50 MiB of swap in use. Each worker had its own cgroup with
swap disabled.

The 1 GiB probe read a 1,244,113,487-byte Parquet with 2,400,000 rows. All
reports returned 600,000 output rows, 1,800,000 rejected rows and 1,800,000
`CAST_INVALID` events. Arrow verified the ordered 310,777,698-byte result in
each profile and the Parquet diagnostic records. The NDJSON verifier checked
the same event set with the standard library JSON decoder.

| Probe profile | Time | Input rows/s | Input MB/s | cgroup peak / process peak (MiB) | Device read bytes | Device written bytes | Peak staging bytes (sampled) | Parquet scans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Counts | 4.900 s | 489,841 | 253.9 | 1,024 / 1,028 | 4,212,690,944 | 1,563,418,624 | 1,556,280,483 | 3 |
| Parquet diagnostics | 4.101 s | 585,216 | 303.4 | 1,024 / 1,069 | 4,889,812,992 | 1,565,954,048 | 1,558,608,517 | 4 |
| NDJSON diagnostics | 4.106 s | 584,470 | 303.0 | 1,024 / 1,065 | 4,886,290,432 | 1,868,349,440 | 1,851,840,641 | 4 |

The extra staging peak was 1,245,502,785 bytes per profile. Parquet and NDJSON
diagnostics occupied 2,328,034 and 305,166,667 bytes respectively. Each trace
shows one source reader feeding the checkpoint writer. The count reduction
then reads the single mask column. The result reader projects four columns,
and the diagnostic reader projects the mask and index. No multiplexer appears
in these plans. The additional checkpoint reads account for the higher
device traffic. These are individual runs.

Use the `bench` function above. Start with a 2.4-million-row probe and a
1 GiB cgroup with swap disabled. Run the workers sequentially on the same
input, in a directory created for the benchmark.

```bash
set -e
probe=$(mktemp -d "$scratch/reject-probe.XXXXXX")
p="/data/${probe##*/}"
bench 1g generate "$p/input.parquet" --rows 2400000 \
  --row-group-size 16384 --payload-bytes 512 --reject
POLARS_VERBOSE=1 bench 1g measure reject-counts "$p/input.parquet" "$p/counts.parquet" \
  --require-limit > "$probe/counts.json" 2> "$probe/counts.trace"
bench 1g verify-reject reject-counts "$p/input.parquet" "$p/counts.parquet"
POLARS_VERBOSE=1 bench 1g measure reject-parquet "$p/input.parquet" "$p/out.parquet" \
  --errors "$p/errors.parquet" --require-limit > "$probe/parquet.json" 2> "$probe/parquet.trace"
bench 1g verify-reject reject-parquet "$p/input.parquet" "$p/out.parquet" \
  --errors "$p/errors.parquet"
POLARS_VERBOSE=1 bench 1g measure reject-ndjson "$p/input.parquet" "$p/json-out.parquet" \
  --errors "$p/errors.ndjson" --require-limit > "$probe/ndjson.json" 2> "$probe/ndjson.trace"
bench 1g verify-reject reject-ndjson "$p/input.parquet" "$p/json-out.parquet" \
  --errors "$p/errors.ndjson"
rg -c '^\[MultiScanTaskInit\]: 1 sources, reader name: parquet' "$probe"/*.trace
```

### Single-file 120 GB run

Run this separately from CI. The qualification requires one Parquet input
with at least 120,000,000,000 bytes of file length and allocated data on the
benchmark filesystem. The `capacity` command scales the measured probe input,
result, error file and extra checkpoint space with 5% headroom. It rejects
insufficient capacity on the target filesystem. When the target lives in a
VM disk image, also check the physical space available to that image. Budget
separately for any files being kept from other runs.

The probe projected 288,154,856,035 bytes including headroom. The ext4 volume
had 853,375,086,592 bytes free. The physical host had 336,486,674,432 bytes
free before generation. The generated input occupied 121,819,394,048
allocated bytes, with a file length of 121,819,378,188 bytes and 14,344 row
groups.

| Profile | Time | Input rows/s | Input MB/s | cgroup peak / process peak (MiB) | Device read bytes | Device written bytes | Peak staging bytes (sampled) | Parquet scans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet diagnostics | 382.820 s | 613,866 | 318.2 | 3,072 / 3,092 | 488,358,637,568 | 152,636,899,328 | 152,613,324,443 | 4 |

The extra checkpoint peaked at 121,955,142,402 bytes. The result occupied
30,429,927,882 bytes and the error file occupied 228,254,159 bytes. The report
accounted for 235,000,000 input rows, 58,750,000 output rows, 176,250,000
rejected rows and 176,250,000 events, all with code `CAST_INVALID`.
A separate 3 GiB, zero-swap worker verified every ordered result and binary
payload with Arrow. It also checked the diagnostic schema, all event fields
and exact index multiplicity using a 29,375,000-byte bitmap.

The timed run uses a 3 GiB cgroup with swap disabled, and reports total bytes
for private files and extra checkpoint bytes sampled every 10 ms. Hard-link
publication shares the staged file's data blocks. Device I/O comes from
`io.stat`. The timer ends before flushing the two published files for write
accounting. Files removed during execution can release dirty pages before
they reach the device. Process RSS includes resident memory-mapped pages and
may exceed the cgroup's accounted peak.

```bash
bench 1g capacity "$p/parquet.json" /data
df -k "$scratch"
big=$(mktemp -d "$scratch/reject-120gb.XXXXXX")
q="/data/${big##*/}"
bench 3g generate "$q/input.parquet" --rows 235000000 \
  --row-group-size 16384 --payload-bytes 512 --reject
bench 3g describe "$q/input.parquet" | tee "$big/input.json"
python -c 'import json, sys; d = json.load(sys.stdin); assert min(d["physical_bytes"], d["allocated_bytes"]) >= 120_000_000_000' < "$big/input.json"
POLARS_VERBOSE=1 bench 3g measure reject-parquet "$q/input.parquet" "$q/out.parquet" \
  --errors "$q/errors.parquet" --require-limit > "$big/parquet.json" 2> "$big/parquet.trace"
bench 3g verify-reject reject-parquet "$q/input.parquet" "$q/out.parquet" \
  --errors "$q/errors.parquet" --min-input-bytes 120000000000
rm "$big/out.parquet" "$big/errors.parquet"
```

For comparison with counts alone, reuse `"$q/input.parquet"`. Run
`measure reject-counts` and `verify-reject reject-counts` with the same
memory and minimum-input-size arguments. Remove their result after verification.

## P0 business calendars and currency conversion

A Linux ARM64 container on macOS ARM64 ran the four Core operations in one
Parquet pipeline with `reject_row`. Each input contains a unique 128-byte
payload per row and uses 1,024 synthetic directed rates. Every 997th row
uses an unknown currency. The worker had one Polars 1.44.2 thread, UInt32
indices, a 512 MiB cgroup limit and zero swap. The 4-million-row input file
was 600,881,964 bytes. Dataset creation ran separately from measurement.

| Input rows | Diagnostic sink | Time | cgroup peak | Sampled peak staging bytes |
| --- | --- | --- | --- | --- |
| 250,000 | Off | 0.508 s | 184.9 MiB | 2,292,351 |
| 250,000 | Parquet | 0.625 s | 185.2 MiB | 2,403,758 |
| 4,000,000 | Off | 8.263 s | 512.0 MiB | 40,441,073 |
| 4,000,000 | Parquet | 8.639 s | 512.0 MiB | 39,772,118 |

The verifier checked every result against independent Gregorian and Decimal
reference values, including order and payload. The large result kept
3,995,987 of 4,000,000 rows. The Parquet diagnostic file contained 4,013
distinct original row positions with code `CURRENCY_UNKNOWN`.
The cgroup includes filesystem cache. Process RSS also counts resident
memory-mapped pages and peaked at about 553 MiB in the large runs.
The reported peak staging bytes are logical file sizes sampled every 10 ms.

Build `datamorph-bench:local` from the current checkout as described under
[Reproduce the limited runs](#reproduce-the-limited-runs). The following
commands generate separate inputs and start each worker in a new cgroup.

```bash
scratch=$(mktemp -d)
p0_run() {
    local memory=$1
    shift
    docker run --rm --network none --memory "$memory" --memory-swap "$memory" \
      -e POLARS_FORCE_PKG=32 -e POLARS_MAX_THREADS=1 \
      -e POLARS_ROW_GROUP_PREFETCH_SIZE=1 -e POLARS_INFLIGHT_SINK_MORSEL_LIMIT=1 \
      -e POLARS_MEMORY_PREFETCH=no_prefetch \
      --mount "type=bind,source=$scratch,target=/data" --workdir /app \
      --entrypoint /app/.venv/bin/python datamorph-bench:local -m benchmarks.p0_plugins "$@"
}

for rows in 250000 4000000; do
    mkdir -p "$scratch/$rows"/{without,with}
    p0_run 2g generate "/data/$rows/without" --rows "$rows"
    ln "$scratch/$rows/without/input.parquet" "$scratch/$rows/with/input.parquet"
    p0_run 512m measure "/data/$rows/without" --rows "$rows"
    p0_run 512m measure "/data/$rows/with" --rows "$rows" --diagnostics
done
```

## P1 Finance historical rates

The benchmark runs the exponent lookup, amount validation and historical
conversion through the bundled finance plugins. It uses a full inline
snapshot of 16,384 synthetic directed quotes for 128 codes over 128 days.
The Linux ARM64 worker used Polars 1.44.2 with UInt32 indices, one Polars
thread, a 512 MiB cgroup memory limit and zero swap. The generated inputs
contain no wide payload columns. The 10-million-row input occupied
171,691,121 bytes. Dataset creation ran separately from measurement.

| Rows | Missing rate frequency | Diagnostic sink | Time | cgroup peak | Sampled peak staging bytes |
| --- | --- | --- | --- | --- | --- |
| 100,000 | Every 997th | Off | 0.454 s | 135.6 MiB | 900,175 |
| 100,000 | Every 997th | Parquet | 0.452 s | 133.5 MiB | 798,527 |
| 1,000,000 | Every 997th | Off | 2.854 s | 187.5 MiB | 9,274,653 |
| 1,000,000 | Every 997th | Parquet | 2.897 s | 195.4 MiB | 9,669,145 |
| 1,000,000 | Every 5th | Off | 2.679 s | 196.4 MiB | 9,420,316 |
| 1,000,000 | Every 5th | Parquet | 3.948 s | 187.1 MiB | 9,571,215 |
| 10,000,000 | Every 997th | Off | 25.886 s | 468.5 MiB | 96,184,657 |
| 10,000,000 | Every 997th | Parquet | 26.750 s | 477.8 MiB | 96,817,106 |

Each run verified counts, preserved order, amount, date and snapshot
version against an independent Decimal reference. The large input
produced 10,031 rejected rows. The Parquet diagnostic file contained
10,031 distinct original record indices with `FX_RATE_MISSING`.
The timer includes compilation, snapshot binding and output publication.
The cgroup peak includes filesystem cache. Staging sizes are logical file
sizes sampled every 10 ms.

Use the `datamorph-bench:local` image from
[Reproduce the limited runs](#reproduce-the-limited-runs).

```bash
scratch=$(mktemp -d)
finance_run() {
    local memory=$1
    shift
    docker run --rm --network none --memory "$memory" --memory-swap "$memory" \
      -e POLARS_FORCE_PKG=32 -e POLARS_MAX_THREADS=1 \
      -e POLARS_ROW_GROUP_PREFETCH_SIZE=1 -e POLARS_INFLIGHT_SINK_MORSEL_LIMIT=1 \
      -e POLARS_MEMORY_PREFETCH=no_prefetch \
      --mount "type=bind,source=$scratch,target=/data" --workdir /app \
      --entrypoint /app/.venv/bin/python datamorph-bench:local \
      -m benchmarks.finance_plugins "$@"
}

for profile in 100000:997 1000000:997 1000000:5 10000000:997; do
    rows=${profile%:*}
    interval=${profile#*:}
    data="/data/$rows-$interval"
    finance_run 2g generate "$data" --rows "$rows" --invalid-every "$interval"
    finance_run 512m measure "$data/without" --input "$data/input.parquet" \
      --rows "$rows" --invalid-every "$interval"
    finance_run 512m measure "$data/with" --input "$data/input.parquet" \
      --rows "$rows" --invalid-every "$interval" --diagnostics
done
```

## XML and EDIFACT orders

The worker reads and writes Parquet through the bundled industry plugins. The XML run validates the UBL 2.1
XSD and then extracts the order. The EDIFACT run parses the D.96A ORDERS
profile. Each input has one generated order per row. Valid XML documents
have about 633 bytes with one line or 4,142 bytes with 16 lines. The
corresponding EDIFACT messages have about 112 or 621 bytes. The rejection
interval determines how many rows contain a small invalid document.

The Linux ARM64 worker used Python 3.13, Polars 1.44.2 with UInt32 indices,
and zero swap. The timer includes plan compilation, parsing, output and
publication. Input generation and result verification run separately from
the timer. MB/s uses the total UTF-8 bytes from the input column, divided by
elapsed time and by one million. The cgroup peak includes filesystem cache.

| Format | Rows | Order lines | Reject every | Threads / batch cap | RAM limit | Diagnostics | Seconds | Input MB/s | Peak MiB | Staging bytes |
| --- | ---: | ---: | ---: | --- | ---: | --- | ---: | ---: | ---: | ---: |
| XML | 100,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Off | 4.037 | 15.64 | 264.3 | 1,071,530 |
| XML | 100,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Parquet | 4.062 | 15.54 | 267.6 | 1,002,347 |
| XML | 1,000,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Off | 39.748 | 15.91 | 512.0 | 10,136,608 |
| XML | 1,000,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Parquet | 39.843 | 15.87 | 512.0 | 10,142,284 |
| XML | 10,000,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Parquet | 399.563 | 15.85 | 512.0 | 103,472,843 |
| XML | 100,000 | 16 | 5 | 1 / 2,048 | 512 MiB | Off | 18.870 | 17.56 | 512.0 | 1,492,565 |
| XML | 100,000 | 16 | 5 | 1 / 2,048 | 512 MiB | Parquet | 18.832 | 17.60 | 512.0 | 1,524,035 |
| XML | 100,000 | 16 | 5 | 4 / 257 | 1 GiB | Parquet | 24.271 | 13.65 | 1,024.0 | 1,524,035 |
| EDIFACT | 100,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Off | 2.327 | 4.76 | 144.5 | 679,307 |
| EDIFACT | 100,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Parquet | 2.351 | 4.71 | 144.2 | 682,804 |
| EDIFACT | 1,000,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Off | 23.195 | 4.82 | 320.9 | 7,023,820 |
| EDIFACT | 1,000,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Parquet | 23.214 | 4.82 | 316.2 | 7,005,934 |
| EDIFACT | 10,000,000 | 1 | 997 | 1 / 2,048 | 512 MiB | Parquet | 238.085 | 4.74 | 512.0 | 70,972,549 |
| EDIFACT | 100,000 | 16 | 5 | 1 / 2,048 | 512 MiB | Off | 9.717 | 5.13 | 340.4 | 810,736 |
| EDIFACT | 100,000 | 16 | 5 | 1 / 2,048 | 512 MiB | Parquet | 9.926 | 5.02 | 351.1 | 841,955 |
| EDIFACT | 100,000 | 16 | 5 | 4 / 257 | 1 GiB | Parquet | 10.003 | 4.98 | 606.1 | 885,771 |

For both formats, the verifier checks original row positions, order IDs,
dates, item IDs, quantities and units for every retained row. It checks the
error codes and every rejected position when the diagnostic sink is enabled.
The 16-line run rejected exactly 20,000 rows per format. Its output and
sorted diagnostic records matched across both tested thread and batch
configurations. The 16-line XML run with four threads and batch cap 257 was
killed by the cgroup at 512 MiB and completed at 1 GiB. One thread with a
2,048-row cap completed the same input at 512 MiB.
The 10-million-row inputs occupied 6,455,365,314 bytes for XML and
1,249,594,911 bytes for EDIFACT on disk. Each run retained 9,989,969 rows
and verified 10,031 diagnostic records.

### Run the Industry benchmark

For an installed wheel on a native host, run the full-directory path with
a local verified D.96A archive. This profile validates complete interchanges,
compares the line total and extracts every supplier item identifier.
`--host-measurement` records process metrics without requiring a private
Linux cgroup. The native wheel jobs publish this profile's raw JSON so the
platform's counters and checksum can be inspected with its result.

On Linux ARM64 with one Polars thread and a 1 GiB cgroup, the full
directory pipeline processed 100,000 interchanges in 17.63 seconds,
rejected all 101 invalid inputs and verified every retained item ID.
Process peak RSS was 177.7 MiB and the cgroup peaked at 421.5 MiB.

```bash
scratch=$(mktemp -d)
python -E -m benchmarks.industry_plugins generate "$scratch" \
  --format edifact-directory --rows 100000
python -E -m benchmarks.industry_plugins measure "$scratch" \
  --format edifact-directory --rows 100000 --host-measurement --diagnostics \
  --edifact-archive /srv/edifact/96A/original.zip
```

Use the `datamorph-bench:local` image from
[Reproduce the limited runs](#reproduce-the-limited-runs). Set `scratch` to
an empty writable directory on the drive under test.

```bash
scratch=$(mktemp -d)
industry_run() {
    local memory=$1 threads=$2
    shift 2
    docker run --rm --network none --memory "$memory" --memory-swap "$memory" \
      -e POLARS_FORCE_PKG=32 -e POLARS_MAX_THREADS="$threads" \
      -e POLARS_ROW_GROUP_PREFETCH_SIZE=1 -e POLARS_INFLIGHT_SINK_MORSEL_LIMIT=1 \
      -e POLARS_MEMORY_PREFETCH=no_prefetch \
      --mount "type=bind,source=$scratch,target=/data" --workdir /app \
      --entrypoint /app/.venv/bin/python datamorph-bench:local \
      -m benchmarks.industry_plugins "$@"
}

for format in xml edifact; do
    for profile in 100000:1:997 1000000:1:997 100000:16:5; do
        IFS=: read -r rows lines interval <<< "$profile"
        data="/data/$format-$rows-$lines-$interval"
        args=(--format "$format" --rows "$rows" --lines "$lines" --invalid-every "$interval")
        industry_run 2g 1 generate "$data" "${args[@]}"
        industry_run 512m 1 measure "$data/without" --input "$data/input.parquet" "${args[@]}"
        industry_run 512m 1 measure "$data/with" --input "$data/input.parquet" "${args[@]}" --diagnostics
        if [ "$lines" = 16 ]; then
            industry_run 1g 4 measure "$data/parallel" --input "$data/input.parquet" "${args[@]}" \
              --batch-size 257 --diagnostics
        fi
    done
    data="/data/$format-10000000-1-997"
    industry_run 2g 1 generate "$data" --format "$format" --rows 10000000
    industry_run 512m 1 measure "$data/with" --input "$data/input.parquet" \
      --format "$format" --rows 10000000 --diagnostics
done
```
