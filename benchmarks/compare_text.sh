#!/usr/bin/env bash
# Compare two installed package trees using the same interpreter and runner.
set -euo pipefail

if [[ $# != 6 ]]; then
    echo "Usage: $0 PYTHON BASE_SITE BASE_SHA CANDIDATE_SITE CANDIDATE_SHA RESULTS" >&2
    exit 2
fi

python=$1
base_site=$2
base_sha=$3
candidate_site=$4
candidate_sha=$5
results=$6
benchmarks=$(cd "$(dirname "$0")" && pwd)
mkdir "$results"
export POLARS_MAX_THREADS=1 POLARS_FORCE_PKG=32

run_workload() {
    local format=$1 mode=$2
    local prefix="$results/$format-$mode"
    local source="$prefix.$format"
    local options=(--rows 100000)
    if [[ "$mode" == reject ]]; then options+=(--reject-every 100); fi
    PYTHONPATH="$candidate_site" "$python" "$benchmarks/text_formats.py" generate \
        "$format" "$source" "${options[@]}"
    for repeat in {0..10}; do
        order=(baseline candidate)
        if (( repeat % 2 )); then order=(candidate baseline); fi
        for variant in "${order[@]}"; do
            site=$candidate_site revision=$candidate_sha
            if [[ "$variant" == baseline ]]; then site=$base_site revision=$base_sha; fi
            output="$prefix-$variant-$repeat.$format"
            samples="$prefix-$variant.jsonl"
            PYTHONPATH="$site" DATAMORPH_BENCHMARK_REVISION="$revision" \
                "$python" "$benchmarks/text_formats.py" measure \
                "$format" "$source" "$output" "${options[@]}" >> "$samples"
            rm "$output"
            if [[ "$mode" == reject ]]; then rm "$output.errors.ndjson"; fi
        done
    done
}

status=0
for format in csv ndjson; do
    for mode in abort reject; do
        run_workload "$format" "$mode"
        prefix="$results/$format-$mode"
        "$python" "$benchmarks/regression.py" \
            "$prefix-baseline.jsonl" "$prefix-candidate.jsonl" --check \
            > "$prefix-summary.json" || status=$?
        cat "$prefix-summary.json"
    done
done
exit "$status"
