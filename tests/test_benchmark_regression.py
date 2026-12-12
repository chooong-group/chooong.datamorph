"""Verify the text benchmark and its gate through their command lines."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

BENCHMARKS = Path(__file__).resolve().parents[1] / "benchmarks"


@pytest.mark.skipif(sys.platform == "win32", reason="benchmark resource counters use POSIX")
def test_text_benchmark_checks_results_before_comparing_performance(tmp_path: Path) -> None:
    source, output = tmp_path / "input.ndjson", tmp_path / "output.ndjson"
    text = [sys.executable, str(BENCHMARKS / "text_formats.py")]
    data = ["ndjson", str(source)]
    options = ["--rows", "100", "--reject-every", "10"]
    environment = {**os.environ, "DATAMORPH_BENCHMARK_REVISION": "baseline"}
    subprocess.run([*text, "generate", *data, *options], env=environment, check=True)
    sample = subprocess.check_output(
        [*text, "measure", *data, str(output), *options], env=environment, text=True
    )
    measured = json.loads(sample)
    assert measured["rejected_rows"] == 10
    assert measured["output_rows"] == 90
    assert measured["exit_status"] == 0

    before, after = tmp_path / "before.jsonl", tmp_path / "after.jsonl"
    # Repeat a real worker result to exercise the gate with a known distribution.
    before.write_text(sample * 11, encoding="utf-8")
    candidate = {**measured, "revision": "candidate"}
    gate = [sys.executable, str(BENCHMARKS / "regression.py"), str(before), str(after), "--check"]
    after.write_text((json.dumps(candidate) + "\n") * 11, encoding="utf-8")
    assert subprocess.run(gate, capture_output=True, check=False).returncode == 0

    candidate["seconds"] *= 1.06
    after.write_text((json.dumps(candidate) + "\n") * 11, encoding="utf-8")
    regression = subprocess.run(gate, capture_output=True, text=True, check=False)
    assert regression.returncode == 1
    assert json.loads(regression.stdout)["seconds"]["stable_regression"] is True

    candidate["output_sha256"] = "0" * 64
    after.write_text((json.dumps(candidate) + "\n") * 11, encoding="utf-8")
    mismatch = subprocess.run(gate, capture_output=True, text=True, check=False)
    assert mismatch.returncode == 2
    assert "identical inputs, results, runtimes and limits" in mismatch.stderr
