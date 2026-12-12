"""Contract coverage for the subprocess protocol used by isolated plugins."""

import subprocess
import sys
from pathlib import Path
from typing import Final

import polars as pl
import pytest
from pydantic import BaseModel

from chooong.datamorph import DataMorphError, Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginBackend, PluginKind, PluginManifest, PluginRegistry
from chooong.datamorph.sandbox import isolated_plugin

WORKER: Final = """
import json, sys
header = json.loads(sys.stdin.readline())
records = [json.loads(line) for line in sys.stdin]
assert header['version'] == 1 and header['rows'] == len(records)
result = {'version': 1, 'row_ids': list(range(len(records))),
          'values': [1 + record['value'] for record in records], 'masks': []}
if header['params']['invalid']:
    result['row_ids'] = [row_id + 1 for row_id in result['row_ids']]
print(json.dumps(result))
"""


class Params(BaseModel):
    invalid: bool


def worker(payload: bytes) -> bytes:
    return subprocess.run(
        [sys.executable, "-I", "-c", WORKER],
        input=payload,
        stdout=subprocess.PIPE,
        check=True,
        timeout=5,
    ).stdout


def test_isolated_plugin_stages_valid_records_and_rejects_invalid_ipc(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"value": [2, 4]}).write_parquet(source)
    manifest = PluginManifest(
        "example.isolated",
        1,
        PluginKind.EXPRESSION,
        PluginBackend.PYTHON_BATCH,
        Params,
        ("value",),
        True,
        True,
        True,
        False,
    )
    registry = PluginRegistry([isolated_plugin(manifest, pl.Int64(), execute=worker)])

    def plan(*, invalid: bool) -> Pipeline:
        return Pipeline(
            PipelineConfig.model_validate(
                {
                    "schema_version": 1,
                    "source": {"format": "parquet", "path": source},
                    "sink": {"format": "parquet", "path": output, "overwrite": True},
                    "execution": {"allow_python_batch": True},
                    "steps": [
                        {
                            "id": "increment",
                            "plugin": manifest.name,
                            "inputs": {"value": "value"},
                            "output": "value",
                            "params": {"invalid": invalid},
                        }
                    ],
                }
            ),
            registry,
        )

    plan(invalid=False).compile().run()
    assert pl.read_parquet(output)["value"].to_list() == [3, 5]
    original = output.read_bytes()
    with pytest.raises(DataMorphError):
        plan(invalid=True).compile().run()
    assert output.read_bytes() == original
