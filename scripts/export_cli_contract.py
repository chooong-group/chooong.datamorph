"""Refresh the native CLI's versioned JSON schema export from the Python contract."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from chooong.datamorph import PipelineConfig
from chooong.datamorph.plugins import PluginRegistry
from chooong.datamorph_specialized.edifact_directory import load_d96a


def export(archive: Path, destination: Path) -> None:
    registry = PluginRegistry.with_core(
        pseudonymization_key=bytes(range(32)),
        edifact_directory=load_d96a(archive),
    )
    schema = PipelineConfig.model_json_schema()
    schemas = {
        plugin_id: registry.manifest(plugin_id).params_model.model_json_schema()
        for plugin_id in registry.plugin_ids
        if plugin_id != "reference.python_batch.increment"
    }
    parameters = ",\n".join(
        f"    {json.dumps(name)}: {json.dumps(value, sort_keys=True)}"
        for name, value in schemas.items()
    )
    destination.write_text(
        '{\n  "pipeline": '
        + json.dumps(schema, sort_keys=True, indent=2).replace("\n", "\n  ")
        + ',\n  "parameters": {\n'
        + parameters
        + "\n  }\n}\n",
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="pinned UNECE D.96A archive")
    parser.add_argument("destination", type=Path)
    arguments = parser.parse_args()
    export(arguments.archive, arguments.destination)


if __name__ == "__main__":
    main()
