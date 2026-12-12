"""Project WGS 84 longitude and latitude to Web Mercator metres."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame({"lon": [13.4, 10.0, None], "lat": [52.5, 86.0, 0.0]})
    plugin = "geo.coordinates.transform"
    step = {
        "id": "project",
        "plugin": plugin,
        "inputs": {"x": "lon", "y": "lat"},
        "output": "web_mercator",
        "params": {
            "source": {"crs": "EPSG:4326", "axis_order": "longitude_latitude", "unit": "degree"},
            "target": {"crs": "EPSG:3857", "axis_order": "easting_northing", "unit": "metre"},
        },
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        errors = root / "issues.ndjson"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": [step],
                "sink": {"format": "parquet", "path": root / "output.parquet"},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": errors},
                },
            }
        )
        registry = PluginRegistry.with_core(
            allowed_external_ids={plugin},
            trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file)["web_mercator"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
