"""Increment fixture for the isolated backend benchmark, using the batch IPC."""

import json
import sys
from typing import Final

MAX: Final = (1 << 63) - 1


def main() -> None:
    header = json.loads(sys.stdin.readline())
    if header["version"] != 1 or header["plugin"] != "benchmark.isolated.increment":
        raise ValueError("unexpected IPC header")
    values: list[int | None] = []
    invalid: list[bool] = []
    for _, line in zip(range(header["rows"]), sys.stdin, strict=True):
        value = json.loads(line)["value"]
        if value is not None and type(value) is not int:
            raise ValueError("expected a nullable integer")
        invalid.append(value == MAX)
        values.append(value + 1 if value is not None and value < MAX else None)
    sys.stdout.write(
        json.dumps(
            {
                "version": 1,
                "row_ids": list(range(len(values))),
                "values": values,
                "masks": [invalid],
            }
        )
    )


if __name__ == "__main__":
    main()
