"""Regenerate the original synthetic ONNX and tokenizer fixtures."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import onnx
from onnx import ModelProto, TensorProto, helper

BATCH = 64
WIDTH = 128
SEQUENCE = 6
DIMENSION = 3
ROOT = Path(__file__).resolve().parent


def save(name: str, model: ModelProto) -> None:
    onnx.checker.check_model(model)
    (ROOT / name).write_bytes(model.SerializeToString(deterministic=True))


def make_projection() -> None:
    weights = [
        1.0 if row == column else 0.125 if (row + 1) % WIDTH == column else 0.0
        for row in range(WIDTH)
        for column in range(WIDTH)
    ]
    graph = helper.make_graph(
        [helper.make_node("MatMul", ["features", "weights"], ["embedding"])],
        "datamorph_projection",
        [helper.make_tensor_value_info("features", TensorProto.FLOAT, [BATCH, WIDTH])],
        [helper.make_tensor_value_info("embedding", TensorProto.FLOAT, [BATCH, WIDTH])],
        [helper.make_tensor("weights", TensorProto.FLOAT, [WIDTH, WIDTH], weights)],
    )
    save(
        "projection.onnx",
        helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)], ir_version=9),
    )


def make_embedding() -> None:
    vocabulary = {"[PAD]": 0, "[UNK]": 1, "lamp": 2, "light": 3, "vendor": 4, "desk": 5}
    weights = [
        0.0,
        0.0,
        0.0,
        0.0,
        0.0,
        1.0,
        1.0,
        0.0,
        0.0,
        0.9,
        0.1,
        0.0,
        0.0,
        1.0,
        0.0,
        0.5,
        0.1,
        0.0,
    ]
    graph = helper.make_graph(
        [
            helper.make_node("Gather", ["weights", "input_ids"], ["tokens"]),
            helper.make_node("Cast", ["attention_mask"], ["mask_float"], to=TensorProto.FLOAT),
            helper.make_node("Unsqueeze", ["mask_float", "axes"], ["mask"]),
            helper.make_node("Mul", ["tokens", "mask"], ["embeddings"]),
        ],
        "datamorph_text_embeddings",
        [
            helper.make_tensor_value_info("input_ids", TensorProto.INT64, ["batch", SEQUENCE]),
            helper.make_tensor_value_info("attention_mask", TensorProto.INT64, ["batch", SEQUENCE]),
        ],
        [
            helper.make_tensor_value_info(
                "embeddings", TensorProto.FLOAT, ["batch", SEQUENCE, DIMENSION]
            )
        ],
        [
            helper.make_tensor("weights", TensorProto.FLOAT, [len(vocabulary), DIMENSION], weights),
            helper.make_tensor("axes", TensorProto.INT64, [1], [2]),
        ],
    )
    save(
        "embedding.onnx",
        helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)], ir_version=9),
    )
    tokenizer = {
        "version": "1.0",
        "truncation": None,
        "padding": None,
        "added_tokens": [],
        "normalizer": {"type": "Lowercase"},
        "pre_tokenizer": {"type": "WhitespaceSplit"},
        "post_processor": None,
        "decoder": None,
        "model": {"type": "WordLevel", "vocab": vocabulary, "unk_token": "[UNK]"},
    }
    (ROOT / "tokenizer.json").write_text(json.dumps(tokenizer, indent=2) + "\n", encoding="utf-8")


def artifact(name: str) -> dict[str, str]:
    return {"path": name, "sha256": hashlib.sha256((ROOT / name).read_bytes()).hexdigest()}


def main() -> None:
    make_projection()
    make_embedding()
    specs = [
        {
            "key": {"name": "text-fixture", "version": "1.0.0"},
            "graph": artifact("embedding.onnx"),
            "tokenizer": artifact("tokenizer.json"),
        },
        {
            "key": {"name": "projection-fixture", "version": "1.0.0"},
            "graph": artifact("projection.onnx"),
            "tokenizer": None,
        },
    ]
    (ROOT / "models.json").write_text(json.dumps(specs, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
