"""Import and shared-namespace contract for the package scaffold."""

from importlib.machinery import EXTENSION_SUFFIXES
from importlib.util import find_spec
from pathlib import Path

import pytest

import chooong
import chooong.datamorph
import chooong.datamorph.rust


def test_native_module_is_importable() -> None:
    assert chooong.datamorph.rust.__file__ is not None
    assert any(chooong.datamorph.rust.__file__.endswith(suffix) for suffix in EXTENSION_SUFFIXES)


def test_shared_namespace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sibling = tmp_path / "chooong" / "_datamorph_test_sibling"
    sibling.mkdir(parents=True)
    (sibling / "__init__.py").write_text(
        '"""Synthetic sibling distribution."""\n', encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    assert chooong.__spec__ is not None
    assert chooong.__spec__.origin is None
    spec = find_spec("chooong._datamorph_test_sibling")
    assert spec is not None
    assert spec.origin == str(sibling / "__init__.py")
    assert find_spec("chooong.datamorph.rust") is not None
