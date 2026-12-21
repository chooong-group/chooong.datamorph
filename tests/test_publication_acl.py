"""Verify publication ACLs using native platform inspection tools."""

import subprocess
import sys
from pathlib import Path

import pytest

from chooong.datamorph import ExecutionPlan, ExecutionReport, Pipeline, PipelineConfig
from chooong.datamorph.adapters.checkpoints import Diagnostics
from chooong.datamorph.adapters.resources import RunBudget

if sys.platform == "win32":
    from ctypes import POINTER, WinDLL, WinError, byref, c_void_p, create_string_buffer
    from ctypes.wintypes import BOOL, DWORD, LPCWSTR
    from struct import unpack_from

    def win_raw_dacl(path: Path) -> list[bytes]:
        # Get-Acl uses .NET's CommonAcl, which sorts otherwise identical
        # explicit entries by SID. Read the self-relative descriptor directly.
        read = WinDLL("advapi32", use_last_error=True).GetFileSecurityW
        read.argtypes = (LPCWSTR, DWORD, c_void_p, DWORD, POINTER(DWORD))
        read.restype = BOOL
        length = DWORD()
        read(str(path), 4, None, 0, byref(length))
        if not length.value:
            raise WinError()
        descriptor = create_string_buffer(length.value)
        if not read(str(path), 4, descriptor, length.value, byref(length)):
            raise WinError()
        dacl_offset = int(unpack_from("<I", descriptor, 16)[0])
        assert dacl_offset > 0
        count = int(unpack_from("<H", descriptor, dacl_offset + 4)[0])
        offset = dacl_offset + 8
        entries: list[bytes] = []
        for _ in range(count):
            size = int(unpack_from("<H", descriptor, offset + 2)[0])
            ace = descriptor[offset : offset + size]
            entries.append(bytes((ace[0], ace[1] & ~0x10)) + ace[2:])
            offset += size
        return entries


pytestmark = pytest.mark.skipif(
    sys.platform not in ("darwin", "win32"), reason="macOS and Windows ACL regression"
)


def compile_plan(
    parent: Path, *, overwrite: bool = False, manifest: Path | None = None, legacy: bool = False
) -> ExecutionPlan:
    source = parent / "source.csv"
    source.write_text("id\n1\nbad\n2\n", encoding="utf-8")
    raw: dict[str, object] = {
        "schema_version": 1,
        "source": {
            "format": "csv",
            "path": source,
            "schema": [{"name": "id", "dtype": "Int64"}],
        },
        "steps": [],
        "sink": {
            "format": "parquet",
            "path": parent / "output.parquet",
            "overwrite": overwrite,
        },
        "error_handling": {
            "action": "reject_row",
            "sink": {
                "format": "ndjson",
                "path": parent / "errors.ndjson",
                "overwrite": overwrite,
            },
        },
    }
    if manifest is not None:
        raw["publication"] = {"manifest": manifest, "overwrite": overwrite}
    pipeline = Pipeline(PipelineConfig.model_validate(raw))
    return pipeline.build_plan() if legacy else pipeline.compile()


def mac_acl(path: Path) -> list[str]:
    result = subprocess.run(
        ["/bin/ls", "-lde", str(path)],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    return result.stdout.splitlines()[1:]


def win_read_acl(path: Path, command: str) -> str:
    # Quote a literal PowerShell path and never evaluate the file's contents.
    literal = "'" + str(path).replace("'", "''") + "'"
    result = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            f"$ErrorActionPreference='Stop'; $acl = Get-Acl -LiteralPath {literal}; {command}",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=20,
    )
    return result.stdout.strip()


def access_acl(path: Path) -> list[str]:
    return (
        mac_acl(path)
        if sys.platform == "darwin"
        else win_read_acl(path, "$acl.GetSecurityDescriptorSddlForm('Access')").splitlines()
    )


def set_acl(path: Path) -> None:
    if sys.platform == "darwin":
        args = ["/bin/chmod", "+a", "everyone allow read", str(path)]
    else:
        args = ["icacls.exe", str(path), "/inheritance:d", "/grant:r", "*S-1-5-32-545:(R)"]
    subprocess.run(args, check=True, capture_output=True, timeout=10)


def assert_private(path: Path) -> None:
    if sys.platform == "darwin":
        assert mac_acl(path) == []
    else:
        principals = win_read_acl(
            path,
            "$acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier])"
            " | ForEach-Object { $_.IdentityReference.Value }",
        )
        assert set(principals.splitlines()) == {"S-1-3-4", "S-1-5-18"}


def test_new_files_and_staging_do_not_inherit_public_acl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform == "darwin":
        args = [
            "/bin/chmod",
            "+a",
            "everyone allow read,file_inherit,directory_inherit",
            str(tmp_path),
        ]
    else:
        args = ["icacls.exe", str(tmp_path), "/grant", "*S-1-5-32-545:(OI)(CI)(RX)"]
    subprocess.run(args, check=True, capture_output=True, timeout=10)
    write = ExecutionPlan.write_staged

    def inspect(
        plan: ExecutionPlan,
        staged: Path,
        diagnostics: Diagnostics | None,
        scratch: Path | None,
        budget: RunBudget,
    ) -> ExecutionReport:
        assert_private(staged.parent)
        assert diagnostics is not None
        assert_private(diagnostics.path.parent)
        return write(plan, staged, diagnostics, scratch, budget)

    monkeypatch.setattr(ExecutionPlan, "write_staged", inspect)
    report = compile_plan(tmp_path, legacy=True).run()
    assert report.error_file is not None
    assert_private(report.output_file)
    assert_private(report.error_file)


def test_overwrite_preserves_explicit_result_and_diagnostic_acls(tmp_path: Path) -> None:
    output = tmp_path / "output.parquet"
    error = tmp_path / "errors.ndjson"
    for path in (output, error):
        path.write_text("previous result", encoding="utf-8")
        set_acl(path)
    expected = [access_acl(output), access_acl(error)]
    assert all(expected)
    report = compile_plan(tmp_path, overwrite=True).run()
    assert [access_acl(output), access_acl(error)] == expected
    assert (report.input_rows, report.rejected_rows) == (3, 1)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows inherited access ACL")
def test_windows_overwrite_preserves_inherited_access_entries(tmp_path: Path) -> None:
    for action, principal in (
        ("/grant", "*S-1-5-32-545:(OI)(CI)(RX)"),
        ("/deny", "*S-1-5-32-546:(OI)(CI)(W)"),
    ):
        subprocess.run(
            ["icacls.exe", str(tmp_path), action, principal],
            check=True,
            capture_output=True,
            timeout=10,
        )
    output = tmp_path / "output.parquet"
    output.write_text("previous result", encoding="utf-8")
    entries = (
        "$acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier])"
        " | ForEach-Object { '{0}:{1}:{2}' -f $_.IdentityReference.Value,"
        " $_.AccessControlType, [int]$_.FileSystemRights }"
    )
    expected = win_read_acl(output, entries).splitlines()
    assert any(line.startswith("S-1-5-32-545:Allow:") for line in expected)
    assert any(line.startswith("S-1-5-32-546:Deny:") for line in expected)
    if sys.platform == "win32":
        ordered_acl = win_raw_dacl(output)
        compile_plan(tmp_path, overwrite=True).run()
        assert win_raw_dacl(output) == ordered_acl


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS generation ACL")
def test_generation_manifest_preserves_macos_acl(tmp_path: Path) -> None:
    manifest = tmp_path / "latest.json"
    first = compile_plan(tmp_path, manifest=manifest).run()
    assert_private(first.output_file)
    assert_private(manifest)
    set_acl(manifest)
    expected = mac_acl(manifest)
    compile_plan(tmp_path, overwrite=True, manifest=manifest).run()
    assert mac_acl(manifest) == expected
