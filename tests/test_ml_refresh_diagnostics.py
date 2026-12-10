import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))


def test_module_not_found_diagnostics_keep_stack_and_module_without_exception_text():
    from ml_refresh import failure_diagnostics

    secret_like_text = "credential-value-must-not-be-stored"
    try:
        raise ModuleNotFoundError(secret_like_text, name="missing_research_package")
    except ModuleNotFoundError as exc:
        details = failure_diagnostics(exc)

    assert details["exception_type"] == "ModuleNotFoundError"
    assert details["missing_module"] == "missing_research_package"
    assert details["traceback_frames"][-1]["function"] == (
        "test_module_not_found_diagnostics_keep_stack_and_module_without_exception_text"
    )
    assert secret_like_text not in repr(details)


def test_ml_runtime_imports_from_training_script_sys_path():
    # Reproduce `python tools/ml_refresh.py`: script execution exposes tools/
    # and src/, but not necessarily the project root as an import location.
    code = f"""
import sys
from pathlib import Path
root = Path({str(ROOT)!r})
excluded = {{root.resolve(), (root / "src").resolve(), (root / "tools").resolve()}}
sys.path[:] = [str(root / "tools"), str(root / "src")] + [
    item for item in sys.path if Path(item or ".").resolve() not in excluded
]
import haise_hunter.ml_runtime as runtime
assert runtime.ROOT.resolve() == root.resolve()
assert str(root) in sys.path
"""
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr[-1000:]
