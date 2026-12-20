"""Guards against problems that reached main before: unresolved merge-conflict markers, study
sheets whose formula cells have no saved value (a sheet saved by a script instead of Excel, which
the engine then reads as blanks), requirements.txt and pyproject.toml drifting apart, and modules
that no longer import."""
import pathlib
import re
import subprocess
import sys
import tomllib
import zipfile
from xml.etree import ElementTree

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
TEXT_SUFFIXES = {".py", ".md", ".rst", ".txt", ".csv", ".json", ".toml", ".yaml", ".yml", ".cfg", ".ini", ".bat", ".cmd", ".sh"}
STUDY_SHEETS = sorted((ROOT / "input" / "Studies").rglob("*.xlsx"))


def trackedFiles():
    try:
        out = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    return [ROOT / p for p in out.decode().split("\0") if p]


def test_no_merge_conflict_markers():
    found = []
    for path in trackedFiles():
        if path.suffix.lower() not in TEXT_SUFFIXES and path.name not in {"Dockerfile", ".gitignore"}:
            continue
        with open(path, encoding="utf-8", errors="replace") as f:
            for n, line in enumerate(f, 1):
                if line.startswith(("<<<<<<< ", ">>>>>>> ")) or line.rstrip("\r\n") == "=======" and path.suffix != ".rst":
                    found.append(f"{path.relative_to(ROOT)}:{n}")
    assert not found, "merge-conflict markers: " + ", ".join(found)


@pytest.mark.parametrize("sheet", STUDY_SHEETS, ids=lambda p: str(p.relative_to(ROOT / "input" / "Studies")))
def test_formula_cells_have_saved_values(sheet):
    """Excel saves each formula's last result in <v>. A script (e.g. openpyxl) writes no <v> or an
    empty <v />; only a text result (t="str") may legitimately be empty."""
    ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    missing = []
    with zipfile.ZipFile(sheet) as z:
        for name in z.namelist():
            if not re.fullmatch(r"xl/worksheets/sheet\d+\.xml", name):
                continue
            for c in ElementTree.fromstring(z.read(name)).iterfind(".//m:sheetData/m:row/m:c", ns):
                if c.find("m:f", ns) is None:
                    continue
                v = c.find("m:v", ns)
                if v is None or (not v.text and c.get("t") != "str"):
                    missing.append(f"{name.split('/')[-1]}!{c.get('r')}")
    assert not missing, f"{len(missing)} formula cells without a saved value, e.g. {missing[:5]}"


def test_requirements_match_pyproject():
    """requirements.txt (the README's pip route) and pyproject.toml (Poetry, Docker) list the same packages and ranges."""
    req = {l.split("#")[0].strip().replace(" ", "") for l in open(ROOT / "requirements.txt") if l.split("#")[0].strip()}
    proj = {d.replace(" ", "") for d in tomllib.load(open(ROOT / "pyproject.toml", "rb"))["project"]["dependencies"]}
    assert req == proj, f"only in requirements.txt: {sorted(req - proj)}; only in pyproject.toml: {sorted(proj - req)}"


def test_every_src_module_imports():
    """A module broken by a deleted dependency fails here instead of sitting unnoticed, as
    src/utilities/FluidFlowVerification.py did on main. One subprocess, so imports cannot affect
    the other tests."""
    src = ROOT / "src"
    names = sorted(".".join(p.relative_to(src).with_suffix("").parts) for p in src.rglob("*.py")
                   if p.name != "__init__.py" and "__pycache__" not in p.parts)
    script = ("import importlib, sys\n"
              "sys.path.insert(0, 'src')\n"
              "failed = []\n"
              "for name in sys.argv[1:]:\n"
              "    try:\n"
              "        importlib.import_module(name)\n"
              "    except BaseException as e:\n"
              "        failed.append(f'{name}: {type(e).__name__}: {e}')\n"
              "print('\\n'.join(failed))\n"
              "sys.exit(1 if failed else 0)\n")
    run = subprocess.run([sys.executable, "-c", script, *names], cwd=ROOT, capture_output=True, text=True)
    assert run.returncode == 0, f"modules that do not import:\n{run.stdout}{run.stderr[-2000:]}"
