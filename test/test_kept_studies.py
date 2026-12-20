"""Runs every study sheet in input/Studies once, as a new user would.
Not part of the default run; use: pytest test -m studies"""
import pathlib
import subprocess
import sys

import pandas as pd
import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
STUDIES = ROOT / "input" / "Studies"
SHEETS = sorted(p.relative_to(STUDIES).as_posix() for p in STUDIES.rglob("*.xlsx"))


@pytest.mark.studies
@pytest.mark.parametrize("study", SHEETS)
def test_study_runs(study, tmp_path):
    siteName = pathlib.Path(study).stem
    run = subprocess.run([sys.executable, "src/SiteMain2.py", "-s", study, "-mc", "1", "-or", str(tmp_path), "-sn", siteName],
                         cwd=ROOT, capture_output=True, text=True)
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-3000:]
    summaries = list(tmp_path.glob(f"{siteName}/MC_*/parquet/Summary/SimSummary"))
    assert summaries, "no SimSummary written"
    assert (pd.read_parquet(summaries[0])["total"] > 0).any(), "no emissions in SimSummary"
