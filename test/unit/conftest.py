import os
import pytest


@pytest.fixture(autouse=True, scope="module")
def _runFromThisFolder():
    """These tests open their data with paths relative to this folder, some of them in
    setUpClass, so change folder once per module, before any class-level setup."""
    with pytest.MonkeyPatch.context() as mp:
        mp.chdir(os.path.dirname(__file__))
        yield
