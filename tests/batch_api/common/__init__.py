"""Shared helpers of the batch API tests (tests/batch_api)."""
import importlib.util
from pathlib import Path

SUITE = Path(__file__).resolve().parents[1]


def suite(path):
    """A test's module by its file, e.g. suite("Correct/correct.py") (the folders are not packages)."""
    p = SUITE / path
    spec = importlib.util.spec_from_file_location(p.stem, p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m
