"""Runs the tests on Databricks serverless (job unit_tests in databricks.yml).

Arguments: catalog.schema for the test tables (created and dropped by the tests), then pytest arguments.
"""
import os
import sys

import pytest

schema, *pytest_args = sys.argv[1:]
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.abspath("../src"))  # a task starts in the folder of its file
os.environ.update(TEST_SCHEMA=schema, TEST_FILES=f"/Volumes/{schema.replace('.', '/')}/files")
code = pytest.main(["-q", "-rs", "--tb=line", "--color=no", "-p", "no:cacheprovider", *pytest_args])
if code:
    raise SystemExit(f"tests failed: {int(code)}")
