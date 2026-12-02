"""Milestone 10: the test report."""

from retail_warehouse.test_report import read_junit, to_markdown

JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest" tests="3">
  <testcase classname="tests.test_stage" name="test_a" time="0.10"/>
  <testcase classname="tests.test_marts" name="test_b" time="12.5"><failure message="boom"/></testcase>
  <testcase classname="tests.test_marts" name="test_c" time="0.01"><skipped/></testcase>
</testsuite></testsuites>
"""


def test_junit_is_summarised_by_area_with_failures_listed(tmp_path):
    path = tmp_path / "pytest.xml"
    path.write_text(JUNIT)
    cases = read_junit(path)
    assert [c["status"] for c in cases] == ["passed", "failed", "skipped"]
    text = to_markdown(cases, None, "2026-12-01")
    assert "| pytest (code) | 3 | 1 passed, 1 failed, 1 skipped, 13 s |" in text
    assert "| `test_marts.py` | M8 · marts, reconciliation, SQL examples, report | 2 | 1 | 12.5 |" in text
    assert "- `test_marts::test_b`" in text
    assert "## Known gaps" in text
