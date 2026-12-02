"""Milestone 10: incident drills and rollback.

The four drills here cover code added because a drill failed (D3, D5, D6) or
that exists only for recovery (D8, rollback). `python -m retail_warehouse
drill` runs all eight (about 80 s).
"""

import pytest

from pipeline_helpers import CONTRACTS, ROOT
from retail_warehouse.dbt_runner import DBT_PROJECT_DIR
from retail_warehouse.drills import DRILLS, results_markdown, run_drills
from retail_warehouse.runner import StageFailed, rollback
from test_runner import make_paths

TESTED = ["D3", "D5", "D6", "D8"]


@pytest.fixture(scope="module")
def results(tmp_path_factory):
    found = run_drills(CONTRACTS, ROOT / "data" / "fixtures", DBT_PROJECT_DIR,
                       only=TESTED, workdir=tmp_path_factory.mktemp("drills"))
    return {r.id: r for r in found}


@pytest.mark.parametrize("drill_id", TESTED)
def test_drill_is_detected_and_recovered(results, drill_id):
    r = results[drill_id]
    assert r.detected, f"{drill_id} not detected: {r.detection}"
    assert r.recovered, f"{drill_id} not recovered: {r.outcome}"


def test_every_drill_has_a_runbook_section():
    runbook = (ROOT / "docs" / "runbook.md").read_text(encoding="utf-8")
    for drill_id, title, _ in DRILLS:
        assert f'<a id="{drill_id.lower()}"></a>' in runbook, drill_id


def test_results_markdown_links_to_the_runbook(results):
    text = results_markdown(list(results.values()), "2026-12-01")
    assert "(runbook.md#d5)" in text and "4/4 passed" in text


def test_rollback_needs_a_readable_previous_build(tmp_path):
    paths = make_paths(tmp_path)
    paths.warehouse.parent.mkdir(parents=True)
    paths.warehouse.write_bytes(b"published")
    with pytest.raises(StageFailed, match="no readable previous build"):
        rollback(paths)
    assert paths.warehouse.read_bytes() == b"published"  # untouched
