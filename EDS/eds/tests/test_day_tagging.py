"""Retail day tagging, history and demo persistence regressions."""

import runpy
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from eds.core.frames import empty_frame
from eds.domains.retail.domain.commerce.schema import REVIEWS
from eds.domains.retail.temporal.day import _tag_generated_on
from eds.domains.retail.temporal.merge import merge_history
from eds.domains.retail.validation.review_validation import validate_review_data

DAY = date(2026, 1, 1)


def test_empty_reviews_keep_schema_and_date_column() -> None:
    reviews = empty_frame(REVIEWS)
    tagged = _tag_generated_on({"reviews": reviews}, DAY)["reviews"]
    assert tagged.height == 0
    assert tagged.schema["_generated_on"] == pl.Date
    assert_frame_equal(tagged.drop("_generated_on"), reviews)


def test_nonempty_rows_keep_values_and_receive_business_date() -> None:
    rows = pl.DataFrame({"review_id": [1, 2]})
    tagged = _tag_generated_on({"reviews": rows}, DAY)["reviews"]
    assert_frame_equal(tagged.drop("_generated_on"), rows)
    assert tagged["_generated_on"].to_list() == [DAY, DAY]


def test_empty_day_keeps_previous_reviews_and_original_dates() -> None:
    rows = pl.DataFrame({"review_id": [1]})
    history = _tag_generated_on({"reviews": rows}, DAY)
    today = _tag_generated_on({"reviews": rows.clear()}, date(2026, 1, 2))
    merged = merge_history(history, today)
    assert_frame_equal(merged["reviews"], history["reviews"])


def test_absent_reviews_still_fail_validation() -> None:
    issues = validate_review_data(_tag_generated_on({}, DAY))
    assert [(issue.dataset, issue.rule) for issue in issues] == [("reviews", "missing_dataset")]


def test_retail_demo_persists_empty_reviews(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    demo = Path(__file__).resolve().parents[2] / "demo.py"
    monkeypatch.chdir(tmp_path)
    report = runpy.run_path(str(demo), run_name="__main__")["report"]
    assert report.result.status.value == "completed"
    assert report.progress.completed_ticks == 5
    reviews = pl.read_parquet(tmp_path / "my-shop" / "data" / "reviews.parquet")
    assert reviews.schema["_generated_on"] == pl.Date
    assert_frame_equal(reviews.drop("_generated_on"), empty_frame(REVIEWS))
