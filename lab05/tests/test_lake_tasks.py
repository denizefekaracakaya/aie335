"""Lab 05, Part F - a code test: clean() without Airflow, S3 or the internet."""
import sys                                          # where Python looks for modules
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))   # so that lake_tasks is found
from lake_tasks import clean                        # noqa: E402 - after the path is set


def test_clean_drops_duplicates_and_missing_values():
    rows = [
        {"id": 1, "title": "Pen", "price": 1.5},
        {"id": 1, "title": "Pen", "price": 1.5},    # the same row again
        {"id": 2, "title": "Ink", "price": None},   # a missing price
    ]
    assert clean(rows, "products").to_dict("records") == [{"id": 1, "title": "Pen", "price": 1.5}]


def test_clean_flattens_carts():
    rows = [{"id": 7, "userId": 3, "products": [{"id": 10, "quantity": 2}, {"id": 11, "quantity": 1}]}]
    df = clean(rows, "carts")
    assert len(df) == 2                             # one row per product in the cart
    assert set(df.columns) == {"item_id", "item_quantity", "id", "userId"}
