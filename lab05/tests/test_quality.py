# ✏️ YOUR TURN: 1 place to fill in, marked TODO 1. Then run the cell.
"""Lab 05, Part D - data tests: CI runs them at every push (and you, with pytest)."""
from pathlib import Path                            # where lab05/ is

import great_expectations as gx                     # the suite and checkpoint of Part C, in lab05/gx/
import pandas as pd                                 # the sample as a DataFrame

LAB05 = Path(__file__).resolve().parents[1]         # tests/.. = lab05/


def sample() -> pd.DataFrame:
    """30 real products, saved in Part D - small enough for git."""
    return pd.read_json(LAB05 / "sample" / "products.json")


def passes(df: pd.DataFrame) -> bool:
    """Run the checkpoint of Part C on a DataFrame: True if every expectation is met."""
    context = gx.get_context(mode="file", project_root_dir=LAB05)
    return context.checkpoints.get("products_checkpoint").run(batch_parameters={"dataframe": df}).success


def test_sample_passes():
    assert passes(sample())


def test_duplicate_id_fails():
    bad = pd.concat([sample(), sample().head(1)])   # the first product twice
    assert not passes(bad)


def test_rating_out_of_range_fails():
    bad = sample()                                  # ✏️ TODO 1
    bad.loc[0, "rating"] = 7.5                      # ratings go from 0 to 5
    assert not passes(bad)
