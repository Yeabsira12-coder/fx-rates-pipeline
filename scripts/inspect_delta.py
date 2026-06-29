"""Quick CLI to inspect the local FX rates Delta table.

Usage:
    python scripts/inspect_delta.py             # default path
    python scripts/inspect_delta.py <path>      # custom path
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

from deltalake import DeltaTable

DEFAULT_PATH = Path(__file__).resolve().parents[1] / "data" / "delta" / "fx_rates"


def main(path: str) -> None:
    dt = DeltaTable(path)
    df = dt.to_pyarrow_table().to_pandas()
    print(df.head(20))
    print()
    print(f"rows:       {len(df)}")
    print(f"partitions: {df['rate_date'].nunique()}")
    print(f"files:      {len(dt.files())}")
    print()
    print("history:")
    for v in dt.history():
        print(json.dumps(
            {
                "version": v.get("version"),
                "op": v.get("operation"),
                "metrics": v.get("operationMetrics"),
            },
            indent=2,
        ))


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else str(DEFAULT_PATH)
    main(target)
