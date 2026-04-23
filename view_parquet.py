#!/usr/bin/env python3
"""Print a Parquet file. Usage: python view_parquet.py <file.parquet> [--rows N]"""

from __future__ import annotations

import argparse
import sys

import pandas as pd


def main() -> int:
    parser = argparse.ArgumentParser(description="Display rows from a Parquet file.")
    parser.add_argument("path", help="Path to the .parquet file")
    parser.add_argument(
        "-n",
        "--rows",
        type=int,
        default=50,
        metavar="N",
        help="Number of rows to print from the top (default: 50, use 0 for all)",
    )
    args = parser.parse_args()

    try:
        df = pd.read_parquet(args.path)
    except FileNotFoundError:
        print(f"File not found: {args.path}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(exc, file=sys.stderr)
        return 1

    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", None)
    pd.set_option("display.max_colwidth", 60)

    n = args.rows
    if n == 0:
        print(df.to_string())
        print(f"\nTotal rows: {len(df)}")
    else:
        shown = min(n, len(df))
        print(df.head(n).to_string())
        if len(df) > shown:
            print(f"\n... ({len(df) - shown} more rows not shown, {len(df)} total)")
        else:
            print(f"\nTotal rows: {len(df)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
