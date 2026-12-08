#!/usr/bin/env python3
"""
retail_xlsx_to_csv.py
=====================

Step 0 of the pipeline: turn the public **Online Retail II** workbook
(UCI dataset 502, file `online_retail_II.xlsx`) into ONE CSV that the PySpark
notebook can read, and that Spark can actually read at all.

Why this step exists
--------------------
The workbook has two sheets, one per year:

    "Year 2009-2010"   1 Dec 2009  ->  9 Dec 2010
    "Year 2010-2011"   1 Dec 2010  ->  9 Dec 2011

Spark cannot read `.xlsx`, and even if it could, the notebook wants one file
with one header. So this script does three jobs:

1. Reads both sheets and stacks them into one table.
2. Renames the workbook's headers to the names the notebook uses, and drops
   every column the notebook does not need (there are none to drop here: the
   workbook has exactly the eight columns the star schema can use).
3. Handles the **nine days that appear in both sheets** (1-9 December 2010), so
   those sales are not counted twice in the fact table.

The overlap, and what this script does about it
-----------------------------------------------
The second sheet starts on 1 December 2010, but the first sheet only ends on
9 December 2010, so the two sheets share nine days of trading. Stacking them
naively double counts every sale in that window: about 26,000 lines, roughly
2.4% of the rows. In a warehouse that shows up as revenue that is too high, and
nobody notices because the number looks plausible.

The rule used here: inside the shared window only, a line that is identical on
all eight columns is kept **once**, from the sheet that covers it first (the
earlier sheet). Outside the shared window nothing is touched, so any duplicate
line elsewhere in the file is left alone for the notebook's own duplicate check
to find and count. That keeps the two layers doing different jobs: this script
fixes the *file layout*, the notebook does the *data quality*.

How to run it
-------------
    pip install pandas openpyxl

    python retail_xlsx_to_csv.py
    python retail_xlsx_to_csv.py path/to/online_retail_II.xlsx
    python retail_xlsx_to_csv.py path/to/online_retail_II.xlsx my_output.csv

What it prints
--------------
Rows per sheet, the shared window it found, how many lines it collapsed there,
the rows written, the date range, and a handful of checks. If a check fails it
stops with a message instead of writing a CSV that will break the notebook.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# CONFIG - the only block you are likely to change
# ---------------------------------------------------------------------------

# The workbook, as downloaded from UCI (or Kaggle). Override on the command line.
INPUT_XLSX = Path("data/online_retail_II.xlsx")

# The CSV the notebook expects in the raw container at sales/retail_sales.csv
OUTPUT_CSV = Path("data/retail_sales.csv")

# Sheet names, in chronological order. If UCI renames them, edit this list.
SHEETS = ["Year 2009-2010", "Year 2010-2011"]

# workbook header  ->  the name the notebook, the star schema and the SQL use.
# The right hand side is what you will see in the CSV header row.
COLUMN_MAP = {
    "Invoice":     "invoice_id",
    "StockCode":   "product_id",
    "Description": "product_name",
    "Quantity":    "quantity",
    "InvoiceDate": "invoice_date",
    "Price":       "unit_price",
    "Customer ID": "customer_id",
    "Country":     "customer_country",
}

# The column order of the output CSV. Must match RAW_SCHEMA in the notebook.
OUTPUT_COLUMNS = list(COLUMN_MAP.values())

# Dates are written as ISO text ("2010-12-01 08:26:00") on purpose: day-first and
# month-first files are the classic silent corruption, and ISO is neither.
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Set to False to keep the nine duplicated days (the notebook will then report
# roughly 26,000 extra rows and the revenue of those days twice).
DEDUPLICATE_OVERLAP = True


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def fail(message: str) -> None:
    print("\n" + "=" * 72)
    print("STOPPED: " + message)
    print("=" * 72)
    raise SystemExit(1)


def check(condition: bool, message: str) -> None:
    print(("   PASS  " if condition else "   FAIL  ") + message)
    if not condition:
        fail(message)


# ---------------------------------------------------------------------------
# read one sheet
# ---------------------------------------------------------------------------

def read_sheet(workbook: Path, sheet: str) -> pd.DataFrame:
    """Read one sheet as text-first, so ids keep their leading zeros and no
    number is silently rounded. Types are set here, not guessed later."""
    frame = pd.read_excel(
        workbook,
        sheet_name=sheet,
        engine="openpyxl",
        dtype={
            "Invoice": str,
            "StockCode": str,
            "Description": str,
            "Quantity": "Int64",
            "Price": "float64",
            "Customer ID": str,
            "Country": str,
        },
    )

    frame.columns = [str(c).strip() for c in frame.columns]

    missing = [c for c in COLUMN_MAP if c not in frame.columns]
    if missing:
        fail(
            f"sheet '{sheet}' is missing columns the pipeline needs: {missing}\n"
            f"        columns found in the sheet: {list(frame.columns)}\n"
            "        Fix: edit COLUMN_MAP at the top of this script."
        )

    frame = frame[list(COLUMN_MAP)].rename(columns=COLUMN_MAP)

    # InvoiceDate arrives as a real datetime from Excel. Anything unreadable
    # becomes NaT here and is counted, not guessed.
    frame["invoice_date"] = pd.to_datetime(frame["invoice_date"], errors="coerce")

    # Excel stores 13085 as a number; read as text it can come back "13085.0".
    # Strip that so the customer id is the same string everywhere.
    frame["customer_id"] = (
        frame["customer_id"]
        .astype("string")
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
        .replace("", pd.NA)
    )
    frame["product_id"] = frame["product_id"].astype("string").str.strip().replace("", pd.NA)
    frame["invoice_id"] = frame["invoice_id"].astype("string").str.strip().replace("", pd.NA)
    frame["product_name"] = frame["product_name"].astype("string").str.strip().replace("", pd.NA)
    frame["customer_country"] = (
        frame["customer_country"].astype("string").str.strip().replace("", pd.NA)
    )

    print(f"   {sheet:<18} {len(frame):>9,} rows   "
          f"{frame['invoice_date'].min():%Y-%m-%d} -> {frame['invoice_date'].max():%Y-%m-%d}")
    return frame


# ---------------------------------------------------------------------------
# the nine shared days
# ---------------------------------------------------------------------------

def collapse_overlap(frames: list[pd.DataFrame]) -> tuple[pd.DataFrame, dict]:
    """
    Stack the sheets in chronological order, then inside the window covered by
    more than one sheet keep the first copy of every identical line.

    Returns the stacked table and a small report of what happened.
    """
    report = {"window": None, "rows_in_window": 0, "duplicates_dropped": 0}

    # _sheet_order remembers which sheet a row came from, so "keep the first
    # copy" means "keep the copy from the earlier sheet".
    stacked = pd.concat([frame.assign(_sheet_order=position)
                         for position, frame in enumerate(frames)],
                        ignore_index=True)

    dated = [f.dropna(subset=["invoice_date"]) for f in frames]
    overlap_start = max(f["invoice_date"].min() for f in dated)
    overlap_end = min(f["invoice_date"].max() for f in dated)

    if overlap_start > overlap_end:
        print("   the sheets do not share any day; nothing to collapse")
        report["window"] = (overlap_start, overlap_end)
        return stacked.drop(columns="_sheet_order"), report

    print(f"   sheets share the window {overlap_start:%Y-%m-%d} -> {overlap_end:%Y-%m-%d}")

    in_window = stacked["invoice_date"].between(overlap_start, overlap_end)
    window = stacked[in_window]
    rest = stacked[~in_window]

    report["window"] = (overlap_start, overlap_end)
    report["rows_in_window"] = int(len(window))

    if not DEDUPLICATE_OVERLAP:
        print("   DEDUPLICATE_OVERLAP is False: keeping every row, the days are counted twice")
        return stacked.drop(columns="_sheet_order"), report

    # keep="first" on a table already sorted by sheet order keeps the copy that
    # came from the earlier sheet.
    deduped = window.sort_values("_sheet_order", kind="stable").drop_duplicates(
        subset=OUTPUT_COLUMNS, keep="first")

    report["duplicates_dropped"] = int(len(window) - len(deduped))
    print(f"   {report['duplicates_dropped']:,} identical lines inside that window collapsed "
          f"to one copy each")

    stacked = pd.concat([rest, deduped], ignore_index=True)
    return stacked.drop(columns="_sheet_order"), report


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main() -> None:
    source = Path(sys.argv[1]) if len(sys.argv) > 1 else INPUT_XLSX
    output = Path(sys.argv[2]) if len(sys.argv) > 2 else OUTPUT_CSV

    print("=" * 72)
    print("Online Retail II: two-sheet workbook -> one CSV")
    print(f"input : {source}")
    print(f"output: {output}")
    print("=" * 72)

    if not source.exists():
        fail(
            f"workbook not found at '{source}'.\n"
            "        Download it from https://archive.ics.uci.edu/dataset/502/online+retail+ii\n"
            "        (the Download button gives online_retail_II.xlsx inside a zip), then run:\n"
            "        python retail_xlsx_to_csv.py <path to online_retail_II.xlsx>"
        )

    available = pd.ExcelFile(source, engine="openpyxl").sheet_names
    print(f"\n[1/4] Sheets in the workbook: {available}")
    missing_sheets = [s for s in SHEETS if s not in available]
    if missing_sheets:
        fail(
            f"sheets not found: {missing_sheets}\n"
            f"        the workbook has: {available}\n"
            "        Fix: edit SHEETS at the top of this script."
        )

    print("\n[2/4] Reading the sheets")
    frames = [read_sheet(source, sheet) for sheet in SHEETS]
    rows_in_workbook = sum(len(f) for f in frames)
    print(f"   {'total':<18} {rows_in_workbook:>9,} rows in the workbook")

    print("\n[3/4] Stacking the sheets and handling the shared days")
    combined, report = collapse_overlap(frames)

    combined = combined.sort_values(["invoice_date", "invoice_id"], kind="stable")
    combined = combined.reset_index(drop=True)

    # Dates to ISO text, quantity to a plain integer string, price to a plain
    # decimal string: this is what makes Spark's casts succeed instead of
    # producing nulls.
    combined["invoice_date"] = combined["invoice_date"].dt.strftime(DATE_FORMAT)
    combined["quantity"] = combined["quantity"].astype("Int64")
    combined["unit_price"] = combined["unit_price"].map(
        lambda v: "" if pd.isna(v) else f"{v:.10g}")

    print("\n[4/4] Writing the CSV")
    output.parent.mkdir(parents=True, exist_ok=True)
    combined.to_csv(output, index=False, columns=OUTPUT_COLUMNS,
                    encoding="utf-8", lineterminator="\n")
    size_mb = output.stat().st_size / (1024 * 1024)
    print(f"   wrote {output}  ({len(combined):,} rows, {size_mb:,.1f} MB)")

    # --- checks -------------------------------------------------------------
    print("\nChecks")
    written = pd.read_csv(output, dtype=str, encoding="utf-8")
    check(list(written.columns) == OUTPUT_COLUMNS,
          f"header is exactly: {', '.join(OUTPUT_COLUMNS)}")
    check(len(written) == len(combined),
          f"row count in the file matches what was written ({len(combined):,})")
    expected = rows_in_workbook - report["duplicates_dropped"]
    check(len(written) == expected,
          f"rows written = rows in the workbook - collapsed duplicates "
          f"({rows_in_workbook:,} - {report['duplicates_dropped']:,} = {expected:,})")
    check(written["invoice_id"].notna().all() and (written["invoice_id"] != "").all(),
          "every row has an invoice number")
    dates = pd.to_datetime(written["invoice_date"], format=DATE_FORMAT)
    check(dates.notna().all(), "every row has a readable date")
    check(dates.is_monotonic_increasing, "rows are in date order")

    print("\nWhat is in the file")
    print(f"   rows                 {len(written):>10,}")
    print(f"   invoices             {written['invoice_id'].nunique():>10,}")
    print(f"   products             {written['product_id'].nunique():>10,}")
    print(f"   customers            {written['customer_id'].nunique():>10,}")
    print(f"   countries            {written['customer_country'].nunique():>10,}")
    print(f"   date range           {dates.min():%Y-%m-%d} -> {dates.max():%Y-%m-%d}")
    no_customer = int(written["customer_id"].isna().sum() + (written["customer_id"] == "").sum())
    print(f"   rows with no customer {no_customer:>9,} "
          f"({100 * no_customer / len(written):.1f}% - the notebook keeps these as UNKNOWN)")
    returns = int(written["invoice_id"].str.upper().str.startswith("C").sum())
    print(f"   cancellation lines    {returns:>9,} (invoice numbers starting with C - dropped by the notebook)")
    negative = int((pd.to_numeric(written["quantity"], errors="coerce") < 0).sum())
    print(f"   negative quantities   {negative:>9,}")

    print("\nNext steps")
    print("   1. Upload the CSV to the raw container as: sales/retail_sales.csv")
    print("   2. Run the notebook retail_medallion_synapse.ipynb top to bottom")


if __name__ == "__main__":
    main()
