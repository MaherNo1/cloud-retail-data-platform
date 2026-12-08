#!/usr/bin/env python3
"""
build_reference_data.py
=======================

Builds the two small master-data files the pipeline reads alongside the sales
CSV, in the two other formats the project documentation requires (FR-03 and
FR-07: ingest CSV, JSON and Parquet).

    product_catalog.json     JSON      one record per stock code, with its name
                                       and its category
    market_reference.parquet Parquet   one row per country, with the store id,
                                       the store name and the region

Where this data comes from - read this before the viva
------------------------------------------------------
The **transactions are real**: every row of the sales CSV is the public
Online Retail II dataset (UCI 502), a UK online gift retailer's invoices from
1 Dec 2009 to 9 Dec 2011.

The **catalog and the market reference are not real records**. The published
dataset has no product catalog and no store table; it only has the eight
columns on each invoice line. So these two files are a small reference set built
from the sales file itself, to stand in for the retailer's other source systems
(a product master, a market/store master). Two rules keep them honest:

* **Every stock code in the sales file appears in the catalog.** Nothing has to
  be invented, and nothing in the facts is left unresolved.
* **Every country in the sales file appears in the market reference.** Same rule.

What is derived, and how:

* `description` - the most recent non-empty Description seen for that stock code
  in the real file. Not invented; copied from the transactions.
* `is_product` - false for the handful of stock codes that are not goods at all:
  postage, carriage, manual adjustments, discounts, samples, bank charges, bad
  debt, Amazon fees, charity commission, test products and gift vouchers. That
  list is written out below and is the only judgement call in the file.
* `category` - **derived by keyword rules over the description**, because the
  dataset has no category column. This is the weakest attribute in the model and
  the README says so. Anything the rules do not recognise lands in
  "Uncategorised", and the script prints how big that bucket is so the number is
  never a surprise.
* `region` - a hand-written mapping from country to sales region, because the
  dataset only has the country.

How to run it
-------------
    pip install pandas pyarrow

    python build_reference_data.py
    python build_reference_data.py data/retail_sales.csv

Run it after `retail_xlsx_to_csv.py`, because it reads the CSV that script
writes. Output goes next to the input by default.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

INPUT_CSV = Path("data/retail_sales.csv")
OUTPUT_CATALOG = Path("data/product_catalog.json")
OUTPUT_MARKETS = Path("data/market_reference.parquet")

FALLBACK_CATEGORY = "Uncategorised"

# Descriptions that are notes typed by warehouse staff, not product names:
# "check", "damaged", "?". If one of these happens to be the newest description
# for a stock code, it is skipped when the catalog name is chosen.
JUNK_DESCRIPTIONS = {
    "check", "damaged", "damages", "adjustment", "?", "found", "broken",
    "missing", "unsaleable, destroyed.", "sold as set on dotcom",
    "wrongly sold as set of 3", "showroom", "display only", "n/a", "test",
    "no description", "unknown",
}

# ---------------------------------------------------------------------------
# Stock codes that are not products
#
# These are the real adjustment codes this retailer used. They are revenue
# events, not goods, so they have no place in a product dimension.
# ---------------------------------------------------------------------------

NON_PRODUCT_CODES = {
    "POST":         ("Postage",            "Postage"),
    "DOT":          ("Dotcom postage",     "Postage"),
    "C2":           ("Carriage",           "Carriage"),
    "C3":           ("Carriage",           "Carriage"),
    "M":            ("Manual adjustment",  "Adjustment"),
    "m":            ("Manual adjustment",  "Adjustment"),
    "ADJUST":       ("Manual adjustment",  "Adjustment"),
    "ADJUST2":      ("Manual adjustment",  "Adjustment"),
    "D":            ("Discount",           "Discount"),
    "S":            ("Samples",            "Samples"),
    "BANK CHARGES": ("Bank charge",        "Bank charge"),
    "AMAZONFEE":    ("Amazon fee",         "Bank charge"),
    "CRUK":         ("Charity commission", "Charity commission"),
    "B":            ("Bad debt adjustment", "Adjustment"),
    "TEST001":      ("Test product",       "Test"),
    "TEST002":      ("Test product",       "Test"),
    "GIFT":         ("Gift voucher",       "Gift voucher"),
}
GIFT_VOUCHER_PATTERN = re.compile(r"^gift_0001_\d+$", re.IGNORECASE)

# ---------------------------------------------------------------------------
# Category rules
#
# Checked in this order, first match wins, against the upper-cased description.
# Order matters: "CAKE STAND" must reach Kitchen before "STAND", and "T-LIGHT
# HOLDER" must reach Lighting before the generic "HOLDER" in Home Decor.
# ---------------------------------------------------------------------------

CATEGORY_RULES: list[tuple[str, tuple[str, ...]]] = [
    ("Lighting", (
        "T-LIGHT", "TEALIGHT", "TEA LIGHT", "CANDLE", "LANTERN", "NIGHT LIGHT",
        "LAMP", "LED", "LIGHTS", "LIGHT HOLDER")),
    ("Christmas", (
        "CHRISTMAS", "XMAS", "ADVENT", "SANTA", "REINDEER", "SNOWMAN", "SNOWFLAKE",
        "MISTLETOE", "STOCKING", "NATIVITY", "NOEL", "JINGLE", "HOLLY")),
    ("Kitchen & Dining", (
        "MUG", "CUP", "PLATE", "BOWL", "TEAPOT", "JUG", "CUTLERY", "JAR", "BOTTLE",
        "CAKE STAND", "CAKESTAND", "CAKE CASE", "COOKIE CUTTER", "JELLY MOULD",
        "BUTTER DISH", "BREAD BIN", "JAM MAKING", "CUTTER", "MOULD", "PANTRY",
        "TRAY", "NAPKIN", "OVEN GLOVE", "TEA TOWEL", "TEA TIME", "TEATIME",
        "CHOPSTICK", "SUGAR", "COFFEE", "EGG CUP", "JUICER", "GLASS",
        "KITCHEN", "TEA SET", "MILK", "SPOON", "BAKING", "PICNIC", "SAUCEPAN")),
    ("Textiles", (
        "CUSHION", "COVER", "BLANKET", "TOWEL", "APRON", "FABRIC", "PILLOW", "THROW",
        "CURTAIN", "BED ", "QUILT", "TABLE RUNNER", "TABLECLOTH", "HOTTIE",
        "HOT WATER BOTTLE", "KNITTED", "WOOLLY", "TEA COSY", "DOORMAT", "RUG")),
    ("Bags & Accessories", (
        "BAG", "HANDBAG", "PURSE", "TOTE", "SHOPPER", "UMBRELLA", "PARASOL", "SCARF",
        "GLOVE", "HAIR", "NECKLACE", "BRACELET", "EARRING", "RING", "WATCH", "WALLET",
        "KEYRING", "KEY RING", "KEY FOB", "SUNGLASSES", "HAT", "BELT", "COLLAR",
        "LEAD", "HAND WARMER", "FAN")),
    ("Stationery & Paper", (
        "CARD", "PAPER", "NOTEBOOK", "JOURNAL", "PEN ", "PENCIL", "STICKER",
        "ENVELOPE", "WRAP", "RIBBON", "CHALKBOARD", "CHALK", "CRAYON", "BOOK",
        "MAGNET", "DOILY", "WRITING SET", "TAPE", "TISSUE", "PAINT SET",
        "SEWING", "STICKY NOTES")),
    ("Toys & Games", (
        "TOY", "GAME", "PUZZLE", "DOLL", "TEDDY", "SKIPPING", "PLAYHOUSE", "JIGSAW",
        "BALL", "KITE", "MARBLE", "DOMINO", "PLAYING CARDS", "SPACEBOY", "SOFT TOY",
        "BUILDING BLOCK", "BINGO", "SNAKES", "LADDERS", "CLAY", "SPINNING TOP",
        "SKITTLES", "SOLDIER", "ACTION FIGURE")),
    ("Garden & Outdoor", (
        "GARDEN", "PLANT", "WATERING", "BIRD", "FLOWER", "SEED", "WINDMILL", "BBQ",
        "BARBECUE", "OUTDOOR", "GREENHOUSE", "HERB", "WIND CHIME")),
    ("Storage & Organisation", (
        "BOX", "BASKET", "TIN", "STORAGE", "RACK", "HANGER", "SUITCASE", "TRUNK",
        "CADDY", "DRAWER", "SHELF", "JEWELLERY STAND", "ORGANISER", "PEG", "HOOK RACK")),
    ("Party & Celebration", (
        "BIRTHDAY", "PARTY", "BUNTING", "GARLAND", "BALLOON", "WEDDING", "CONFETTI",
        "CELEBRATION", "BANNER")),
    ("Bath & Beauty", (
        "SOAP", "BATH", "COSMETIC", "PERFUME", "WASHBAG", "HAND CREAM", "BODY",
        "SPONGE", "NAIL")),
    ("Baby & Children", (
        "CHILDREN", "CHILDRENS", "KIDS", "BABY", "BOY", "GIRL", "NURSERY", "TODDLER")),
    ("Home Decor", (
        "HOLDER", "FRAME", "ORNAMENT", "DECORATION", "CLOCK", "MIRROR", "VASE",
        "PHOTO", "WALL ART", "SIGN", "DOORSTOP", "HOOK", "HEART", "SHELF",
        "COAT HANGER", "PLAQUE", "CHIME", "FIGURE", "STATUE", "TRINKET", "WICKER",
        "BELL", "STAR", "HANGING", "MOBILE")),
]

# ---------------------------------------------------------------------------
# Country -> (store id, region, is home market)
#
# The sales file has 43 countries and no store id, so each country becomes one
# market. This is the mapping that turns a country into a store dimension row.
# ---------------------------------------------------------------------------

HOME_MARKET = "United Kingdom"

MARKETS: dict[str, tuple[str, str]] = {
    # country                     store id      region
    "United Kingdom":            ("MKT-GBR", "UK & Ireland"),
    "EIRE":                      ("MKT-IRL", "UK & Ireland"),
    "Channel Islands":           ("MKT-CHI", "UK & Ireland"),
    "Germany":                   ("MKT-DEU", "Western Europe"),
    "France":                    ("MKT-FRA", "Western Europe"),
    "Netherlands":               ("MKT-NLD", "Western Europe"),
    "Belgium":                   ("MKT-BEL", "Western Europe"),
    "Switzerland":               ("MKT-CHE", "Western Europe"),
    "Austria":                   ("MKT-AUT", "Western Europe"),
    "Denmark":                   ("MKT-DNK", "Northern Europe"),
    "Finland":                   ("MKT-FIN", "Northern Europe"),
    "Norway":                    ("MKT-NOR", "Northern Europe"),
    "Sweden":                    ("MKT-SWE", "Northern Europe"),
    "Iceland":                   ("MKT-ISL", "Northern Europe"),
    "Spain":                     ("MKT-ESP", "Southern Europe"),
    "Portugal":                  ("MKT-PRT", "Southern Europe"),
    "Italy":                     ("MKT-ITA", "Southern Europe"),
    "Greece":                    ("MKT-GRC", "Southern Europe"),
    "Malta":                     ("MKT-MLT", "Southern Europe"),
    "Cyprus":                    ("MKT-CYP", "Southern Europe"),
    "Poland":                    ("MKT-POL", "Eastern Europe"),
    "Lithuania":                 ("MKT-LTU", "Eastern Europe"),
    "Czech Republic":            ("MKT-CZE", "Eastern Europe"),
    "European Community":        ("MKT-EUC", "Eastern Europe"),
    "Israel":                    ("MKT-ISR", "Middle East"),
    "United Arab Emirates":      ("MKT-ARE", "Middle East"),
    "Bahrain":                   ("MKT-BHR", "Middle East"),
    "Lebanon":                   ("MKT-LBN", "Middle East"),
    "Saudi Arabia":              ("MKT-SAU", "Middle East"),
    "Australia":                 ("MKT-AUS", "Asia Pacific"),
    "Japan":                     ("MKT-JPN", "Asia Pacific"),
    "Hong Kong":                 ("MKT-HKG", "Asia Pacific"),
    "Singapore":                 ("MKT-SGP", "Asia Pacific"),
    "Thailand":                  ("MKT-THA", "Asia Pacific"),
    "Korea":                     ("MKT-KOR", "Asia Pacific"),
    "USA":                       ("MKT-USA", "Americas"),
    "Canada":                    ("MKT-CAN", "Americas"),
    "Brazil":                    ("MKT-BRA", "Americas"),
    "West Indies":               ("MKT-WIS", "Americas"),
    "Bermuda":                   ("MKT-BMU", "Americas"),
    "RSA":                       ("MKT-ZAF", "Africa"),
    "Nigeria":                   ("MKT-NGA", "Africa"),
    "Unspecified":               ("MKT-UNS", "Unspecified"),
}


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def fail(message: str) -> None:
    print("\n" + "=" * 72)
    print("STOPPED: " + message)
    print("=" * 72)
    raise SystemExit(1)


def categorise(description: str) -> str:
    """Keyword rules over the description. First match wins."""
    text = " " + str(description).upper() + " "
    for category, keywords in CATEGORY_RULES:
        if any(keyword in text for keyword in keywords):
            return category
    return FALLBACK_CATEGORY


# ---------------------------------------------------------------------------
# 1. product catalog
# ---------------------------------------------------------------------------

def build_catalog(sales: pd.DataFrame) -> pd.DataFrame:
    print("\n[1/3] Building the product catalog from the stock codes in the sales file")

    lines = sales[["product_id", "product_name", "invoice_date"]].copy()
    lines = lines.dropna(subset=["product_id"])
    lines["invoice_date"] = pd.to_datetime(lines["invoice_date"], errors="coerce")
    codes = sorted(lines["product_id"].unique())

    # The most recent *meaningful* description is the current name of the
    # product. Notes such as "check" or "damaged" are skipped: they say something
    # about one stock movement, not about the product.
    lines = lines[~lines["product_name"].fillna("").str.strip().str.lower()
                  .isin(JUNK_DESCRIPTIONS)]
    described = lines.dropna(subset=["product_name"]).sort_values("invoice_date")
    latest_name = (described.groupby("product_id")["product_name"].last()
                   if not described.empty else pd.Series(dtype="string"))

    rows = []
    for code in codes:
        name = latest_name.get(code)
        if pd.isna(name):
            name = "Unknown product"

        if code in NON_PRODUCT_CODES or GIFT_VOUCHER_PATTERN.match(code):
            label, category = NON_PRODUCT_CODES.get(
                code, ("Gift voucher", "Gift voucher"))
            rows.append({"stock_code": code, "description": label,
                         "category": category, "is_product": False})
        else:
            rows.append({"stock_code": code, "description": name,
                         "category": categorise(name), "is_product": True})

    catalog = pd.DataFrame(rows, columns=["stock_code", "description", "category", "is_product"])
    print(f"   {len(catalog):,} stock codes  "
          f"({int(catalog['is_product'].sum()):,} products, "
          f"{int((~catalog['is_product']).sum()):,} non-product codes)")
    return catalog


# ---------------------------------------------------------------------------
# 2. market reference
# ---------------------------------------------------------------------------

def build_markets(sales: pd.DataFrame) -> pd.DataFrame:
    print("\n[2/3] Building the market reference from the countries in the sales file")

    countries = (sales["customer_country"].dropna().unique())
    countries = sorted(countries)

    unknown = [c for c in countries if c not in MARKETS]
    if unknown:
        fail(
            "these countries are in the sales file but not in MARKETS above:\n"
            f"        {unknown}\n"
            "        Add one line per country to MARKETS, then run again."
        )

    rows = []
    for country in countries:
        store_id, region = MARKETS[country]
        rows.append({
            "country": country,
            "store_id": store_id,
            "store_name": f"{country} online store",
            "region": region,
            "is_home_market": country == HOME_MARKET,
        })

    markets = pd.DataFrame(rows).sort_values("country").reset_index(drop=True)
    print(f"   {len(markets):,} countries -> {len(markets):,} markets, "
          f"{markets['region'].nunique()} regions")
    print("   regions:", ", ".join(sorted(markets['region'].unique())))
    return markets


# ---------------------------------------------------------------------------
# 3. write and check
# ---------------------------------------------------------------------------

def main() -> None:
    source = Path(sys.argv[1]) if len(sys.argv) > 1 else INPUT_CSV
    catalog_path = OUTPUT_CATALOG
    markets_path = OUTPUT_MARKETS

    print("=" * 72)
    print("Reference data for the retail lakehouse")
    print(f"sales file : {source}")
    print(f"catalog    : {catalog_path}   (JSON)")
    print(f"markets    : {markets_path}   (Parquet)")
    print("=" * 72)

    if not source.exists():
        fail(
            f"sales CSV not found at '{source}'.\n"
            "        Run retail_xlsx_to_csv.py first: it produces the CSV this script reads."
        )

    sales = pd.read_csv(source, dtype=str, encoding="utf-8")
    print(f"   read {len(sales):,} sales lines, {len(sales.columns)} columns")

    catalog = build_catalog(sales)
    markets = build_markets(sales)

    print("\n[3/3] Writing the two files")
    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    with catalog_path.open("w", encoding="utf-8") as handle:
        for record in catalog.to_dict(orient="records"):
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    print(f"   wrote {catalog_path}  ({len(catalog):,} records, "
          f"{catalog_path.stat().st_size / 1024:,.1f} KB, one JSON object per line)")

    markets.to_parquet(markets_path, engine="pyarrow", compression="snappy", index=False)
    print(f"   wrote {markets_path}  ({len(markets):,} rows, "
          f"{markets_path.stat().st_size / 1024:,.1f} KB)")

    # --- checks -------------------------------------------------------------
    print("\nChecks")
    codes_in_sales = set(sales["product_id"].dropna().unique())
    codes_in_catalog = set(catalog["stock_code"])
    missing = sorted(codes_in_sales - codes_in_catalog)
    print(("   PASS  " if not missing else "   FAIL  ")
          + f"every stock code in the sales file is in the catalog "
            f"({len(codes_in_sales):,} codes)")
    if missing:
        fail(f"stock codes missing from the catalog: {missing[:20]}")

    countries_in_sales = set(sales["customer_country"].dropna().unique())
    countries_in_markets = set(markets["country"])
    missing = sorted(countries_in_sales - countries_in_markets)
    print(("   PASS  " if not missing else "   FAIL  ")
          + f"every country in the sales file is in the market reference "
            f"({len(countries_in_sales):,} countries)")
    if missing:
        fail(f"countries missing from the market reference: {missing}")

    duplicate_codes = catalog["stock_code"].duplicated().sum()
    print(("   PASS  " if duplicate_codes == 0 else "   FAIL  ")
          + "one catalog record per stock code")
    if duplicate_codes:
        fail("the catalog has duplicate stock codes")

    reread = pd.read_json(catalog_path, lines=True, dtype={"stock_code": str})
    print(("   PASS  " if len(reread) == len(catalog) else "   FAIL  ")
          + f"the JSON file reads back as {len(reread):,} records")

    # --- what the categories look like -------------------------------------
    print("\nCategory distribution")
    by_category = (catalog.groupby("category")
                   .agg(products=("stock_code", "size"),
                        is_product=("is_product", "sum"))
                   .sort_values("products", ascending=False))
    for category, row in by_category.iterrows():
        print(f"   {category:<22} {row['products']:>5,} codes")

    fallback = by_category.loc[FALLBACK_CATEGORY, "products"] if FALLBACK_CATEGORY in by_category.index else 0
    share = 100 * fallback / len(catalog)
    print(f"\n   {share:.1f}% of stock codes fall back to '{FALLBACK_CATEGORY}'.")
    print("   That number belongs in the README: it is the honest measure of how good")
    print("   a keyword categoriser is on descriptions it has never seen.")

    print("\nNext: upload all three files to the raw container")
    print("   retail_sales.csv         -> sales/retail_sales.csv")
    print("   product_catalog.json     -> reference/product_catalog.json")
    print("   market_reference.parquet -> reference/market_reference.parquet")


if __name__ == "__main__":
    main()
