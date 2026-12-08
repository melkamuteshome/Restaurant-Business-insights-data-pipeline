
import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "processed"

EXPECTED_RECORDS = {
    "date_dimension.csv": 1827,
    "order_items_enriched.csv": 203518,
    "order_item_options.csv": 192989,
}

print("=" * 65)
print("RESTAURANT BUSINESS INSIGHTS")
print("SOURCE DATA VALIDATION")
print("=" * 65)

print(f"\nData directory: {DATA_DIR}")

passed = 0
failed = 0

for filename, expected in EXPECTED_RECORDS.items():

    file_path = DATA_DIR / filename

    print(f"\nDataset: {filename}")

    if not file_path.is_file():
        print("Status: FAILED - File not found")
        failed += 1
        continue

    try:
        with file_path.open(
            "r", encoding="utf-8-sig", newline=""
        ) as file:
            reader = csv.reader(file)
            columns = next(reader, [])
            actual = sum(1 for row in reader if row)

        print(f"Expected records: {expected:,}")
        print(f"Actual records:   {actual:,}")
        print(f"Total columns:    {len(columns)}")
        print(f"Column names:     {columns}")

        if actual == expected and columns:
            print("Status: PASSED")
            passed += 1
        else:
            print("Status: FAILED")
            failed += 1

    except Exception as error:
        print(f"Status: FAILED - {error}")
        failed += 1

print("\n" + "=" * 65)
print("VALIDATION SUMMARY")
print("=" * 65)
print(f"Total datasets: {len(EXPECTED_RECORDS)}")
print(f"Passed: {passed}")
print(f"Failed: {failed}")

if failed == 0:
    print("FINAL STATUS: ALL RECORD COUNT CHECKS PASSED")
else:
    print("FINAL STATUS: VALIDATION FAILED")

raise SystemExit(1 if failed else 0)
