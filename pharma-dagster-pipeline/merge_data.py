import json
from pathlib import Path

OUTPUT_DIR = Path("output")
MAIN_FILE = OUTPUT_DIR / "1mg_data.json"
PARTITIONS_DIR = OUTPUT_DIR / "partitions"

merged = {}

print("Loading main JSON...")

with MAIN_FILE.open("r", encoding="utf-8") as f:
    main_data = json.load(f)

for item in main_data:
    if not isinstance(item, dict):
        continue

    medicine_id = item.get("medicine_id")
    if medicine_id:
        merged[medicine_id] = item

print(f"Loaded {len(merged):,} medicines from main JSON.")

for part_file in sorted(PARTITIONS_DIR.glob("part_*.json")):

    print(f"Reading {part_file.name}...")

    with part_file.open("r", encoding="utf-8") as f:
        part_data = json.load(f)

    added = 0
    updated = 0

    for item in part_data:

        if not isinstance(item, dict):
            continue

        medicine_id = item.get("medicine_id")

        if not medicine_id:
            continue

        if medicine_id not in merged:
            merged[medicine_id] = item
            added += 1
        else:
            # Keep the more complete record
            old = merged[medicine_id]

            if len(json.dumps(item, ensure_ascii=False)) > len(
                json.dumps(old, ensure_ascii=False)
            ):
                merged[medicine_id] = item
                updated += 1

    print(f"  Added: {added:,}  Updated: {updated:,}")

print()
print(f"Writing {len(merged):,} medicines to {MAIN_FILE}...")

with MAIN_FILE.open("w", encoding="utf-8", newline="\n") as f:
    json.dump(
        list(merged.values()),
        f,
        ensure_ascii=False,
        separators=(",", ":"),
    )

print()
print("=" * 60)
print("Merge completed successfully.")
print(f"Total unique medicines: {len(merged):,}")
print("=" * 60)