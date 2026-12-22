import json
from pathlib import Path

# Load main JSON
with open("output/1mg_data.json", "r", encoding="utf-8") as f:
    main = json.load(f)

main_ids = {
    x["medicine_id"]
    for x in main
    if isinstance(x, dict) and x.get("medicine_id")
}

partition_ids = set()
partition_records = 0

for file in Path("output/partitions").glob("part_*.json"):   # <-- Ignore _batch.json
    with open(file, "r", encoding="utf-8") as f:
        data = json.load(f)

    partition_records += len(data)

    for item in data:
        if isinstance(item, dict) and item.get("medicine_id"):
            partition_ids.add(item["medicine_id"])

print("=" * 60)
print(f"Main JSON records        : {len(main)}")
print(f"Partition records        : {partition_records}")
print(f"Unique Main IDs          : {len(main_ids)}")
print(f"Unique Partition IDs     : {len(partition_ids)}")
print(f"Common IDs               : {len(main_ids & partition_ids)}")
print(f"Only in Main             : {len(main_ids - partition_ids)}")
print(f"Only in Partitions       : {len(partition_ids - main_ids)}")
print(f"Total Unique Medicines   : {len(main_ids | partition_ids)}")
print("=" * 60)