import json
from pathlib import Path

INPUT_FILE = Path("output/1mg_data.json")
OUTPUT_FILE = Path("output/1mg_data_recovered.json")

decoder = json.JSONDecoder()

with INPUT_FILE.open("r", encoding="utf-8") as f:
    data = f.read()

# Find the start of the JSON array
start = data.find("[")
if start == -1:
    raise ValueError("No JSON array found.")

idx = start + 1
count = 0

with OUTPUT_FILE.open("w", encoding="utf-8") as out:
    out.write("[\n")
    first = True

    while idx < len(data):
        # Skip whitespace and commas
        while idx < len(data) and data[idx] in " \r\n\t,":
            idx += 1

        if idx >= len(data):
            break

        if data[idx] == "]":
            break

        try:
            obj, idx = decoder.raw_decode(data, idx)

            if not first:
                out.write(",\n")

            json.dump(obj, out, ensure_ascii=False)
            first = False
            count += 1

            if count % 1000 == 0:
                print(f"Recovered {count} records...")

        except json.JSONDecodeError:
            print(f"\nStopped at corrupted record.")
            print(f"Recovered {count} complete records.")
            break

    out.write("\n]\n")

print("\nRecovery completed.")
print(f"Recovered records: {count}")
print(f"Saved to: {OUTPUT_FILE}")