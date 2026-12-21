import os
import json
import requests
import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

load_dotenv()

# ===========================
# PostgreSQL Connection
# ===========================
conn = psycopg2.connect(
    host=os.getenv("PG_HOST"),
    port=os.getenv("PG_PORT"),
    dbname=os.getenv("PG_NAME"),
    user=os.getenv("PG_USER"),
    password=os.getenv("PG_PASSWORD"),
)

cur = conn.cursor(cursor_factory=RealDictCursor)

# ===========================
# Output folders
# ===========================
OUTPUT_DIR = "output"
IMAGE_DIR = os.path.join(OUTPUT_DIR, "images")

os.makedirs(IMAGE_DIR, exist_ok=True)

# ===========================
# Read medicines
# ===========================
cur.execute("""
SELECT
    medicine_id,
    product_image_url,
    raw_data
FROM public.medicines
ORDER BY id;
""")

rows = cur.fetchall()

all_data = []

print(f"Found {len(rows)} medicines")

# ===========================
# Process records
# ===========================
for index, row in enumerate(rows, start=1):

    medicine_id = row["medicine_id"]
    image_url = row["product_image_url"]
    raw_data = row["raw_data"]

    # jsonb is already converted to dict by psycopg2
    if isinstance(raw_data, str):
        try:
            medicine = json.loads(raw_data)
        except Exception:
            continue
    else:
        medicine = raw_data

    all_data.append(medicine)

    # -------------------------
    # Download image
    # -------------------------
    if image_url:

        ext = ".jpg"

        image_name = f"{medicine_id}{ext}"
        image_path = os.path.join(IMAGE_DIR, image_name)

        if not os.path.exists(image_path):

            try:
                response = requests.get(image_url, timeout=30)

                if response.status_code == 200:

                    with open(image_path, "wb") as f:
                        f.write(response.content)

            except Exception as e:
                print(f"Image failed: {medicine_id}")

    if index % 100 == 0:
        print(f"Processed {index}/{len(rows)}")

# ===========================
# Save JSON (ONE LINE)
# ===========================
json_path = os.path.join(OUTPUT_DIR, "1mg_data.json")

with open(json_path, "w", encoding="utf-8") as f:
    json.dump(
        all_data,
        f,
        ensure_ascii=False,
        separators=(",", ":")
    )

cur.close()
conn.close()

print()
print("=" * 50)
print("Export Complete")
print(f"Medicines : {len(all_data)}")
print(f"JSON      : {json_path}")
print(f"Images    : {IMAGE_DIR}")
print("=" * 50)