
import json
import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

JSON_FILE = os.path.join("output", "1mg_data.json")


def read_medicines_safely(file_path):
    """Read one complete JSON medicine record per line."""

    with open(file_path, "r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):

            line = line.strip()

            if not line or line in ("[", "]"):
                continue

            # Remove comma after each medicine record
            if line.endswith(","):
                line = line[:-1].strip()

            try:
                medicine = json.loads(line)

                if isinstance(medicine, dict):
                    yield medicine
                else:
                    print(f"Skipping non-object at line {line_number}")

            except json.JSONDecodeError as error:
                print(
                    f"Skipping invalid record at line {line_number}: "
                    f"{error.msg}"
                )


def get_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=os.getenv("DB_PORT"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD")
    )


def load_medicines():

    print("Reading medicine JSON file...")

    conn = get_connection()

    inserted = 0
    skipped = 0

    try:
        with conn.cursor() as cur:

            for medicine in read_medicines_safely(JSON_FILE):

                medicine_id = medicine.get("medicine_id")

                if not medicine_id:
                    skipped += 1
                    continue

                raw_data = json.dumps(
                    medicine,
                    ensure_ascii=False,
                    default=str
                )

                try:
                    cur.execute(
                        """
                        INSERT INTO medicines (
                            medicine_id,
                            medicine_name,
                            brand_name,
                            medicine_type,
                            mrp,
                            product_image_url,
                            raw_data
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)

                        ON CONFLICT (medicine_id)
                        DO UPDATE SET
                            medicine_name = EXCLUDED.medicine_name,
                            brand_name = EXCLUDED.brand_name,
                            medicine_type = EXCLUDED.medicine_type,
                            mrp = EXCLUDED.mrp,
                            product_image_url = EXCLUDED.product_image_url,
                            raw_data = EXCLUDED.raw_data
                        """,
                        (
                            str(medicine_id),
                            medicine.get("medicineName"),
                            medicine.get("brand_name"),
                            medicine.get("medicine_type"),
                            str(medicine.get("mrp"))
                            if medicine.get("mrp") is not None else None,
                            medicine.get("product_image_url"),
                            raw_data
                        )
                    )

                    inserted += 1

                    # Commit periodically
                    if inserted % 100 == 0:
                        conn.commit()
                        print(f"Processed {inserted} medicines...")

                except Exception as error:
                    if not conn.closed:
                        conn.rollback()
                    skipped += 1
                    print(f"Skipping medicine {medicine_id}: {error}")

        conn.commit()

    except Exception:
        if not conn.closed:
            conn.rollback()
        raise

    finally:
        if not conn.closed:
            conn.close()

    print("\nDatabase loading completed!")
    print("Processed:", inserted)
    print("Skipped:", skipped)


if __name__ == "__main__":
    load_medicines()
