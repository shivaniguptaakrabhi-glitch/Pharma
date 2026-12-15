# check_row.py
import os
from pathlib import Path, PureWindowsPath
import psycopg2
from dotenv import load_dotenv
load_dotenv()

DB = dict(host=os.environ["PG_HOST"], port=os.environ.get("PG_PORT", "5432"),
          dbname=os.environ["PG_NAME"], user=os.environ["PG_USER"],
          password=os.environ["PG_PASSWORD"])
ROOT = Path(os.environ.get("PROJECT_ROOT", "."))

conn = psycopg2.connect(**DB)
cur = conn.cursor()
cur.execute("""SELECT raw_data->>'local_image_path',
                      product_image_url,
                      raw_data->>'product_image_url'
               FROM medicines WHERE medicine_id = %s""", ("1mg_drug_1040724",))
local, col_url, raw_url = cur.fetchone()
print("local_image_path :", local)
print("product_image_url (column):", col_url)
print("product_image_url (raw_data):", raw_url)

if local:
    f = ROOT / Path(*PureWindowsPath(local).parts)
    print("resolved path    :", f)
    print("exists           :", f.is_file(), "| size:", f.stat().st_size if f.is_file() else None)
print("PROJECT_ROOT     :", ROOT.resolve())
conn.close()