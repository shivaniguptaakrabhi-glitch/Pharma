import gzip, json, re, sqlite3, time
from pathlib import Path

OUT = Path("output")
MAIN = OUT / "1mg_data.json"
NEW = OUT / "1mg_data_merged.json"
TMP = OUT / "build_tmp.sqlite"

ORDER = """medicine_id medicineName generic_name brand_name medicine_type dosage_form strength
route_of_administration salt_composition combination_type prescription_required therapeutic_class
drug_category dosage_unit habit_forming ingredients use_of introduction benefits description
mechanism_of_action how_to_use fact_box warnings_and_precautions safety_advise common_side_effect
food_interactions alcoholInteraction pregnancyInteraction drivingInteraction kidneyInteraction
liverInteraction lactationInteraction composition_per_unit packaging package pack_quantity pack_unit
packaging_type storage storage_temperature_max manufacturers manufacturer_id manufacturer_address
marketer_name marketer_address mrp price_currency price_per_unit availability_status source_name
source_url source_product_id source_last_updated lastupdate reviewed_by extracted_at
extraction_version content_hash""".split()

START = re.compile(r'\{\s*"medicine_id"')

def records(path):
    decoder = json.JSONDecoder()
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8-sig", errors="replace") as f:
        buf, pos, skipped, eof = "", 0, 0, False
        while True:
            start = buf.find("{", pos)
            if start != -1:
                try:
                    obj, pos = decoder.raw_decode(buf, start)
                    yield obj
                    continue
                except ValueError:
                    if eof or len(buf) - start > 5_000_000:
                        skipped += 1
                        nxt = START.search(buf, start + 1)
                        pos = nxt.start() if nxt else len(buf)
                        continue
            elif eof:
                break
            keep = buf[start:] if start != -1 else ""
            chunk = f.read(1 << 20)
            eof = not chunk
            buf, pos = keep + chunk, 0
        if skipped:
            print(f"  {path.name}: skipped {skipped} damaged spots")

def key(value):
    s = str(value or "").lower().split("?")[0].rstrip("/")
    num = re.search(r"(\d+)$", s)
    if not num:
        return s
    if "/otc/" in s or "_otc_" in s:
        kind = "otc"
    elif "/generics/" in s or "_generic_" in s:
        kind = "generic"
    else:
        kind = "drug"
    return f"{kind}:{num.group(1)}"

files = [p for p in OUT.glob("1mg_data*.json") if p != NEW]
files += OUT.glob("partitions/part_*.json")
files += [p for p in OUT.glob("r2_raw/**/*") if p.is_file()]
files.sort(key=lambda p: (p.parent.name != "partitions", p.name))

TMP.unlink(missing_ok=True)
db = sqlite3.connect(TMP)
db.execute("CREATE TABLE m (k TEXT PRIMARY KEY, n INT, at TEXT, body TEXT)")

for path in files:
    read = 0
    try:
        for r in records(path):
            k = key(r.get("source_url") or r.get("medicine_id"))
            if not k:
                continue
            filled = sum(x in r for x in ORDER)
            r = {**{x: r[x] for x in ORDER if x in r}, **r}
            db.execute(
                "INSERT INTO m VALUES (?,?,?,?) ON CONFLICT(k) DO UPDATE SET "
                "n=excluded.n, at=excluded.at, body=excluded.body "
                "WHERE (excluded.n, excluded.at) > (m.n, m.at)",
                (k, filled, str(r.get("extracted_at") or ""), json.dumps(r, ensure_ascii=False)),
            )
            read += 1
            if read % 10000 == 0:
                print(f"  {path.name}: {read:,} read", flush=True)
    except (OSError, EOFError) as e:
        print(f"WARNING: {path.name}: {e}")
    db.commit()
    total = db.execute("SELECT COUNT(*) FROM m").fetchone()[0]
    print(f"done {path.name}: read {read:,}, total {total:,}")

with NEW.open("w", encoding="utf-8", newline="\n") as f:
    f.write("[\n")
    for i, (body,) in enumerate(db.execute("SELECT body FROM m")):
        f.write((",\n" if i else "") + body)
    f.write("\n]\n")

have = {k for (k,) in db.execute("SELECT k FROM m")}
if MAIN.exists():
    MAIN.rename(OUT / f"1mg_data_old_{int(time.time())}.json")
NEW.rename(MAIN)

state = sqlite3.connect(OUT / "crawl_state.sqlite")
ok = [u for (u,) in state.execute("SELECT url FROM crawl_status WHERE status='ok'")]
missing = [u for u in ok if key(u) not in have]
(OUT / "missing.txt").write_text("\n".join(missing), encoding="utf-8")
print(f"\nWritten: {len(have):,}")
print(f"ok in SQLite: {len(ok):,}   missing from JSON: {len(missing):,}")