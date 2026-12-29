import csv, io, sys, psycopg   # pip install "psycopg[binary]"
D = sys.argv[1]                # unzipped folder
DSN = sys.argv[2]              # e.g. postgresql://user:pw@localhost/drugs

def rows(name, ncols):
    """Read TSV with NO quote handling; pad/trim to ncols; skip bad rows."""
    with open(f"{D}/{name}.txt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        next(r)
        for i, row in enumerate(r, 2):
            row = [c.strip() for c in row]
            if not row or not row[0]: continue
            if len(row) > ncols and any(row[ncols:]):
                print(f"skip {name} line {i}: {len(row)} fields"); continue
            yield (row + [""] * ncols)[:ncols]

def d(v): return f"{v[:4]}-{v[4:6]}-{v[6:8]}" if len(v) == 8 else None
def n(v): return v or None

def copy(cur, table, cols, data):
    with cur.copy(f"COPY {table}({','.join(cols)}) FROM STDIN") as cp:
        for row in data: cp.write_row(row)

with psycopg.connect(DSN) as con, con.cursor() as cur:
    cur.execute("SET search_path TO abdm")
    copy(cur,"substance","id,name,cas_number,unii,description,molecular_weight,toxicity,smiles,inchi,iupac_name,molecular_formula,last_updated_on".split(","),
         ([n(c) for c in r[:11]]+[d(r[11])] for r in rows("SubstanceMaster",12)))
    copy(cur,"route_of_administration",["id","name"],rows("RouteOfAdministrationMaster",2))
    copy(cur,"dose_form",["id","name"],rows("DrugFormMaster",2))
    copy(cur,"supplier",["id","name","country"],([r[0],r[1],n(r[2])] for r in rows("SupplierMaster",3)))
    copy(cur,"product",["id","name"],rows("ProductMaster",2))
    gen = list(rows("GenericMaster",12))
    copy(cur,"generic","id,name,dose_form_id,therapeutic_role,indication,contraindication,drug_interaction,classification,source,last_updated_on".split(","),
         ([r[0],r[1],n(r[4]),n(r[5]),n(r[6]),n(r[7]),n(r[8]),n(r[9]),n(r[10]),d(r[11])] for r in gen))
    copy(cur,"generic_substance",["generic_id","substance_id"],
         {(r[0],s) for r in gen for s in r[2].split("+") if s})
    copy(cur,"generic_route",["generic_id","route_id"],
         {(r[0],s) for r in gen for s in r[3].split("+") if s})
    copy(cur,"brand","id,name,product_id,supplier_id,generic_id,license_number,license_status,excipient,last_updated_on".split(","),
         ([r[0],r[1],n(r[2]),n(r[3]),n(r[4]),n(r[5]),n(r[6]),n(r[7]),d(r[8])] for r in rows("BrandMaster",9)))
print("done")
