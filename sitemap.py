import gzip, os, time
import xml.etree.ElementTree as ET
import httpx

NS = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
H = {"User-Agent": "Mozilla/5.0"}
os.makedirs("sitemaps", exist_ok=True)

def get_xml(client, url, tries=4):
    for attempt in range(tries):
        try:
            r = client.get(url)
            r.raise_for_status()
            data = gzip.decompress(r.content) if url.endswith(".gz") else r.content
            return ET.fromstring(data)
        except Exception as e:
            print(f"  retry {attempt + 1} for {url}: {e!r}")
            time.sleep(2 * (attempt + 1))
    return None

with httpx.Client(headers=H, timeout=60, follow_redirects=True) as client:
    root = get_xml(client, "https://www.1mg.com/sitemap.xml")
    subs = [e.text.strip() for e in root.iter(f"{NS}loc")]
    print(len(subs), "sub-sitemaps")

    failed = []
    for i, sm in enumerate(subs, 1):
        name = sm.rstrip("/").split("/")[-1].replace(".xml", "")
        out = f"sitemaps/{name}.txt"
        if os.path.exists(out):
            continue
        xml = get_xml(client, sm)
        if xml is None:
            failed.append(sm)
            continue
        urls = [e.text.strip() for e in xml.iter(f"{NS}loc")]
        with open(out, "w") as f:
            f.write("\n".join(urls))
        print(i, name, len(urls))
        time.sleep(1)

    print("failed:", failed)