"""Extract Tata 1mg medicine/generic/OTC data mapped to the target schema.

Only extracts data actually present in Tata 1mg HTML (``window.__INITIAL_STATE__``
and ``application/ld+json``). Missing or empty fields are omitted completely.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

from bs4 import BeautifulSoup

EXTRACTION_VERSION = "1.0.0"

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_SALT_PAREN_RE = re.compile(r"^\s*(.+?)\s*\(\s*(\d[^()]*)\s*\)\s*$")
_SALT_TRAILING_RE = re.compile(
    r"^\s*(.+?)\s+(\d[\d,]*(?:\.\d+)?)\s*"
    r"([a-zA-Z%µμ][a-zA-Z%µμ0-9]*(?:\s*/\s*\d*\s*[a-zA-Z0-9]+)?(?:\s+(?:w/v|w/w|v/v|million\s+spores|million|billion|spores|cfu))?)\s*$",
    re.I,
)
_STRENGTH_UNIT_RE = re.compile(
    r"^\s*(\d[\d,]*(?:\.\d+)?)\s*([a-zA-Z%µμ/0-9]+(?:\s*/\s*\d*\s*[a-zA-Z0-9]+)?(?:\s+(?:w/v|w/w|v/v|million\s+spores|million|billion|spores|cfu))?)\s*$",
    re.I,
)
_PACK_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s+(.+?)\s*$")
_TEMP_DO_NOT_RE = re.compile(r"\bdo\s+not\s+(?:store|keep)\s+(above|below)\s+(\d+(?:\.\d+)?)\s*°?\s*c", re.I)
_TEMP_BELOW_RE = re.compile(r"below\s+(\d+(?:\.\d+)?)\s*°?\s*c", re.I)
_TEMP_ABOVE_RE = re.compile(r"above\s+(\d+(?:\.\d+)?)\s*°?\s*c", re.I)
_TEMP_RANGE_RE = re.compile(r"(?:between\s+)?(\d+(?:\.\d+)?)\s*°?\s*c?\s*(?:to|and|-|–)\s*(\d+(?:\.\d+)?)\s*°?\s*c", re.I)
_WATERMARK_RE = re.compile(r"l_watermark_[^/,]+,?")
_MULTI_SLASH_RE = re.compile(r"(?<!:)//+")
_PLACEHOLDER_MARKERS = ("hx2gxivwmeoxxxsc1hix", "/marketing/")


def clean_text(raw: Any) -> str:
    """Strip HTML tags, unescape entities, and normalize whitespace."""
    if not isinstance(raw, str):
        return ""
    soup = BeautifulSoup(raw, "lxml")
    text = soup.get_text(separator=" ")
    text = html.unescape(text)
    return _WS_RE.sub(" ", text).strip()


def clean_list_items(raw: Any) -> list[str]:
    """Extract non-empty list items from HTML <li> blocks, or split lines."""
    if not isinstance(raw, str) or not raw.strip():
        return []
    soup = BeautifulSoup(raw, "lxml")
    items = [clean_text(li.get_text(" ")) for li in soup.find_all("li")]
    items = [i for i in items if i]
    if items:
        return items
    txt = clean_text(raw)
    return [txt] if txt else []


def prune_empty(value: Any) -> Any:
    """Recursively remove None, empty strings, empty lists, and empty dicts.

    Preserves explicit ``False`` and numeric ``0`` / ``0.0``.
    """
    if isinstance(value, dict):
        cleaned = {}
        for k, v in value.items():
            pv = prune_empty(v)
            if pv is None:
                continue
            if isinstance(pv, (str, list, dict)) and len(pv) == 0:
                continue
            cleaned[k] = pv
        return cleaned
    if isinstance(value, list):
        cleaned_list = []
        for item in value:
            pi = prune_empty(item)
            if pi is None:
                continue
            if isinstance(pi, (str, list, dict)) and len(pi) == 0:
                continue
            cleaned_list.append(pi)
        return cleaned_list
    if isinstance(value, str):
        return value.strip()
    return value


def parse_embedded_payload(html_text: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Extract ``window.__INITIAL_STATE__`` and primary ``application/ld+json`` object."""
    soup = BeautifulSoup(html_text, "lxml")
    state: dict[str, Any] = {}
    ld_primary: dict[str, Any] = {}
    decoder = json.JSONDecoder()

    for sc in soup.find_all("script"):
        sc_type = sc.get("type", "")
        content = sc.string or ""
        if not content:
            continue

        if sc_type == "application/ld+json":
            try:
                parsed = json.loads(content)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict) and parsed.get("@type") in ("Drug", "Product"):
                ld_primary = parsed
        elif not state and "window.__INITIAL_STATE__" in content:
            tail = content.split("window.__INITIAL_STATE__", 1)[1].lstrip(" =")
            try:
                parsed_state, _ = decoder.raw_decode(tail)
                if isinstance(parsed_state, dict):
                    state = parsed_state
            except json.JSONDecodeError:
                continue

    return state, ld_primary


_TOP_LEVEL_SEP_RE = re.compile(r"\s*\+\s*|\s*&\s*|\s+\band\b\s+|(?<!\d),\s*(?!\d)", re.I)


def _split_salt_parts(text: str) -> list[str]:
    """Split combined salt composition strings outside parentheses on '+', '&', 'and', or non-numeric commas."""
    segments: list[str] = []
    depth = 0
    chunk_start = 0
    # Identify outer-level chunks so regex separators never split inside parenthesized chemical names.
    top_chunks: list[tuple[bool, str]] = []
    for idx, ch in enumerate(text):
        if ch == "(":
            if depth == 0 and idx > chunk_start:
                top_chunks.append((False, text[chunk_start:idx]))
                chunk_start = idx
            depth += 1
        elif ch == ")" and depth > 0:
            depth -= 1
            if depth == 0:
                top_chunks.append((True, text[chunk_start : idx + 1]))
                chunk_start = idx + 1
    if chunk_start < len(text):
        top_chunks.append((depth > 0, text[chunk_start:]))

    current = ""
    for in_parens, piece in top_chunks:
        if in_parens:
            current += piece
            continue
        subparts = _TOP_LEVEL_SEP_RE.split(piece)
        current += subparts[0]
        for nxt in subparts[1:]:
            if current.strip():
                segments.append(current.strip())
            current = nxt
    if current.strip():
        segments.append(current.strip())
    return segments or [text]


def parse_salt_ingredients(salt_text: str) -> list[dict[str, Any]]:
    """Parse combined salt composition strings into individual name/strength/unit/raw dicts.

    Supports '+', '&', 'and', and top-level commas across both parenthesized
    ('Aceclofenac (10mg) + Paracetamol (5mg)') and unparenthesized
    ('Aceclofenac 10mg and Paracetamol 5mg') strings.
    """
    if not salt_text:
        return []
    text = _WS_RE.sub(" ", str(salt_text)).strip()
    if not text:
        return []
    parts = _split_salt_parts(text)

    ingredients: list[dict[str, Any]] = []
    for part in parts:
        m_paren = _SALT_PAREN_RE.match(part)
        if m_paren:
            name = m_paren.group(1).strip()
            raw_strength = m_paren.group(2).strip()
            item: dict[str, Any] = {
                "ingredient_name": name,
                "ingredient_strength_raw": raw_strength,
            }
            sm = _STRENGTH_UNIT_RE.match(raw_strength)
            if sm:
                item["ingredient_strength"] = sm.group(1).replace(",", "")
                item["ingredient_unit"] = sm.group(2).strip()
            else:
                item["ingredient_strength"] = raw_strength
            ingredients.append(item)
            continue

        m_trail = _SALT_TRAILING_RE.match(part)
        if m_trail:
            raw_num = m_trail.group(2)
            raw_unit = m_trail.group(3).strip()
            raw_joined = part[m_trail.start(2):].strip()
            ingredients.append(
                {
                    "ingredient_name": m_trail.group(1).strip(),
                    "ingredient_strength_raw": raw_joined,
                    "ingredient_strength": raw_num.replace(",", ""),
                    "ingredient_unit": raw_unit,
                }
            )
            continue

        ingredients.append({"ingredient_name": part})
    return ingredients


def parse_pack(pack_text: str) -> tuple[float | int | None, str | None]:
    """Parse pack size strings like '10 tablets' or '100 ml'."""
    if not pack_text:
        return None, None
    m = _PACK_RE.match(pack_text)
    if not m:
        return None, None
    num_str, unit = m.group(1), m.group(2).strip()
    qty: float | int = int(num_str) if num_str.isdigit() else float(num_str)
    return qty, unit


def parse_storage_flags(storage_text: str) -> dict[str, Any]:
    """Extract explicit temperature bounds and light/moisture flags if stated."""
    out: dict[str, Any] = {}
    if not storage_text:
        return out
    m_range = _TEMP_RANGE_RE.search(storage_text)
    if m_range:
        out["storage_temperature_min"] = float(m_range.group(1))
        out["storage_temperature_max"] = float(m_range.group(2))
    else:
        remaining = storage_text
        for m_neg in _TEMP_DO_NOT_RE.finditer(storage_text):
            direction, val = m_neg.group(1).lower(), float(m_neg.group(2))
            if direction == "above":
                out["storage_temperature_max"] = val
            else:
                out["storage_temperature_min"] = val
        remaining = _TEMP_DO_NOT_RE.sub(" ", remaining)
        m_below = _TEMP_BELOW_RE.search(remaining)
        if m_below and "storage_temperature_max" not in out:
            out["storage_temperature_max"] = float(m_below.group(1))
        m_above = _TEMP_ABOVE_RE.search(remaining)
        if m_above and "storage_temperature_min" not in out:
            out["storage_temperature_min"] = float(m_above.group(1))

    low = storage_text.lower()
    if "light" in low or "dark place" in low:
        out["protect_from_light"] = True
    if "moisture" in low or "dry place" in low:
        out["protect_from_moisture"] = True
    return out


def clean_image_url(url: str) -> str:
    """Remove Gumlet watermark layer transforms from 1mg CDN URLs."""
    cleaned = _WATERMARK_RE.sub("", url.strip())
    return _MULTI_SLASH_RE.sub("/", cleaned)


def _is_real_product_image(url: str) -> bool:
    low = url.lower()
    return not any(marker in low for marker in _PLACEHOLDER_MARKERS)


def _pick_images(images: Any, ld_image: Any) -> tuple[str | None, list[str]]:
    """Return (primary_unwatermarked_url, all_unwatermarked_urls) skipping placeholders."""
    candidates: list[str] = []
    seen: set[str] = set()

    def _add(raw_url: Any) -> None:
        if not isinstance(raw_url, str) or not raw_url.strip():
            return
        u = clean_image_url(raw_url)
        if not _is_real_product_image(u) or u in seen:
            return
        seen.add(u)
        candidates.append(u)

    if isinstance(images, list):
        for img in images:
            if isinstance(img, dict):
                for key in ("high", "mediumhigh", "medium", "low", "thumbnail"):
                    if img.get(key):
                        _add(img[key])
                        break
            else:
                _add(img)

    if not candidates:
        if isinstance(ld_image, str):
            _add(ld_image)
        elif isinstance(ld_image, list):
            for item in ld_image:
                _add(item)

    primary = candidates[0] if candidates else None
    extra = candidates if len(candidates) > 1 else []
    return primary, extra


def _extract_mrp(dynamic_data: dict[str, Any], ld: dict[str, Any]) -> tuple[float | None, str | None]:
    mixpanel = dynamic_data.get("mixpanelData") or {}
    mrp = mixpanel.get("mrp")
    currency = None

    offers = ld.get("offers")
    if isinstance(offers, dict):
        currency = offers.get("priceCurrency")
        if mrp is None and offers.get("price") is not None:
            mrp = offers.get("price")

    if mrp is None:
        pb = dynamic_data.get("priceBox") or {}
        for entry in pb.get("priceList") or []:
            if isinstance(entry, dict) and isinstance(entry.get("mrp"), dict):
                raw_price = entry["mrp"].get("price", "")
                m = re.search(r"(\d+(?:\.\d+)?)", str(raw_price).replace(",", ""))
                if m:
                    mrp = float(m.group(1))
                    break

    if mrp is not None:
        try:
            mrp_val = float(mrp)
            return mrp_val, currency or "INR"
        except (TypeError, ValueError):
            pass
    return None, currency


_COUNTRY_ORIGIN_RE = re.compile(r"country\s+of\s+origin\s*:\s*([^\r\n]+)", re.I)


def _extract_heading_subsection(html_text: str | None, keyword: str) -> str | None:
    """Extract paragraph/text content directly following a matching HTML subheading."""
    if not html_text or not isinstance(html_text, str):
        return None
    soup = BeautifulSoup(html_text, "html.parser")
    heading_tags = {"h1", "h2", "h3", "h4", "h5", "h6"}
    for h in soup.find_all(heading_tags):
        if keyword in h.get_text(" ", strip=True).lower():
            parts: list[str] = []
            for sib in h.next_siblings:
                name = getattr(sib, "name", None)
                if name in heading_tags:
                    break
                text = sib.get_text(" ", strip=True) if hasattr(sib, "get_text") else str(sib).strip()
                if text:
                    parts.append(text)
            cleaned = _WS_RE.sub(" ", " ".join(parts)).strip()
            return cleaned or None
    return None


def _extract_country_of_origin(footnotes_data: Any) -> str | None:
    """Extract Country of origin from dynamicData.footnotesData Vendor Details entries."""
    if not isinstance(footnotes_data, dict):
        return None
    for entry in footnotes_data.get("footnoteData") or []:
        if not isinstance(entry, dict):
            continue
        display_html = entry.get("displayText") or ""
        text_lines = html.unescape(_TAG_RE.sub(" ", re.sub(r"<br\s*/?>", "\n", str(display_html), flags=re.I)))
        match = _COUNTRY_ORIGIN_RE.search(text_lines)
        if match:
            val = _WS_RE.sub(" ", match.group(1)).strip()
            if val:
                return val
    return None


def _extract_drug_record(url: str, state: dict[str, Any], ld: dict[str, Any]) -> dict[str, Any]:
    dp = state.get("drugPageReducer") or {}
    st = dp.get("staticData") or {}
    dy = dp.get("dynamicData") or {}
    sku = st.get("sku") or {}
    mixpanel = dy.get("mixpanelData") or {}
    pb = dy.get("priceBox") or {}
    pd_data = dy.get("priceData") or {}

    gen_attrs = {
        a.get("label"): a.get("value")
        for a in (st.get("generalInformation") or {}).get("attributesData") or []
        if isinstance(a, dict) and a.get("label")
    }
    fact_attrs = {
        a.get("label"): a.get("value")
        for a in (st.get("factBoxData") or {}).get("attributesData") or []
        if isinstance(a, dict) and a.get("label")
    }

    salt_comp = clean_text(((sku.get("summary") or {}).get("salt_composition") or {}).get("display_text"))
    if not salt_comp:
        salt_comp = clean_text(gen_attrs.get("Contains"))
    ingredients = parse_salt_ingredients(salt_comp)

    rx_status = (ld.get("prescriptionStatus") or "").lower()
    rx_type = (mixpanel.get("rx_otc_type") or "").lower()
    prescription_required: bool | None = None
    if rx_status == "prescription" or rx_type == "rx":
        prescription_required = True
    elif rx_status == "over-the-counter" or rx_type == "otc":
        prescription_required = False

    habit_raw = (fact_attrs.get("Habit Forming") or "").strip().lower()
    habit_forming: bool | None = None
    if habit_raw == "yes":
        habit_forming = True
    elif habit_raw == "no":
        habit_forming = False

    # Safety advice mapping
    safety_map: dict[str, Any] = {}
    interaction_fields: dict[str, Any] = {}
    safety_key_map = {
        "alcohol": "alcoholInteraction",
        "pregnancy": "pregnancyInteraction",
        "breastfeeding": "lactationInteraction",
        "driving": "drivingInteraction",
        "kidney": "kidneyInteraction",
        "liver": "liverInteraction",
    }
    for w in (st.get("safetyAdvice") or {}).get("warnings") or []:
        if not isinstance(w, dict):
            continue
        topic = clean_text(w.get("displayText") or w.get("imageAltText") or w.get("imageCaption"))
        status = clean_text(w.get("label") or (w.get("tag") or {}).get("label"))
        desc = clean_text(w.get("description"))
        if topic and (status or desc):
            entry = prune_empty({"status": status, "description": desc})
            safety_map[topic] = entry
            target_field = safety_key_map.get(topic.lower())
            if target_field:
                interaction_fields[target_field] = entry

    # Fallback warnings from JSON-LD if safetyAdvice missed any
    ld_safety_fallbacks = {
        "alcoholInteraction": ld.get("alcoholWarning"),
        "pregnancyInteraction": ld.get("pregnancyWarning"),
        "lactationInteraction": ld.get("breastfeedingWarning"),
    }
    for k, v in ld_safety_fallbacks.items():
        if k not in interaction_fields and v:
            interaction_fields[k] = clean_text(v)

    # Drug-drug interactions
    drug_interactions = []
    for item in (st.get("interactionWithDrugs") or {}).get("attributesData") or []:
        if not isinstance(item, dict):
            continue
        drug_interactions.append(
            prune_empty(
                {
                    "drug": clean_text(item.get("header")),
                    "severity": clean_text(item.get("severity")),
                    "route": clean_text(item.get("route")),
                    "effect": clean_text(item.get("actionExperience")),
                    "advice": clean_text(item.get("customExperience")),
                }
            )
        )

    # Food / lifestyle interactions
    food_interactions = []
    for item in (st.get("interactionWithLifestyles") or {}).get("attributesData") or []:
        if not isinstance(item, dict):
            continue
        food_interactions.append(
            prune_empty(
                {
                    "factor": clean_text(item.get("header")),
                    "severity": clean_text(item.get("severity")),
                    "effect": clean_text(item.get("actionExperience")),
                    "advice": clean_text(item.get("customExperience")),
                }
            )
        )
    if not food_interactions and ld.get("foodWarning"):
        food_interactions = [{"factor": "Food", "advice": clean_text(ld.get("foodWarning"))}]

    # Missed dose & Overdose from FAQ / Dosage HTML subsections
    dosage_html = (st.get("dosage") or {}).get("content")
    if_miss = None
    for q in (st.get("faq") or {}).get("questionsData") or []:
        if isinstance(q, dict) and "miss" in (q.get("question") or "").lower():
            if_miss = clean_text(q.get("answer"))
            if if_miss:
                break
    if not if_miss:
        if_miss = _extract_heading_subsection(dosage_html, "missed dose")
    overdose_information = _extract_heading_subsection(dosage_html, "overdose")
    country_of_origin = _extract_country_of_origin(dy.get("footnotesData"))

    storage_text = clean_text(((sku.get("storage_condition") or {}).get("display_text")) or gen_attrs.get("Storage"))
    storage_flags = parse_storage_flags(storage_text)

    pack_text = clean_text(pb.get("packSizes") or pd_data.get("packSizes"))
    pack_qty, pack_unit = parse_pack(pack_text)
    mrp, currency = _extract_mrp(dy, ld)
    price_per_unit = round(mrp / pack_qty, 2) if (mrp is not None and pack_qty and pack_qty > 0) else None

    avail = mixpanel.get("sku_availability_status")
    if not avail and pb.get("isSkuInStock") is not None:
        avail = "in_stock" if pb["isSkuInStock"] else "out_of_stock"

    sku_id = sku.get("id") or st.get("id") or dy.get("skuId")
    primary_image, all_images = _pick_images(sku.get("images"), ld.get("image"))
    mfr = sku.get("manufacturer") or {}
    mkt = sku.get("marketer") or {}
    authors = st.get("authorsData") or {}
    last_upd = (authors.get("lastUpdate") or {}).get("date") or ld.get("dateModified")

    categories = [c for c in (mixpanel.get("category_l2"), mixpanel.get("category_l3")) if c]

    mfr_id = mfr.get("id") if mfr.get("name") else mkt.get("id")
    record: dict[str, Any] = {
        "medicine_id": f"1mg_drug_{sku_id}" if sku_id else None,
        "medicineName": sku.get("name") or (st.get("pageTitleData") or {}).get("header") or ld.get("name"),
        "generic_name": ld.get("activeIngredient") or (", ".join(i["ingredient_name"] for i in ingredients) if ingredients else None),
        "brand_name": ld.get("proprietaryName") or sku.get("name"),
        "medicine_type": mixpanel.get("rx_otc_type") or "drug",
        "dosage_form": ld.get("dosageForm"),
        "strength": " + ".join(
            f"{i.get('ingredient_strength', '')}{i.get('ingredient_unit', '')}".strip()
            for i in ingredients
            if i.get("ingredient_strength")
        )
        or None,
        "route_of_administration": ld.get("administrationRoute"),
        "salt_composition": salt_comp,
        "combination_type": ("Combination" if len(ingredients) > 1 else "Single") if ingredients else None,
        "prescription_required": prescription_required,
        "therapeutic_class": sku.get("therapeutic_class") or fact_attrs.get("Therapeutic Class"),
        "drug_category": " > ".join(categories) if categories else None,
        "dosage_unit": ld.get("drugUnit"),
        "habit_forming": habit_forming,
        "ingredients": ingredients,
        "use_of": clean_list_items((st.get("productUses") or {}).get("content")),
        "introduction": clean_text((st.get("productIntroduction") or {}).get("content"))
        or clean_text((st.get("shortIntroduction") or {}).get("content"))
        or clean_text((st.get("interactionWithOthers") or {}).get("content")),
        "benefits": clean_text((st.get("productBenefits") or {}).get("content")),
        "description": clean_text(ld.get("description")),
        "mechanism_of_action": clean_text((st.get("howWorks") or {}).get("content")) or clean_text(ld.get("mechanismOfAction")),
        "how_to_use": clean_text((st.get("howToUse") or {}).get("content")),
        "if_miss": if_miss,
        "overdose_information": overdose_information,
        "fact_box": fact_attrs,
        "warnings_and_precautions": clean_list_items((st.get("quickTips") or {}).get("content")),
        "safety_advise": safety_map,
        "common_side_effect": clean_list_items((st.get("sideEffect") or {}).get("content")),
        "drug_drug_interactions": drug_interactions,
        "food_interactions": food_interactions,
        **interaction_fields,
        "composition_per_unit": salt_comp,
        "packaging": pack_text,
        "package": pack_text,
        "pack_quantity": pack_qty,
        "pack_unit": pack_unit,
        "packaging_type": sku.get("pack_form"),
        "storage": storage_text,
        **storage_flags,
        "product_image_url": primary_image,
        "product_images": all_images,
        "manufacturers": mfr.get("name") or mkt.get("name") or (ld.get("marketer") or {}).get("legalName"),
        "manufacturer_id": str(mfr_id) if mfr_id else None,
        "manufacturer_address": mfr.get("address") or mkt.get("address"),
        "marketer_name": mkt.get("name") or gen_attrs.get("Marketer"),
        "marketer_address": mkt.get("address"),
        "country_of_origin": country_of_origin,
        "mrp": mrp,
        "price_currency": currency if mrp is not None else None,
        "price_per_unit": price_per_unit,
        "availability_status": avail,
        "source_name": "Tata 1mg",
        "source_url": url,
        "source_product_id": str(sku_id) if sku_id else None,
        "source_last_updated": last_upd,
        "lastupdate": last_upd,
        "reviewed_by": (authors.get("reviewer") or {}).get("name"),
    }
    return record


def _extract_otc_record(url: str, state: dict[str, Any], ld: dict[str, Any]) -> dict[str, Any]:
    op = state.get("otcPageReducer") or {}
    st = op.get("staticData") or {}
    dy = op.get("dynamicData") or {}
    sku = st.get("sku") or {}
    mixpanel = dy.get("mixpanelData") or {}
    pb = dy.get("priceBox") or {}

    pack_text = clean_text(pb.get("packSizes") or (dy.get("priceData") or {}).get("packSizes"))
    pack_qty, pack_unit = parse_pack(pack_text)
    mrp, currency = _extract_mrp(dy, ld)
    price_per_unit = round(mrp / pack_qty, 2) if (mrp is not None and pack_qty and pack_qty > 0) else None

    avail = mixpanel.get("sku_availability_status")
    if not avail and pb.get("isSkuInStock") is not None:
        avail = "in_stock" if pb["isSkuInStock"] else "out_of_stock"

    storage_text = clean_text((sku.get("storage_handling") or {}).get("display_text") if isinstance(sku.get("storage_handling"), dict) else sku.get("storage_handling"))
    storage_flags = parse_storage_flags(storage_text)

    key_ing_raw = sku.get("key_ingredients")
    key_ing_src = (
        key_ing_raw.get("display_text") or key_ing_raw.get("content")
        if isinstance(key_ing_raw, dict)
        else key_ing_raw
    )
    key_ing_list = clean_list_items(key_ing_src)
    key_ing_text = ", ".join(key_ing_list) if key_ing_list else clean_text(key_ing_src)

    def _sku_field(key: str) -> str:
        val = sku.get(key)
        if isinstance(val, dict):
            return clean_text(val.get("display_text") or val.get("content"))
        return clean_text(val)

    def _sku_list(key: str) -> list[str]:
        val = sku.get(key)
        if isinstance(val, dict):
            return clean_list_items(val.get("display_text") or val.get("content"))
        return clean_list_items(val)

    sku_id = sku.get("id") or st.get("id") or dy.get("skuId")
    primary_image, all_images = _pick_images(sku.get("images"), ld.get("image"))
    mfr = sku.get("manufacturer") or {}
    mkt = sku.get("marketer") or {}
    mfr_id = mfr.get("id") if mfr.get("name") else mkt.get("id")
    categories = [c for c in (mixpanel.get("category_l1"), mixpanel.get("category_l2"), mixpanel.get("category_l3")) if c]

    record: dict[str, Any] = {
        "medicine_id": f"1mg_otc_{sku_id}" if sku_id else None,
        "medicineName": sku.get("name") or (st.get("pageTitleData") or {}).get("header") or ld.get("name"),
        "brand_name": (ld.get("brand") or {}).get("name") if isinstance(ld.get("brand"), dict) else None,
        "medicine_type": mixpanel.get("rx_otc_type") or "otc",
        "prescription_required": False,
        "drug_category": " > ".join(categories) if categories else None,
        "salt_composition": key_ing_text,
        "ingredients": [{"ingredient_name": x} for x in key_ing_list] if key_ing_list else None,
        "use_of": _sku_list("usage"),
        "introduction": _sku_field("product_summary") or _sku_field("overview"),
        "benefits": _sku_field("key_benefits"),
        "description": _sku_field("product_description") or _sku_field("description") or clean_text(ld.get("description")),
        "mechanism_of_action": _sku_field("how_it_works"),
        "how_to_use": _sku_field("directions_for_use"),
        "recommended_dosage": _sku_field("dosage"),
        "warnings_and_precautions": _sku_list("precautions_warnings") or _sku_list("quick_tips"),
        "common_side_effect": _sku_list("side_effects"),
        "packaging": pack_text,
        "package": pack_text,
        "pack_quantity": pack_qty,
        "pack_unit": pack_unit,
        "packaging_type": sku.get("pack_form"),
        "storage": storage_text,
        **storage_flags,
        "product_image_url": primary_image,
        "product_images": all_images,
        "manufacturers": mfr.get("name") or mkt.get("name") or (ld.get("marketer") or {}).get("legalName"),
        "manufacturer_id": str(mfr_id) if mfr_id else None,
        "manufacturer_address": mfr.get("address") or mkt.get("address"),
        "marketer_name": mkt.get("name"),
        "marketer_address": mkt.get("address"),
        "mrp": mrp,
        "price_currency": currency if mrp is not None else None,
        "price_per_unit": price_per_unit,
        "availability_status": avail,
        "source_name": "Tata 1mg",
        "source_url": url,
        "source_product_id": str(sku_id) if sku_id else None,
    }
    return record


def _extract_generic_record(url: str, state: dict[str, Any]) -> dict[str, Any]:
    gp = (state.get("genericSaltPageReducer") or {}).get("data") or {}
    comp = (gp.get("composition") or {}).get("value") or {}
    salt_id = comp.get("id") or (state.get("genericSaltPageReducer") or {}).get("saltId")
    name = comp.get("name") or (gp.get("headerInfo") or {}).get("header")

    def _comp_text(key: str) -> str:
        val = comp.get(key)
        if isinstance(val, dict):
            return clean_text(val.get("displayText") or val.get("content"))
        return clean_text(val)

    def _comp_list(key: str) -> list[str]:
        val = comp.get(key)
        items: list[str] = []
        if isinstance(val, dict):
            html_or_txt = val.get("displayText") or val.get("content")
            if html_or_txt:
                items.extend(clean_list_items(html_or_txt))
            if not items and isinstance(val.get("values"), list):
                for entry in val["values"]:
                    if isinstance(entry, dict):
                        nested = entry.get("values")
                        if isinstance(nested, list) and nested:
                            items.extend(clean_text(str(x)) for x in nested if clean_text(str(x)))
                        else:
                            items.extend(clean_list_items(entry.get("displayText") or entry.get("content")))
                    elif isinstance(entry, str):
                        items.extend(clean_list_items(entry))
        elif isinstance(val, list):
            items.extend(clean_text(str(x)) for x in val if clean_text(str(x)))
        else:
            items.extend(clean_list_items(val))
        return list(dict.fromkeys(i for i in items if i))

    author_data = gp.get("authorData") or {}
    raw_last_updated = author_data.get("lastUpdated")
    last_updated = (
        raw_last_updated.get("lastUpdatedValue")
        if isinstance(raw_last_updated, dict)
        else raw_last_updated
    )
    warnings_list = _comp_list("precautions") or list(
        dict.fromkeys(clean_list_items((gp.get("expertAdvice") or {}).get("displayText")))
    )
    record: dict[str, Any] = {
        "medicine_id": f"1mg_generic_{salt_id}" if salt_id else None,
        "medicineName": name,
        "generic_name": name,
        "medicine_type": "generic",
        "salt_composition": name,
        "use_of": _comp_list("uses"),
        "mechanism_of_action": _comp_text("mechanismOfAction"),
        "common_side_effect": _comp_list("sideEffects"),
        "warnings_and_precautions": warnings_list,
        "if_miss": _comp_text("missedDose"),
        "source_name": "Tata 1mg",
        "source_url": url,
        "source_product_id": str(salt_id) if salt_id else None,
        "source_last_updated": last_updated,
        "lastupdate": last_updated,
    }
    return record


def extract_1mg_record(url: str, html_text: str) -> dict[str, Any] | None:
    """Parse a Tata 1mg HTML page and return a pruned schema dict (no empty fields)."""
    state, ld = parse_embedded_payload(html_text)
    if not state and not ld:
        return None

    path = urlparse(url).path.lower()
    if path.startswith("/drugs/") or "drugPageReducer" in state:
        raw = _extract_drug_record(url, state, ld)
    elif path.startswith("/otc/") or "otcPageReducer" in state:
        raw = _extract_otc_record(url, state, ld)
    elif path.startswith("/generics/") or "genericSaltPageReducer" in state:
        raw = _extract_generic_record(url, state)
    else:
        return None

    raw["extraction_version"] = EXTRACTION_VERSION

    pruned = prune_empty(raw)
    if not pruned or not pruned.get("medicineName"):
        return None

    hash_payload = {
        k: v
        for k, v in pruned.items()
        if k not in ("extracted_at", "extraction_version", "content_hash")
    }
    digest = hashlib.sha256(json.dumps(hash_payload, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    pruned["extracted_at"] = datetime.now(timezone.utc).isoformat()
    pruned["content_hash"] = digest
    return pruned
