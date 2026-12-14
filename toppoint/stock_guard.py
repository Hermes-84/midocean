"""Cross-check each current quantity against the supplier's V4 catalogue."""
import csv
import hashlib
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
from xml.etree import ElementTree as ET

# These archived models and individually suspended colours require review
# before reopening even if a future catalogue resurrects a reference.
ARCHIVED = set("LT82221 LT86713 LT90512 LT98894 LT82365 LT98891 LT53511 LT53508 LT95149 LT92516 LT41510 LT87107 LT95116 LT87772".split())
HELD = {"LT51110-N0010", "LT51110-N0002", "LT98800-N0001"}


def check_time(value, now, hours):
    when = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not -timedelta(hours=2) <= now - when <= timedelta(hours=hours):
        raise ValueError(f"Unexpected source timestamp {value}")


def catalog(path, now):
    root = ET.parse(path).getroot()
    created = root.findtext("Created")
    check_time(created, now, 24 * 10)
    models, allowed = set(), set()
    for product in root.findall("Products/Product"):
        model = (product.findtext("Product_Id") or "").strip()
        if not model or model in models:
            raise ValueError("Invalid/duplicate model")
        models.add(model)
        colors = [c.get("id") for c in product.findall("Colors/Color")] or ["N0999"]
        for color in colors:
            sku = f"{model}-{color}"
            if not color or sku in allowed:
                raise ValueError("Invalid/duplicate colour")
            allowed.add(sku)
    if len(models) < 1700 or len(allowed) < 5550:
        raise ValueError("Incomplete V4 catalogue")
    return created, allowed


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def validate_weekly(xml, csv_path, dpo_path):
    created, allowed = catalog(xml, datetime.now(timezone.utc))
    with csv_path.open(encoding="utf-8-sig", newline="") as stream:
        sku = [r["products__product__product_id"] + "-" + r["products__product__color_code"]
               for r in csv.DictReader(stream, strict=True)]
    if len(sku) != len(allowed) or set(sku) != allowed:
        raise ValueError("Products.csv does not match V4 colour pairs")
    with dpo_path.open(encoding="utf-8-sig", newline="") as stream:
        lines = sum(1 for _ in csv.DictReader(stream, strict=True))
    if lines < 1000:
        raise ValueError("Incomplete DPO file")
    print(f"V4 {created}: {len(sku)} exact rows, DPO {lines}, SHA256 {digest(csv_path)}")


def protect(raw, products, output, report, now=None):
    now = now or datetime.now(timezone.utc)
    catalog_date, allowed = catalog(products, now)
    tree = ET.parse(raw)
    root = tree.getroot()
    created = root.findtext("Created")
    check_time(created, now, 36)
    seen, suppressed, negative, released = set(), [], 0, 0
    for p in root.findall("Products/Product"):
        sku = (p.findtext("ID") or "").strip()
        if not sku or sku in seen:
            raise ValueError("Invalid/duplicate stock SKU")
        seen.add(sku)
        quantity = int(p.findtext("Stock"))
        reason = ("hold" if sku in HELD or sku.split("-")[0] in ARCHIVED
                  else "not_in_v4" if sku not in allowed else "")
        if reason:
            suppressed.append([sku, quantity, reason])
            p.find("Stock").text = "0"
            for incoming in p.findall("Incoming_Stock"):
                incoming.clear()
        elif quantity < 0:
            negative += 1
            p.find("Stock").text = "0"
        elif quantity > 0:
            released += 1
    if (len(seen) < 8500 or len(seen & allowed) < .96 * len(allowed)
            or len(suppressed) > .47 * len(seen) or released < .50 * len(allowed)):
        raise ValueError("Abnormal stock volume or catalogue coverage")
    tree.write(output, encoding="utf-8", xml_declaration=True)
    audit = dict(checked_at=now.isoformat(), stock_date=created, products_date=catalog_date,
                 stock_rows=len(seen), catalog_rows=len(allowed), published_positive=released,
                 negative_to_zero=negative, missing_stock=sorted(allowed-seen),
                 withheld=suppressed, raw_sha256=digest(raw), catalog_sha256=digest(products),
                 stock_sha256=digest(output))
    report.write_text(json.dumps(audit, ensure_ascii=False), encoding="utf-8")
    print(f"Stock {created}, catalogue {catalog_date}, {len(seen)} rows, {len(suppressed)} held, {released} positive")
    return audit
