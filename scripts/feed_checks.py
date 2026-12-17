"""Protect importer files from incomplete snapshots and stock-only items."""
import hashlib
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

HELD = {"MO2349-60"}

def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def write_json(path, data):
    Path(path).write_text(json.dumps(data, ensure_ascii=False, separators=(",",":")), encoding="utf-8")

def sku_set(products):
    if isinstance(products, dict):
        products = products.get("products") or products.get("data") or []
    skus = []
    for model in products:
        for v in model.get("variants") or model.get("items") or []:
            skus.append(str(v.get("sku") or v.get("product_number") or v.get("product_code") or "").strip())
    if not 19500 <= len(skus) or "" in skus or len(set(skus)) != len(skus):
        raise ValueError("Malformed, duplicate or incomplete products response")
    return set(skus)

def check_stock(rows, products, modified_at):
    stamp = datetime.fromisoformat(modified_at.replace("Z","+00:00"))
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=ZoneInfo("Europe/Rome"))
    now = datetime.now(timezone.utc)
    if not -timedelta(hours=2) <= now - stamp <= timedelta(hours=36):
        raise ValueError("Expired or future-dated stock")
    allowed = sku_set(products)
    # 2026-12-17: collapse upstream repeats and quarantine conflicting SKUs.
    # Never sum quantities or choose a positive value from conflicting records.
    unique = {}
    duplicate_rows = 0
    conflicts = {}
    for row in rows:
        sku = row["sku"]
        if sku in unique:
            if row != unique[sku]:
                if sku not in conflicts:
                    conflicts[sku] = [dict(unique[sku])]
                conflicts[sku].append(dict(row))
            else:
                duplicate_rows += 1
        else:
            unique[sku] = row
    if len(conflicts) > .005 * len(allowed):
        raise ValueError(f"Widespread conflicting stock: {len(conflicts)} SKUs of {len(allowed)} catalogue SKUs")
    rows[:] = unique.values()
    actual = {r["sku"].strip() for r in rows}
    if (len(rows) < 24500 or "" in actual or len(actual) != len(rows)
            or len(actual & allowed) < .94 * len(allowed)):
        raise ValueError(
            "Stock truncated, duplicate or low catalogue overlap: "
            f"rows={len(rows)}, minimum=24500, unique={len(actual)}, "
            f"blank_sku={'' in actual}, catalogue={len(allowed)}, "
            f"matched={len(actual & allowed)}, required={.94 * len(allowed):.2f}"
        )
    withheld = []
    for r in rows:
        sku = r["sku"]
        if sku != sku.strip():
            raise ValueError("Untrimmed SKU")
        if sku not in allowed or sku in HELD or sku in conflicts:
            reason = "conflicting_duplicate" if sku in conflicts else ("hold" if sku in HELD else "not_in_products")
            withheld.append([sku, r["qty"], reason])
            r.update(qty=0, first_arrival_date="", first_arrival_qty=0,
                     next_arrival_date="", next_arrival_qty=0)
        elif r["qty"] < 0:
            r["qty"] = 0
    positive = sum(r["qty"] > 0 for r in rows)
    if positive < len(allowed) * .45 or len(withheld) > .35 * len(rows):
        raise ValueError("Abnormal available/withheld stock")
    return dict(checked_at=now.isoformat(), source_time=modified_at, stock_rows=len(rows),
                catalog_rows=len(allowed), withheld=withheld, published_positive=positive,
                identical_duplicate_rows=duplicate_rows,
                conflicting_duplicates=conflicts,
                missing_stock=sorted(allowed-actual),
                catalog_sha256=hashlib.sha256("\n".join(sorted(allowed)).encode()).hexdigest())

def handling(master):
    if "print_manipulation" not in master:
        return "missing"
    value = master["print_manipulation"]
    if value is None:
        return "NONE"
    return str(value).strip() or "missing"

