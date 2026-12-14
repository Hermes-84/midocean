"""One products/price/print snapshot. Validate both CSVs before publishing either."""
import csv
from datetime import datetime,timezone
from pathlib import Path
from scripts import product_general_to_csv as general, augment_general as enrich, print_to_csv as printing
from scripts.dropbox_uploader import upload_file
from scripts.feed_checks import sku_set, sha, write_json, handling
from scripts.midocean_client import MidoceanClient

class Snapshot:
    def __init__(self):
        self.api = MidoceanClient()
        self.data = {}
    def get(self, path, **kwargs):
        if path not in self.data:
            self.data[path] = self.api.get(path, **kwargs)
        return self.data[path]

def run():
    snapshot = Snapshot()
    general.main(snapshot)
    enrich.main(snapshot, publish=False)
    printing.main(snapshot, publish=False)
    products = snapshot.data["gateway/products/2.0"]
    allowed = sku_set(products)
    folder = Path(general.OUT)
    general_csv, print_csv = folder / "general.csv", folder / "print.csv"
    with general_csv.open(encoding="utf-8-sig", newline="") as src:
        items = list(csv.DictReader(src, strict=True))
    codes = [x["products__product__product_number"] for x in items]
    if len(codes) != len(set(codes)) or "" in codes or not allowed.issubset(codes):
        raise ValueError("Mismatch between source and generated product SKUs")
    if len(set(codes) - allowed) > 10 or sum(bool(x["price"]) for x in items) < .95 * len(items):
        raise ValueError("Too many placeholder rows or incomplete prices")
    with print_csv.open(encoding="utf-8-sig", newline="") as src:
        positions = [x["products__product__product_base_number"] for x in csv.DictReader(src, strict=True)]
    if len(positions) < 93000 or len(set(positions)) < 2700 or "" in positions:
        raise ValueError("Print response incomplete")
    raw = snapshot.data["gateway/printdata/1.0"]
    # Preserve the importer schema and record explicit nulls separately from missing keys.
    by_code = {m["master_code"]: handling(m) for m in printing._extract_products(raw) if m.get("master_code")}
    result = dict(checked_at=datetime.now(timezone.utc).isoformat(),
                  products=len(codes), print_rows=len(positions), print_models=len(set(positions)),
                  general_sha256=sha(general_csv), print_sha256=sha(print_csv), handling=by_code)
    report = folder / "_weekly-check.json"
    write_json(report, result)
    for path in (general_csv, print_csv, report):
        upload_file(str(path), path.name)
    print(f"Published {len(codes)} products, {len(positions)} print rows, {len(set(positions))} print models")

if __name__ == "__main__":
    run()
