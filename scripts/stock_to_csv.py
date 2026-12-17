# scripts/stock_to_csv.py
from __future__ import annotations
import os, pandas as pd
from scripts.midocean_client import MidoceanClient
from pathlib import Path
from scripts.feed_checks import check_stock, sha, write_json
from scripts.utils import write_csv, log
from scripts.dropbox_uploader import upload_file, download_file
from scripts.stock_safety import compare_previous_stock, StockSafetyError

OUT = os.getenv("OUT_DIR", "out")
FILENAME = "stock.csv"

COLUMNS = [
    "supplier","date","time","sku","qty",
    "first_arrival_date","first_arrival_qty",
    "next_arrival_date","next_arrival_qty",
]

def _i(x):
    try:
        if x is None or x == "": return 0
        if isinstance(x, (int, float)): return int(x)
        s = str(x).strip()
        # gestisci "4,22" o "4.22"
        s = s.replace(",", ".")
        return int(float(s))
    except Exception:
        return 0

def main(progress=None):
    progress = progress if progress is not None else {}
    progress["stage"] = "API_MIDOCEAN"
    client = MidoceanClient()
    # JSON esplicito
    data = client.get("gateway/stock/2.0", accept="text/json")

    progress["stage"] = "CONTROLLO_STOCK"
    stock = []
    items = data.get("stock") if isinstance(data, dict) else data
    if not isinstance(items, list):
        items = []

    for s in items:
        # qty robusto: qty | quantity | available | stock | QTY
        qty = s.get("qty")
        if qty in (None, ""):
            for k in ("quantity","available","stock","QTY","Quantity","AVAILABLE","STOCK"):
                if s.get(k) not in (None, ""):
                    qty = s.get(k); break

        if qty in (None, "") or isinstance(qty, bool):
            raise ValueError("Current quantity missing")
        number = float(str(qty).strip().replace(",", "."))
        if not number.is_integer():
            raise ValueError("Invalid current quantity")
        row = {
            "supplier": os.getenv("SUPPLIER_NAME","Mid Ocean Brands"),
            "date": data.get("modified_at","")[:10] if isinstance(data,dict) else "",
            "time": data.get("modified_at","")[11:19] if isinstance(data,dict) else "",
            "sku": s.get("sku") or s.get("id") or s.get("product") or "",
            "qty": int(number),
            "first_arrival_date": s.get("first_arrival_date") or "",
            "first_arrival_qty": _i(s.get("first_arrival_qty")),
            "next_arrival_date": s.get("next_arrival_date") or "",
            "next_arrival_qty": _i(s.get("next_arrival_qty")),
        }
        stock.append(row)

    folder = Path(OUT)
    folder.mkdir(exist_ok=True, parents=True)
    raw, receipt = folder / "_source-stock.json", folder / "_stock-check.json"
    write_json(raw, data)
    progress["stage"] = "API_MIDOCEAN"
    products = client.get("gateway/products/2.0", accept="text/json",
                          params={"language": os.getenv("MIDOCEAN_LANGUAGE") or "it"})
    progress["stage"] = "CONTROLLO_STOCK"
    evidence = check_stock(stock, products, data["modified_at"])
    # 2026-12-17: compare the normalized output, including quarantined SKUs,
    # with the last published CSV. No Dropbox write occurs before these checks.
    progress["stage"] = "DROPBOX_LETTURA_PRECEDENTE"
    previous, previous_rev = download_file(FILENAME)
    progress["stage"] = "CONFRONTO_STOCK"
    evidence["previous_comparison"] = compare_previous_stock(previous, stock)
    evidence["previous_dropbox_rev"] = previous_rev
    df = pd.DataFrame(stock, columns=COLUMNS)
    out_path = os.path.join(OUT, FILENAME)
    write_csv(df, out_path)
    evidence.update(stock_sha256=sha(out_path), source_sha256=sha(raw))
    previous_path = folder / "_previous-stock.csv"
    previous_path.write_bytes(previous)
    evidence["previous_stock_sha256"] = sha(previous_path)
    write_json(receipt, evidence)
    progress["stage"] = "DROPBOX_BACKUP"
    upload_file(str(previous_path), previous_path.name)
    backup, _ = download_file(previous_path.name)
    if backup != previous:
        raise StockSafetyError("BACKUP_NON_VERIFICATO: copia del feed precedente non conforme; pubblicazione bloccata.")
    progress["stage"] = "DROPBOX_SORGENTE"
    upload_file(str(raw), raw.name)
    progress["stage"] = "DROPBOX_PUBBLICAZIONE"
    progress["publication_started"] = True
    dest = upload_file(out_path, FILENAME, expected_rev=previous_rev)
    progress["stage"] = "DROPBOX_VERIFICA"
    saved, _ = download_file(FILENAME)
    if saved != Path(out_path).read_bytes():
        raise StockSafetyError("VERIFICA_DROPBOX_FALLITA: il file riletto non corrisponde al CSV validato; backup precedente disponibile.")
    progress["stage"] = "DROPBOX_RAPPORTO"
    upload_file(str(receipt), receipt.name)
    log.info("stock rows=%s, withheld=%s, positive=%s", len(stock), len(evidence["withheld"]), evidence["published_positive"])
    log.info("Uploaded to Dropbox → %s", dest)
    comparison = evidence["previous_comparison"]
    summary = (f"Stock pubblicato e riletto: {len(stock)} SKU. "
               f"Prima disponibili: {comparison['previous_positive']}; "
               f"ora a zero: {comparison['newly_zeroed_count']}; "
               f"mancanti: {comparison['missing_previous_positive_count']}; "
               f"variazione: {comparison['unavailable_ratio']:.2%}; soglia: 25%. "
               "Backup precedente verificato.")
    print(summary)
    _summary("Aggiornamento stock riuscito", summary)


def _summary(title, text):
    path = os.getenv("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as target:
            target.write(f"## {title}\n\n{text}\n")


def run():
    progress = {"stage": "CONFIGURAZIONE", "publication_started": False}
    try:
        main(progress)
    except Exception as exc:
        stage = progress["stage"]
        if isinstance(exc, StockSafetyError):
            reason = str(exc)
        elif stage == "CONTROLLO_STOCK" and isinstance(exc, ValueError):
            if "Expired or future-dated stock" in str(exc):
                reason = "API_ORIGINE_FERMA: stock piu vecchio di 36 ore o con data futura non valida."
            else:
                reason = f"DATI_STOCK_NON_VALIDI: {exc}"
        else:
            labels = {
                "API_MIDOCEAN": "API di origine non raggiungibile o risposta non valida",
                "DROPBOX_LETTURA_PRECEDENTE": "impossibile leggere il feed precedente da Dropbox",
                "DROPBOX_BACKUP": "impossibile salvare o verificare il backup su Dropbox",
                "DROPBOX_SORGENTE": "impossibile salvare la sorgente su Dropbox",
                "DROPBOX_PUBBLICAZIONE": "scrittura Dropbox fallita o revisione cambiata",
                "DROPBOX_VERIFICA": "impossibile verificare il file pubblicato su Dropbox",
                "DROPBOX_RAPPORTO": "impossibile salvare il rapporto su Dropbox",
            }
            reason = f"{stage}: {labels.get(stage, 'errore durante i controlli')} ({type(exc).__name__})."
        state = ("Pubblicazione iniziata: verificare l'esito della scrittura; backup precedente disponibile."
                 if progress["publication_started"] else "Feed stock.csv precedente conservato: nessuna sovrascrittura.")
        message = f"{reason} {state}"
        escaped = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        print(f"::error title=MidOcean - aggiornamento stock bloccato::{escaped}")
        _summary("Aggiornamento stock bloccato", message)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(run())


