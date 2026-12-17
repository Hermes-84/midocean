"""2026-12-17: compare stock with the last published feed before any upload."""
import csv
import io
from decimal import Decimal, InvalidOperation

MAX_ZEROING_RATIO = .25


class StockSafetyError(ValueError):
    pass


def compare_previous_stock(previous_csv, current_rows):
    """Count positive-to-zero OR missing SKUs, independent of new availability."""
    try:
        reader = csv.DictReader(io.StringIO(previous_csv.decode("utf-8-sig")), strict=True)
        if not reader.fieldnames or not {"sku", "qty"}.issubset(reader.fieldnames):
            raise ValueError("Missing stock columns")
        previous = {}
        for row in reader:
            sku = row["sku"]
            value = Decimal(row["qty"])
            if (None in row or not sku or sku != sku.strip() or sku in previous
                    or not value.is_finite() or value < 0 or value != value.to_integral_value()):
                raise ValueError("Invalid previous stock row")
            previous[sku] = int(value)
        if len(previous) < 24500:
            raise ValueError("Incomplete previous stock")
    except (UnicodeError, csv.Error, KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise StockSafetyError("BASELINE_NON_VALIDA: ultimo feed Dropbox assente, incompleto o non valido; pubblicazione bloccata.") from exc

    available = {sku for sku, qty in previous.items() if qty > 0}
    if not available:
        raise StockSafetyError("BASELINE_NON_VALIDA: il feed precedente non contiene disponibilita positive.")
    current = {row["sku"]: row["qty"] for row in current_rows}
    if len(current) != len(current_rows):
        raise StockSafetyError("DATI_NON_VALIDI: codici duplicati dopo la normalizzazione.")
    zeroed = sorted(sku for sku in available if sku in current and current[sku] <= 0)
    missing = sorted(available - current.keys())
    count = len(zeroed) + len(missing)
    ratio = count / len(available)
    if ratio > MAX_ZEROING_RATIO:
        raise StockSafetyError(
            f"AZZERAMENTI_ECCESSIVI: {count}/{len(available)} SKU prima disponibili "
            f"ora a zero o mancanti ({ratio:.3%}); soglia 25%. "
            f"A zero: {len(zeroed)}; mancanti: {len(missing)}."
        )
    return dict(previous_rows=len(previous), previous_positive=len(available),
                newly_zeroed_count=len(zeroed), missing_previous_positive_count=len(missing),
                unavailable_ratio=ratio, max_unavailable_ratio=MAX_ZEROING_RATIO,
                newly_zeroed_skus=zeroed, missing_previous_positive_skus=missing)
