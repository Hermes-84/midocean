"""Regression tests for stock quarantine, baseline comparison and safe publication."""
import copy
import csv
import io
import json
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from scripts import stock_to_csv as pipeline
from scripts import dropbox_uploader as dropbox
from scripts.feed_checks import check_stock
from scripts.stock_safety import compare_previous_stock, StockSafetyError


TOTAL = 25000
POSITIVE = 20000


def rows():
    return [{"sku": f"SKU{i}", "qty": 10 if i < POSITIVE else 0}
            for i in range(TOTAL)]


def csv_bytes(items):
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=["sku", "qty"])
    writer.writeheader()
    writer.writerows({"sku": row["sku"], "qty": row["qty"]} for row in items)
    return output.getvalue().encode("utf-8")


class ComparisonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.previous = csv_bytes(rows())
        cls.products = [{"variants": [{"sku": f"SKU{i}"} for i in range(TOTAL)]}]

    def test_existing_zeroes_are_not_new_losses(self):
        result = compare_previous_stock(self.previous, rows())
        self.assertEqual(result["previous_positive"], POSITIVE)
        self.assertEqual(result["newly_zeroed_count"], 0)
        self.assertEqual(result["unavailable_ratio"], 0)

    def test_exactly_25_percent_is_allowed(self):
        current = rows()
        for row in current[:5000]:
            row["qty"] = 0
        result = compare_previous_stock(self.previous, current)
        self.assertEqual(result["newly_zeroed_count"], 5000)
        self.assertEqual(result["unavailable_ratio"], .25)

    def test_one_more_than_25_percent_is_blocked(self):
        current = rows()
        for row in current[:5001]:
            row["qty"] = 0
        with self.assertRaisesRegex(StockSafetyError, "AZZERAMENTI_ECCESSIVI.*5001/20000"):
            compare_previous_stock(self.previous, current)

    def test_missing_previously_positive_skus_count_as_losses(self):
        result = compare_previous_stock(self.previous, rows()[10:])
        self.assertEqual(result["missing_previous_positive_count"], 10)
        self.assertEqual(result["newly_zeroed_count"], 0)
        with self.assertRaisesRegex(StockSafetyError, "AZZERAMENTI_ECCESSIVI"):
            compare_previous_stock(self.previous, rows()[5001:])

    def test_new_positive_skus_cannot_mask_losses(self):
        current = rows()
        for row in current[:5001]:
            row["qty"] = 0
        for row in current[POSITIVE:]:
            row["qty"] = 10
        current.extend({"sku": f"NEW{i}", "qty": 50} for i in range(5000))
        with self.assertRaisesRegex(StockSafetyError, "AZZERAMENTI_ECCESSIVI.*5001/20000"):
            compare_previous_stock(self.previous, current)

    def test_malformed_baselines_fail_closed(self):
        malformed = [b"sku,qty\nSKU0,1\n", b"wrong,header\na,b\n", b"\xff"]
        for change in ("duplicate", "NaN", "fractional", "negative", "empty_sku"):
            previous = rows()
            if change == "duplicate":
                previous[-1] = dict(previous[0])
            elif change == "empty_sku":
                previous[0]["sku"] = ""
            else:
                previous[0]["qty"] = {"NaN": "NaN", "fractional": "1.5", "negative": -1}[change]
            malformed.append(csv_bytes(previous))
        for data in malformed:
            with self.subTest(data=data[:30]):
                with self.assertRaisesRegex(StockSafetyError, "BASELINE_NON_VALIDA"):
                    compare_previous_stock(data, rows())

    def test_quarantine_counts_as_a_loss_and_recovers_automatically(self):
        current = rows()
        current.extend({"sku": f"SKU{i}", "qty": 0} for i in range(20))
        evidence = check_stock(current, self.products, datetime.now(timezone.utc).isoformat())
        self.assertEqual(len(current), TOTAL)
        self.assertEqual(len(evidence["conflicting_duplicates"]), 20)
        result = compare_previous_stock(self.previous, current)
        self.assertEqual(result["newly_zeroed_count"], 20)
        recovered = rows()
        check_stock(recovered, self.products, datetime.now(timezone.utc).isoformat())
        recovery = compare_previous_stock(csv_bytes(current), recovered)
        self.assertEqual(recovery["newly_zeroed_count"], 0)
        self.assertEqual(recovered[0]["qty"], 10)

    def test_identical_duplicates_do_not_inflate_stock(self):
        current = rows()
        current.extend(copy.deepcopy(current[:20]))
        evidence = check_stock(current, self.products, datetime.now(timezone.utc).isoformat())
        self.assertEqual(len(current), TOTAL)
        self.assertEqual(evidence["identical_duplicate_rows"], 20)
        self.assertEqual(current[0]["qty"], 10)

    def test_widespread_conflicts_still_block(self):
        current = rows()
        current.extend({"sku": f"SKU{i}", "qty": 0} for i in range(126))
        with self.assertRaisesRegex(ValueError, "Widespread conflicting stock"):
            check_stock(current, self.products, datetime.now(timezone.utc).isoformat())


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.events = []
        self.original = csv_bytes(rows())
        self.files = {"stock.csv": self.original}
        self.revision = "original-revision"
        self.current = rows()
        self.source_time = datetime.now(timezone.utc).isoformat()
        self.client = Mock()
        self.client.get.side_effect = self.api_get
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.object(pipeline, "OUT", self.temp.name))
        self.stack.enter_context(patch.object(pipeline, "MidoceanClient", return_value=self.client))
        self.download = self.stack.enter_context(patch.object(pipeline, "download_file", side_effect=self.read))
        self.upload = self.stack.enter_context(patch.object(pipeline, "upload_file", side_effect=self.write))
        self.summary = Path(self.temp.name) / "summary.md"
        self.stack.enter_context(patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(self.summary)}))

    def api_get(self, endpoint, **kwargs):
        if endpoint == "gateway/stock/2.0":
            return {"modified_at": self.source_time, "stock": copy.deepcopy(self.current)}
        if endpoint == "gateway/products/2.0":
            return [{"variants": [{"sku": f"SKU{i}"} for i in range(TOTAL)]}]
        raise AssertionError(endpoint)

    def read(self, name):
        self.events.append(("read", name))
        return self.files[name], self.revision if name == "stock.csv" else "backup-revision"

    def write(self, local_path, name, expected_rev=None):
        self.events.append(("write", name, expected_rev))
        if name == "stock.csv":
            self.assertEqual(expected_rev, "original-revision")
            self.assertEqual(self.files["_previous-stock.csv"], self.original)
            self.assertIn(("read", "_previous-stock.csv"), self.events)
        self.files[name] = Path(local_path).read_bytes()
        return "/midocean-export/" + name

    def run_pipeline(self):
        output = io.StringIO()
        with redirect_stdout(output):
            status = pipeline.run()
        return status, output.getvalue()

    def assert_no_publication(self, reason):
        status, output = self.run_pipeline()
        self.assertEqual(status, 1)
        self.upload.assert_not_called()
        self.assertEqual(self.files["stock.csv"], self.original)
        self.assertIn(reason, output)
        self.assertIn("precedente conservato", self.summary.read_text())

    def test_mass_zeroing_blocks_every_upload(self):
        for row in self.current[:5001]:
            row["qty"] = 0
        self.assert_no_publication("AZZERAMENTI_ECCESSIVI")

    def test_stale_origin_blocks_every_upload(self):
        self.source_time = (datetime.now(timezone.utc) - timedelta(hours=37)).isoformat()
        self.assert_no_publication("API_ORIGINE_FERMA")
        self.download.assert_not_called()

    def test_origin_api_failure_blocks_every_upload(self):
        self.client.get.side_effect = RuntimeError("origin unavailable")
        self.assert_no_publication("API_MIDOCEAN")

    def test_dropbox_baseline_failure_blocks_every_upload(self):
        self.download.side_effect = dropbox.DropboxDownloadError("HTTP 503")
        self.assert_no_publication("DROPBOX_LETTURA_PRECEDENTE")

    def test_invalid_baseline_blocks_every_upload(self):
        self.files["stock.csv"] = b"invalid data"
        status, output = self.run_pipeline()
        self.assertEqual(status, 1)
        self.upload.assert_not_called()
        self.assertIn("BASELINE_NON_VALIDA", output)
        self.assertEqual(self.files["stock.csv"], b"invalid data")

    def test_backup_verification_failure_never_changes_live_stock(self):
        def faulty_read(name):
            data, revision = self.read(name)
            return (b"corrupted backup", revision) if name == "_previous-stock.csv" else (data, revision)
        self.download.side_effect = faulty_read
        status, output = self.run_pipeline()
        self.assertEqual(status, 1)
        self.assertIn("BACKUP_NON_VERIFICATO", output)
        self.assertEqual(self.files["stock.csv"], self.original)
        self.assertEqual([call.args[1] for call in self.upload.call_args_list], ["_previous-stock.csv"])

    def test_success_backs_up_then_conditionally_publishes_and_reads_back(self):
        self.current[0]["qty"] = 0
        status, output = self.run_pipeline()
        self.assertEqual(status, 0, output)
        self.assertEqual(self.files["_previous-stock.csv"], self.original)
        self.assertEqual(self.events, [
            ("read", "stock.csv"),
            ("write", "_previous-stock.csv", None),
            ("read", "_previous-stock.csv"),
            ("write", "_source-stock.json", None),
            ("write", "stock.csv", "original-revision"),
            ("read", "stock.csv"),
            ("write", "_stock-check.json", None),
        ])
        report = json.loads(self.files["_stock-check.json"])
        self.assertEqual(report["previous_comparison"]["newly_zeroed_count"], 1)
        self.assertEqual(report["previous_dropbox_rev"], "original-revision")
        self.assertIn("Backup precedente verificato", self.summary.read_text())


if __name__ == "__main__":
    unittest.main()
