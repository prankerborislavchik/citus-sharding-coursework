from copy import deepcopy
import unittest
import subprocess
import sys

from shop.failure_verification import compare, validate_run


TABLES = [f"{schema}.{table}" for schema in ("shop", "baseline") for table in
          ("order_statuses", "product_categories", "stores", "customers", "products", "orders", "order_items")] + ["pilot.probe", "pilot.persistence_probe"]


def fixture():
    return {"format_version": 1, "tables": {table: {"rows": {}} for table in TABLES},
            "revenue": {"shop": "0.00", "baseline": "0.00"},
            "invariants": {schema: {name: 0 for name in ("orders_without_customer", "items_without_order", "items_without_product", "empty_orders")}
                           for schema in ("shop", "baseline")}, "placements": [{"worker": "worker-1", "shard": 1}]}


class FailureEvidenceTests(unittest.TestCase):
    def test_changed_old_row_cannot_pass_data_preservation(self):
        before = fixture()
        before["tables"]["shop.orders"]["rows"]["[1,\"old\"]"] = "a" * 64
        after = deepcopy(before)
        after["tables"]["shop.orders"]["rows"]["[1,\"old\"]"] = "b" * 64
        result = compare(before, after)
        self.assertFalse(result["success"])
        self.assertTrue(any("shop.orders" in error for error in result["errors"]))

    def test_unaccounted_new_order_cannot_pass_reconciliation(self):
        before = fixture()
        after = deepcopy(before)
        after["tables"]["shop.orders"]["rows"]["[2,\"unexpected\"]"] = "c" * 64
        self.assertFalse(compare(before, after)["success"])

    def test_confirmed_order_accounts_for_exact_new_header_and_lines(self):
        before = fixture()
        after = deepcopy(before)
        after["tables"]["shop.orders"]["rows"]['[2,"11111111-1111-1111-1111-111111111111"]'] = "3d8032b15246cde3a9b7d1bf0b62e958cea3c9637fb56622fea8a267f53c8ce6"
        after["tables"]["shop.order_items"]["rows"]['[2,"11111111-1111-1111-1111-111111111111",1]'] = "314e74af2a26045326e3d74d4f2c3e0270163d7ccbaacab2dd5157a33c8809f5"
        order = {"store_id": 2, "order_id": "11111111-1111-1111-1111-111111111111", "customer_id": 1,
                 "status": "new", "created_at": "2026-10-22T10:00:00Z", "total": "19.98",
                 "items": [{"line_no": 1, "product_id": 1, "title": "Known", "quantity": 2, "unit_price": "9.99", "line_total": "19.98"}]}
        after["revenue"]["shop"] = "19.98"
        self.assertTrue(compare(before, after, [order])["success"])
        order["items"][0]["quantity"] = 3
        self.assertFalse(compare(before, after, [order])["success"])

    def test_incomplete_or_contradictory_evidence_cannot_claim_success(self):
        before = fixture()
        for damage in ("missing_table", "sum", "relationship", "placement", "version"):
            with self.subTest(damage=damage):
                after = deepcopy(before)
                if damage == "missing_table":
                    del after["tables"]["pilot.persistence_probe"]
                elif damage == "sum":
                    after["revenue"]["shop"] = "0.01"
                elif damage == "relationship":
                    after["invariants"]["shop"]["empty_orders"] = 1
                elif damage == "placement":
                    after["placements"][0]["worker"] = "worker-2"
                else:
                    after["format_version"] = 99
                self.assertFalse(compare(before, after)["success"])

    def test_run_needs_observed_outage_and_three_recovery_cycles(self):
        good = {name: {"ok": True} for name in ("coordinator", "affected_catalog", "unaffected_catalog", "affected_order", "unaffected_order", "analytics")}
        down = deepcopy(good)
        down["affected_catalog"]["ok"] = down["affected_order"]["ok"] = down["analytics"]["ok"] = False
        report = {"cycles": [{"phase": "before", "probes": good}, {"phase": "outage", "probes": down}] +
                  [{"phase": "recovery", "probes": deepcopy(good)} for _ in range(3)],
                  "controls": [{"action": "stop", "ok": True, "finished_monotonic": 10.0},
                               {"action": "start", "ok": True, "started_monotonic": 30.0}],
                  "new_order_request": {"ok": True, "started_monotonic": 15.0, "finished_monotonic": 16.0},
                  "confirmed_orders": [{"order_id": "confirmed"}], "comparison": {"success": True},
                  "restored": True, "errors": []}
        self.assertTrue(validate_run(report)["success"])
        report["cycles"].pop()
        self.assertFalse(validate_run(report)["success"])
        report["cycles"].append({"phase": "recovery", "probes": good})
        report["cycles"][1]["probes"] = good
        self.assertFalse(validate_run(report)["success"])

    def test_cli_never_runs_outage_without_explicit_run_flag(self):
        result = subprocess.run([sys.executable, "-m", "shop.failure_verification"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("--run", result.stderr)


if __name__ == "__main__":
    unittest.main()
