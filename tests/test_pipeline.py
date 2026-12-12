import importlib.util
import json
import sys
import unittest
from pathlib import Path

try:
    import yaml
except ImportError:
    yaml = None

try:
    from jsonschema import validate
except ImportError:
    validate = None


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "flink_job"))

from pipeline_logic import (  # noqa: E402
    aggregate_sliding_window,
    aggregate_tumbling_window,
    classify_payment,
    dynamic_session_gap_ms,
    is_late,
    watermark_for_max_timestamp,
)


class WatermarkTests(unittest.TestCase):
    def test_bounded_out_of_orderness_watermark_progresses(self):
        self.assertEqual(watermark_for_max_timestamp(100_000, 30_000), 70_000)

    def test_late_event_is_after_its_window_has_closed(self):
        self.assertTrue(is_late(event_time_ms=69_999, watermark_ms=70_000))
        self.assertFalse(is_late(event_time_ms=70_000, watermark_ms=70_000))

    def test_duplicate_and_late_events_are_classified_for_dlq(self):
        self.assertEqual(classify_payment(40_000, 70_000, False), "late_after_watermark")
        self.assertEqual(classify_payment(80_000, 70_000, True), "duplicate_event")
        self.assertEqual(classify_payment(80_000, 70_000, False), "process")


class WindowCalculationTests(unittest.TestCase):
    def test_tumbling_window_totals_region_throughput(self):
        values = [{"amount": 10.25}, {"amount": 24.75}, {"amount": 15.00}]
        metric = aggregate_tumbling_window("eu-central", values, 60_000, 120_000)

        self.assertEqual(metric["transaction_count"], 3)
        self.assertEqual(metric["total_amount"], 50.0)
        self.assertEqual(metric["avg_amount"], 16.67)
        self.assertEqual(metric["region"], "eu-central")

    def test_sliding_window_calculates_average(self):
        values = [{"amount": 20.0}, {"amount": 30.0}, {"amount": 50.0}]
        metric = aggregate_sliding_window("acct-0001", values, 0, 300_000)

        self.assertEqual(metric["window_count"], 3)
        self.assertEqual(metric["window_average"], 33.33)
        self.assertEqual(metric["account_id"], "acct-0001")

    def test_mobile_and_web_sessions_use_dynamic_gaps(self):
        self.assertEqual(dynamic_session_gap_ms("ios"), 30 * 60 * 1000)
        self.assertEqual(dynamic_session_gap_ms("android"), 30 * 60 * 1000)
        self.assertEqual(dynamic_session_gap_ms("web"), 15 * 60 * 1000)


class SchemaAndInfrastructureTests(unittest.TestCase):
    def test_payment_payload_passes_schema(self):
        if validate is None:
            self.skipTest("jsonschema is not installed")
        schema = json.loads((ROOT / "schemas/payment-transactions.json").read_text())
        payment = {
            "event_id": "event-1",
            "account_id": "acct-0001",
            "transaction_id": "txn-1",
            "amount": 42.50,
            "currency": "USD",
            "region": "us-east",
            "merchant": "CloudNova",
            "status": "approved",
            "event_time": "2026-12-10T11:00:00Z",
        }
        validate(instance=payment, schema=schema)

    def test_account_id_is_rejected_outside_strict_pattern(self):
        if validate is None:
            self.skipTest("jsonschema is not installed")
        schema = json.loads((ROOT / "schemas/payment-transactions.json").read_text())
        payment = {
            "event_id": "event-1",
            "account_id": "bad-id",
            "transaction_id": "txn-1",
            "amount": 42.50,
            "currency": "USD",
            "region": "us-east",
            "merchant": "CloudNova",
            "status": "approved",
            "event_time": "2026-12-10T11:00:00Z",
        }
        with self.assertRaises(Exception):
            validate(instance=payment, schema=schema)

    def test_compose_has_required_pipeline_services_and_topics(self):
        if yaml is None:
            self.skipTest("PyYAML is not installed")
        compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
        services = compose["services"]
        self.assertTrue({"kafka", "schema-registry", "jobmanager", "taskmanager",
                         "postgres", "dashboard", "producer", "flink-job"} <= set(services))
        topic_init = services["topic-init"]["command"][0]
        for topic in (
            "payment-transactions",
            "user-activity-logs",
            "account-profiles",
            "payment-transactions-dlq",
            "transaction-window-metrics",
        ):
            self.assertIn(topic, topic_init)

    def test_postgres_init_uses_valid_primary_key_definitions(self):
        sql = (ROOT / "postgres/init.sql").read_text()
        self.assertNotIn("NOT NOT", sql)


@unittest.skipUnless(
    importlib.util.find_spec("pyflink") is not None,
    "PyFlink integration dependencies are only installed in the Flink container",
)
class FlinkIntegrationTests(unittest.TestCase):
    def test_local_environment_accepts_streaming_configuration(self):
        spec = importlib.util.spec_from_file_location(
            "flink_streaming_job",
            ROOT / "flink_job" / "flink_streaming_job.py",
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        env = module.build_environment()
        self.assertEqual(env.get_parallelism(), 1)


if __name__ == "__main__":
    unittest.main()
