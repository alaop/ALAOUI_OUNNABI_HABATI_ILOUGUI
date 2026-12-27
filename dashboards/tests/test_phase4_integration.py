"""Phase 4: read-only HTTP integration tests against the running local portal.

Run explicitly with:
AIRQUALITY_INTEGRATION_URL=http://127.0.0.1:8502 python -m unittest discover -s dashboards/tests -p "test_phase4_integration.py" -v

No dependency beyond the Python standard library. The tests are opt-in: they
skip during a normal offline suite unless AIRQUALITY_INTEGRATION_URL is set.
No existing data, model, Kafka offset or pipeline is modified.
"""
import json
import math
import os
import unittest
from html.parser import HTMLParser
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import urlopen

BASE = os.environ.get("AIRQUALITY_INTEGRATION_URL", "").rstrip("/")
FEATURES = {"pm2_5", "pm10", "no2", "o3", "temperature", "humidity"}
MODULE_ROUTES = {"/catalog/", "/air-quality", "/ml-monitoring", "/dataops"}


class Page(HTMLParser):
    def __init__(self, text):
        super().__init__()
        self.title = ""
        self.in_title = False
        self.module_links = []
        self.home_links = []
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "title":
            self.in_title = True
        if tag == "a":
            href = attributes.get("href")
            if "module" in attributes.get("class", "").split():
                self.module_links.append(href)
            if attributes.get("id") == "aq-portal-home":
                self.home_links.append(href)

    def handle_endtag(self, tag):
        if tag == "title":
            self.in_title = False

    def handle_data(self, data):
        if self.in_title:
            self.title += data


@unittest.skipUnless(BASE, "Définir AIRQUALITY_INTEGRATION_URL pour lancer les tests HTTP.")
class Phase4Integration(unittest.TestCase):
    def get(self, endpoint, expected=200):
        try:
            with urlopen(BASE + endpoint, timeout=60) as response:
                code = response.status
                content = response.read()
                content_type = response.headers.get("Content-Type", "")
                final_url = response.geturl()
        except HTTPError as exc:
            code = exc.code
            content = exc.read()
            content_type = exc.headers.get("Content-Type", "")
            final_url = exc.geturl()
            exc.close()
        except (URLError, TimeoutError) as exc:
            self.fail(f"{endpoint} inaccessible : {exc}")
        self.assertEqual(code, expected, f"{endpoint}: HTTP {code}, attendu {expected}; {content[:300]!r}")
        return content, content_type, final_url

    def json(self, endpoint, expected=200):
        content, content_type, _ = self.get(endpoint, expected)
        self.assertIn("application/json", content_type, endpoint)
        try:
            return json.loads(content)
        except (UnicodeError, ValueError) as exc:
            self.fail(f"{endpoint}: JSON invalide : {exc}")

    def assert_keys(self, value, *keys):
        self.assertIsInstance(value, dict)
        self.assertTrue(set(keys).issubset(value), f"Clés absentes : {set(keys) - set(value)}")

    def assert_count(self, value):
        self.assertIsInstance(value, int)
        self.assertGreaterEqual(value, 0)

    def assert_ratio(self, value):
        if value is not None:
            self.assertIsInstance(value, (int, float))
            self.assertTrue(math.isfinite(value))
            self.assertGreaterEqual(value, 0)
            self.assertLessEqual(value, 1)

    def test_01_portal_links(self):
        body, content_type, _ = self.get("/")
        self.assertIn("text/html", content_type)
        page = Page(body.decode("utf-8"))
        self.assertIn("AirQuality", page.title)
        self.assertEqual(len(page.module_links), 4)
        self.assertEqual(set(page.module_links), MODULE_ROUTES)

    def test_02_independent_pages_and_return_links(self):
        for route in sorted(MODULE_ROUTES):
            with self.subTest(route=route):
                body, content_type, _ = self.get(route)
                self.assertIn("text/html", content_type)
                page = Page(body.decode("utf-8"))
                self.assertIn("AirQuality", page.title)
                self.assertEqual(page.home_links, ["/"])
        _, _, final_url = self.get("/catalog")
        self.assertEqual(urlsplit(final_url).path, "/catalog/")

    def test_03_catalog_metadata(self):
        d = self.json("/catalog/metadata.json")
        self.assert_keys(d, "source", "tables", "sensors")
        self.assertIsInstance(d["tables"], dict)
        self.assertIn("processed_measurements", d["tables"])
        self.assertIn("sensors", d["tables"])
        self.assertIsInstance(d["sensors"], list)
        self.assertGreater(len(d["sensors"]), 0)
        for cols in d["tables"].values():
            self.assertIsInstance(cols, list)
            self.assertTrue(all(isinstance(c.get("column"), str) for c in cols))

    def test_04_catalog_lineage(self):
        d = self.json("/catalog/lineage.json")
        self.assertIsInstance(d, list)
        self.assertGreater(len(d), 0)
        programs = []
        for entry in d:
            self.assert_keys(entry, "program", "description", "reads", "writes", "kafka_inputs", "kafka_outputs")
            self.assertIsInstance(entry["program"], str)
            self.assertIsInstance(entry["description"], str)
            programs.append(entry["program"])
            for key in ("reads", "writes", "kafka_inputs", "kafka_outputs"):
                self.assertIsInstance(entry[key], list)
                self.assertTrue(all(isinstance(v, str) for v in entry[key]))
        self.assertEqual(len(programs), len(set(programs)))

    def test_05_catalog_quality(self):
        d = self.json("/catalog/quality.json")
        self.assert_keys(d, "table", "total_rows", "completeness", "freshness")
        self.assert_count(d["total_rows"])
        self.assertIsInstance(d["completeness"], dict)
        self.assertTrue(d["completeness"], "Aucun champ de qualité analysé")
        for metric, item in d["completeness"].items():
            with self.subTest(metric=metric):
                self.assert_keys(item, "present", "missing", "percent")
                self.assert_count(item["present"])
                self.assert_count(item["missing"])
                self.assertEqual(item["present"] + item["missing"], d["total_rows"])
                if d["total_rows"] == 0:
                    self.assertIsNone(item["percent"])
                else:
                    self.assertIsNotNone(item["percent"])
                    self.assertAlmostEqual(item["percent"], 100 * item["present"] / d["total_rows"], delta=0.02)
        self.assert_keys(d["freshness"], "age_seconds", "latest_event", "checked_at")
        self.assertTrue(d["freshness"]["checked_at"])

    def test_06_catalog_public_files_only(self):
        self.get("/catalog/collect_metadata.py", 404)
        self.get("/catalog/unknown.json", 404)

    def test_07_air_quality_summary(self):
        d = self.json("/api/monitoring?minutes=15")
        self.assert_keys(d, "server_time", "sensors", "summary", "series", "anomaly_count", "anomalies", "window_minutes", "bucket_seconds")
        self.assertEqual(d["window_minutes"], 15)
        self.assertIsInstance(d["sensors"], list)
        self.assertGreater(len(d["sensors"]), 0)
        self.assert_keys(d["summary"], "total_rows", "valid_rows", "latest_event")
        self.assert_count(d["summary"]["total_rows"])
        self.assert_count(d["summary"]["valid_rows"])
        self.assertLessEqual(d["summary"]["valid_rows"], d["summary"]["total_rows"])
        self.assertIsInstance(d["series"], list)
        self.assert_count(d["anomaly_count"])
        # The live aggregate endpoint uses separate SELECT statements: concurrent
        # ingestion can change counts between those reads. Check the list cap only.
        self.assertLessEqual(len(d["anomalies"]), 50)

    def test_08_air_quality_details(self):
        d = self.json("/api/monitoring/details?minutes=15")
        self.assert_keys(d, "sensor_latest", "latest_measurements", "anomalies", "recent_alerts", "incidents", "incident_policy", "units", "rules")
        for key in ("sensor_latest", "latest_measurements", "anomalies", "recent_alerts", "incidents"):
            self.assertIsInstance(d[key], list)
        self.assertGreater(len(d["sensor_latest"]), 0)
        self.assertLessEqual(len(d["latest_measurements"]), 40)
        self.assertLessEqual(len(d["recent_alerts"]), 100)
        self.assertTrue(FEATURES.issubset(d["units"]))
        self.assert_keys(d["incident_policy"], "quiet_seconds", "reminder_seconds", "medium_confirmation")

    def test_09_sensor_filter_and_empty_state(self):
        d = self.json("/api/monitoring?minutes=15&sensor_id=CAP_001")
        self.assertTrue(all(a["sensor_id"] == "CAP_001" for a in d["anomalies"]))
        absent = "__phase4_integration_sensor_absent__"
        d = self.json(f"/api/monitoring?minutes=15&sensor_id={absent}")
        self.assertEqual(d["summary"]["total_rows"], 0)
        self.assertEqual(d["summary"]["valid_rows"], 0)
        self.assertEqual(d["series"], [])
        self.assertEqual(d["anomaly_count"], 0)
        details = self.json(f"/api/monitoring/details?minutes=15&sensor_id={absent}")
        self.assertEqual(details["latest_measurements"], [])
        self.assertEqual(details["anomalies"], [])
        # Station state and global incidents are intentionally independent of the filter.
        self.assertGreater(len(details["sensor_latest"]), 0)

    def test_10_ml_registry_and_evaluation(self):
        d = self.json("/api/ml-monitoring")
        self.assert_keys(d, "model", "evaluation", "tables")
        model = d["model"]
        self.assert_keys(model, "name", "version", "stage", "status", "threshold", "run_id")
        self.assertTrue(model["name"])
        self.assertEqual(model["stage"], "Production")
        self.assertEqual(model["status"], "READY")
        self.assertIsNotNone(model["threshold"])
        self.assert_ratio(model["threshold"])
        test = d["evaluation"]["test"]
        for metric in ("accuracy", "precision_anomaly", "recall_anomaly", "f1_anomaly", "roc_auc", "average_precision"):
            self.assertIsNotNone(test[metric], metric)
            self.assert_ratio(test[metric])
        for table in ("model_comparison", "threshold_grid", "anomaly_types", "split_comparison"):
            self.assertTrue(d["tables"][table]["available"], f"Artefact MLflow absent : {table}")
            self.assertTrue(d["tables"][table]["columns"])

    def test_11_ml_drift(self):
        d = self.json("/api/ml-monitoring/drift?minutes=15")
        self.assert_keys(d, "reference", "current", "method", "metrics")
        self.assertGreater(d["reference"]["rows"], 0)
        self.assert_count(d["current"]["rows"])
        self.assertEqual({m["metric"] for m in d["metrics"]}, FEATURES)
        method = d["method"]
        minimum = method["minimum_sample"]
        for m in d["metrics"]:
            with self.subTest(metric=m["metric"]):
                self.assertLessEqual(m["current_count"], d["current"]["rows"])
                self.assertLessEqual(m["reference_count"], d["reference"]["rows"])
                distance = m["ks_distance"]
                if min(m["reference_count"], m["current_count"]) < minimum:
                    self.assertIsNone(distance)
                    self.assertEqual(m["status"], "insufficient")
                else:
                    self.assertIsNotNone(distance)
                    self.assert_ratio(distance)
                    expected = "high" if distance >= method["ks_high"] else "watch" if distance >= method["ks_watch"] else "stable"
                    self.assertEqual(m["status"], expected)

    def check_dataops(self, source, minutes):
        d = self.json(f"/api/dataops-monitoring?source={source}&minutes={minutes}")
        self.assert_keys(d, "source", "summaries", "streaming", "batch", "consumers", "logs", "policy")
        self.assertEqual(d["source"]["key"], source)
        self.assertEqual(d["source"]["scope_minutes"], minutes)
        self.assertIsInstance(d["summaries"], list)
        self.assertIsInstance(d["consumers"], list)
        self.assertLessEqual(len(d["streaming"]["records"]), 180)
        self.assertLessEqual(len(d["batch"]["records"]), 100)
        self.assertLessEqual(len(d["logs"]), 100)
        for s in d["summaries"]:
            self.assert_count(s["recorded_count"])
            self.assertLessEqual(s["success_count"] + s["failed_count"], s["recorded_count"])
            self.assert_ratio(s["recorded_invalid_ratio"])
            self.assert_ratio(s["recorded_batch_success_ratio"])
            if s["pipeline"] == "streaming_consumer":
                self.assertIsNone(s["recorded_batch_success_ratio"])
            elif s["pipeline"] == "daily_batch":
                total = s["success_count"] + s["failed_count"]
                if total:
                    self.assertAlmostEqual(s["recorded_batch_success_ratio"], s["success_count"] / total)
                else:
                    self.assertIsNone(s["recorded_batch_success_ratio"])
        if source == "historical":
            for consumer in d["consumers"]:
                self.assertEqual(consumer["heartbeat_state"], "historical")
        return d

    def test_12_dataops_live(self):
        self.check_dataops("live", 1440)

    def test_13_dataops_historical(self):
        d = self.check_dataops("historical", 0)
        batch = next((s for s in d["summaries"] if s["pipeline"] == "daily_batch"), None)
        self.assertIsNotNone(batch, "Les métriques batch restaurées sont absentes.")
        self.assertGreater(batch["recorded_count"], 0)
        if batch["success_count"]:
            self.assertEqual(d["batch"]["latest_success"]["status"], "success")

    def test_14_invalid_parameters(self):
        for route in (
            "/api/monitoring?minutes=0",
            "/api/monitoring/details?minutes=1441",
            "/api/ml-monitoring/drift?minutes=-1",
            "/api/dataops-monitoring?source=unknown",
            "/api/dataops-monitoring?minutes=10081",
        ):
            with self.subTest(route=route):
                self.json(route, 422)

    def test_15_openapi_routes(self):
        d = self.json("/openapi.json")
        required = {
            "/", "/catalog/", "/catalog/{filename}", "/air-quality", "/ml-monitoring",
            "/dataops", "/api/monitoring", "/api/monitoring/details",
            "/api/ml-monitoring", "/api/ml-monitoring/drift", "/api/dataops-monitoring",
        }
        self.assertTrue(required.issubset(d["paths"]), f"Routes absentes : {required-set(d['paths'])}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
