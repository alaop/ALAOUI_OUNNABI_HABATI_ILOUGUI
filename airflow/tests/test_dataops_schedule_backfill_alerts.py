"""Tests sans service, sans ecriture SQL et sans envoi Slack."""
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from airflow.exceptions import AirflowException
import dataops_schedule_support as support
import air_quality_daily_pipeline as daily
import air_quality_backfill_pipeline as backfill


class ScheduleTests(unittest.TestCase):
    def test_daily_cron(self):
        self.assertEqual(daily.dag.timetable.summary, "0 2 * * *")
        self.assertFalse(daily.dag.catchup)
        self.assertEqual(len(daily.dag.tasks), 5)

    def test_scheduled_previous_calendar_day(self):
        ctx = {"dag_run": SimpleNamespace(run_type="scheduled", conf={}),
               "data_interval_end": datetime(2026, 12, 11, 2, tzinfo=timezone.utc)}
        self.assertEqual(support.daily_run_conf(ctx),
                         {"day": "2026-12-10", "trigger_mlops": False})
        self.assertFalse(daily.should_trigger_mlops(**ctx))

    def test_scheduled_override_refused(self):
        ctx = {"dag_run": SimpleNamespace(run_type="scheduled",
                                          conf={"trigger_mlops": True})}
        with self.assertRaises(AirflowException):
            support.daily_run_conf(ctx)

    def test_manual_contract_preserved(self):
        conf = {"day": "2026-12-10", "trigger_mlops": True}
        self.assertIs(support.daily_run_conf(
            {"dag_run": SimpleNamespace(run_type="manual", conf=conf)}), conf)

    def test_invalid_and_future_intervals(self):
        for end in (None, datetime(2026, 12, 11),
                    datetime.now(timezone.utc) + timedelta(days=2)):
            with self.subTest(end=end), self.assertRaises(AirflowException):
                support.daily_run_conf({"dag_run": SimpleNamespace(
                    run_type="scheduled", conf={}), "data_interval_end": end})

    def test_cron_validates_without_trigger(self):
        ctx = {"dag_run": SimpleNamespace(run_type="scheduled", conf={}),
               "data_interval_end": datetime(2026, 12, 11, 2, tzinfo=timezone.utc),
               "ti": MagicMock()}
        readiness = {"day": "2026-12-10", "start": "start", "end": "end",
                     "database_correspondence_verified": True, "processed_count": 2}
        aggregation = {"day": "2026-12-10", "mesures_valides": 2,
                       "mesures_invalides": 0, "lignes_agregees": 1, "duration_ms": 1}
        ctx["ti"].xcom_pull.side_effect = [readiness, aggregation]
        with patch.object(daily, "verify_kafka_offsets") as kafka:
            out = daily.validate_dataops_results(**ctx)
            self.assertFalse(out["mlops_trigger_authorized"])
            kafka.assert_not_called()


class BackfillTests(unittest.TestCase):
    def test_inclusive_dates(self):
        self.assertEqual(support.parse_backfill_days(
            {"start": "2026-12-01", "end": "2026-12-03"}),
            ["2026-12-01", "2026-12-02", "2026-12-03"])

    def test_bad_requests(self):
        today = datetime.now(timezone.utc).date().isoformat()
        for conf in (None, {}, {"start": "2026-12-02", "end": "2026-12-01"},
                     {"start": "2026-01-01", "end": "2026-03-01"},
                     {"start": today, "end": today},
                     {"start": "20261201", "end": "2026-12-01"},
                     {"start": "2026-12-01", "end": "2026-12-01", "trigger_mlops": True}):
            with self.subTest(conf=conf), self.assertRaises(AirflowException):
                support.parse_backfill_days(conf)

    def test_no_automatic_backfill_or_trigger(self):
        self.assertIsNone(backfill.dag.schedule_interval)
        self.assertFalse(backfill.dag.catchup)
        self.assertEqual(set(backfill.dag.task_ids),
                         {"verify_backfill_days", "aggregate_backfill_days"})

    def test_validate_all_before_writes(self):
        ctx = {"dag_run": SimpleNamespace(conf={"start": "2026-12-01", "end": "2026-12-02"})}
        with patch.object(daily, "verify_day", side_effect=[{}, AirflowException("bad")]) as verify:
            with self.assertRaises(AirflowException):
                backfill.verify_backfill_days(**ctx)
            self.assertEqual(verify.call_count, 2)

    def test_backfill_reuses_aggregation(self):
        ctx = {"dag_run": SimpleNamespace(conf={"start": "2026-12-01", "end": "2026-12-02"}),
               "ti": MagicMock()}
        records = [{"day": d, "database_correspondence_verified": True}
                   for d in ("2026-12-01", "2026-12-02")]
        ctx["ti"].xcom_pull.return_value = records
        with patch.object(daily, "aggregate_verified_day", side_effect=[{"a": 1}, {"a": 2}]) as agg, \
             patch.object(daily, "validate_aggregation_contract") as validate:
            self.assertEqual(backfill.aggregate_backfill_days(**ctx), [{"a": 1}, {"a": 2}])
            self.assertEqual(agg.call_count, 2)
            self.assertEqual(validate.call_count, 2)

    def test_rejects_wrong_xcom_before_write(self):
        ctx = {"dag_run": SimpleNamespace(conf={"start": "2026-12-01", "end": "2026-12-01"}),
               "ti": MagicMock()}
        ctx["ti"].xcom_pull.return_value = [{"day": "2026-12-02"}]
        with patch.object(daily, "aggregate_verified_day") as agg:
            with self.assertRaises(AirflowException):
                backfill.aggregate_backfill_days(**ctx)
            agg.assert_not_called()


class AggregationLockTests(unittest.TestCase):
    def test_busy_lock_refuses_batch(self):
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value.fetchone.return_value = (False,)
        with patch.object(daily, "get_connection", return_value=connection), \
             patch("streaming.daily_batch.run_daily_aggregation") as batch:
            with self.assertRaises(AirflowException):
                daily.aggregate_verified_day({"day": "2026-12-01",
                                              "database_correspondence_verified": True})
            batch.assert_not_called()
        connection.rollback.assert_called_once()
        connection.close.assert_called_once()

    def test_acquired_lock_runs_batch(self):
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value.fetchone.return_value = (True,)
        with patch.object(daily, "get_connection", return_value=connection), \
             patch("streaming.daily_batch.run_daily_aggregation", return_value={"day": "2026-12-01"}) as batch:
            self.assertEqual(daily.aggregate_verified_day({"day": "2026-12-01",
                "database_correspondence_verified": True}), {"day": "2026-12-01"})
            batch.assert_called_once()
        connection.commit.assert_called_once()
        connection.close.assert_called_once()


class AlertTests(unittest.TestCase):
    def test_callbacks_wired(self):
        for dag in (daily.dag, backfill.dag):
            for task in dag.tasks:
                self.assertIs(task.on_failure_callback, support.notify_task_failure)

    def test_no_webhook_no_request(self):
        with patch.dict("os.environ", {"DATAMLOPS_SLACK_WEBHOOK_URL": ""}), \
             patch.object(support, "build_opener") as opener:
            support.notify_task_failure({})
            opener.assert_not_called()

    def test_invalid_host_no_request(self):
        with patch.dict("os.environ", {"DATAMLOPS_SLACK_WEBHOOK_URL": "https://example.invalid/services/test"}), \
             patch.object(support, "build_opener") as opener:
            support.notify_task_failure({})
            opener.assert_not_called()

    def test_mocked_slack_post_and_timeout(self):
        url = "https://hooks.slack.com/services/FAKE/FAKE/FAKE"
        ctx = {"task_instance": SimpleNamespace(dag_id="daily", task_id="aggregate")}
        with patch.dict("os.environ", {"DATAMLOPS_SLACK_WEBHOOK_URL": url}), \
             patch.object(support, "build_opener") as opener:
            opener.return_value.open.return_value.__enter__.return_value.status = 200
            support.notify_task_failure(ctx)
            req = opener.return_value.open.call_args.args[0]
            self.assertEqual(req.get_method(), "POST")
            self.assertIn(b"daily / aggregate", req.data)
            self.assertEqual(opener.return_value.open.call_args.kwargs["timeout"], 5)
            opener.return_value.open.side_effect = TimeoutError("secret")
            support.notify_task_failure(ctx)  # must not raise
