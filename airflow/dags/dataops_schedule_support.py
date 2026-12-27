"""Dates UTC, garde-fous de planification et notification Slack."""
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from airflow.exceptions import AirflowException

LOG = logging.getLogger(__name__)
MAX_BACKFILL_DAYS = 31


def is_scheduled_run(context):
    run_type = getattr(context["dag_run"], "run_type", None)
    return getattr(run_type, "value", run_type) == "scheduled"


def daily_run_conf(context):
    """Conserve le contrat manuel; cron traite la veille UTC uniquement."""
    conf = context["dag_run"].conf
    if conf is None:
        conf = {}
    if not isinstance(conf, dict):
        raise AirflowException("Configuration invalide.")
    if not is_scheduled_run(context):
        return conf
    if conf:
        raise AirflowException("Un run planifie ne doit pas avoir de configuration.")
    end = context.get("data_interval_end")
    if not isinstance(end, datetime) or end.tzinfo is None or end.utcoffset() is None:
        raise AirflowException("Fin d'intervalle UTC obligatoire.")
    end = end.astimezone(timezone.utc)
    if end > datetime.now(timezone.utc):
        raise AirflowException("Intervalle planifie non termine.")
    return {"day": (end.date() - timedelta(days=1)).isoformat(),
            "trigger_mlops": False}


def parse_backfill_days(conf):
    """Plage inclusive, terminee, bornee; aucune option MLOps."""
    if not isinstance(conf, dict) or set(conf) != {"start", "end"}:
        raise AirflowException("Backfill : start et end exclusivement.")
    days = []
    for key in ("start", "end"):
        val = conf[key]
        if not isinstance(val, str):
            raise AirflowException("Date YYYY-MM-DD obligatoire.")
        try:
            parsed = date.fromisoformat(val)
        except ValueError as exc:
            raise AirflowException("Date invalide.") from exc
        if parsed.isoformat() != val:
            raise AirflowException("Date YYYY-MM-DD obligatoire.")
        days.append(parsed)
    first, last = days
    length = (last - first).days + 1
    if not 1 <= length <= MAX_BACKFILL_DAYS:
        raise AirflowException("Plage de 1 a 31 jours obligatoire.")
    if last >= datetime.now(timezone.utc).date():
        raise AirflowException("Les journees doivent etre terminees.")
    return [(first + timedelta(days=i)).isoformat() for i in range(length)]


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def notify_task_failure(context):
    """Notification au dernier echec d'une tache; jamais de secret dans les logs."""
    url = os.getenv("DATAMLOPS_SLACK_WEBHOOK_URL", "").strip()
    if not url:
        LOG.warning("Notification Slack non configuree.")
        return
    try:
        parts = urlsplit(url)
        if (parts.scheme != "https" or parts.netloc != "hooks.slack.com"
                or not parts.path.startswith("/services/")
                or parts.query or parts.fragment):
            LOG.warning("Configuration Slack invalide.")
            return
        ti = context["task_instance"]
        body = json.dumps({
            "text": f"[DataMLOps] Echec Airflow : {ti.dag_id} / {ti.task_id}"
        }).encode("utf-8")
        request = Request(url, data=body, headers={"Content-Type": "application/json"},
                          method="POST")
        with build_opener(_NoRedirect()).open(request, timeout=5) as response:
            if response.status != 200:
                LOG.warning("Notification Slack non confirmee.")
    except Exception:
        # Ne pas masquer l'echec initial ni exposer l'URL ou les donnees.
        LOG.warning("Notification Slack impossible.")
