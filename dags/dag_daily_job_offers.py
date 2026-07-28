"""
DAG Airflow 3.1.x — daily_job_offers

Concepts (voir docs/COURS-A-Z.md) :
- DAG = graphe de tâches
- schedule = quand ça tourne (cron)
- PythonOperator (provider standard) = exécute une fonction Python
- context["ds"] = logical date YYYY-MM-DD du run

UI Airflow 3 : http://localhost:8080  (user/pass : airflow / airflow)
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.models.dag import DAG
from airflow.models import Variable
from airflow.providers.standard.operators.python import PythonOperator

_DAG_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _DAG_DIR.parent
for candidate in (_REPO_ROOT, _DAG_DIR):
    path = str(candidate)
    if path not in sys.path:
        sys.path.insert(0, path)

from loaders.load_jobs import load_jobs_file  # noqa: E402
from scrapers.tasks import run_scrape_source  # noqa: E402

DEFAULT_ARGS = {
    "owner": "data",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


def _bool_var(key: str, default: str = "true") -> bool:
    return Variable.get(key, default_var=default).strip().lower() in {"1", "true", "yes", "y"}


def _int_var(key: str, default: str) -> int:
    return int(Variable.get(key, default_var=default))


def scrape_callable(source: str, **context):
    logical_date = context["ds"]
    max_offers = _int_var("jobs_max_offers", "10")
    max_pages = _int_var("jobs_max_pages", "2")
    output_format = Variable.get("jobs_output_format", default_var="partner_api")
    with_details = _bool_var("jobs_with_details", "false")

    out_root = os.getenv("JOBS_DATA_DIR", "/opt/airflow/data")
    return run_scrape_source(
        source,
        logical_date=logical_date,
        out_dir=f"{out_root}/raw",
        formatted_out_dir=f"{out_root}/formatted",
        max_pages=max_pages,
        max_offers=None if max_offers == 0 else max_offers,
        with_details=with_details if source == "minajobs" else False,
        output_format=output_format,
    )


def load_callable(source: str, **context):
    logical_date = context["ds"]
    out_root = os.getenv("JOBS_DATA_DIR", "/opt/airflow/data")
    path = Path(out_root) / "raw" / f"source={source}" / f"dt={logical_date}" / "jobs.json"
    if not path.exists():
        raise FileNotFoundError(f"Missing scrape output: {path}")
    return load_jobs_file(path)


with DAG(
    dag_id="daily_job_offers",
    description="Extract → Load (Airflow 3.1.1 local)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 7, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["jobs", "cameroon", "scrape", "local"],
) as dag:
    scrape_minajobs = PythonOperator(
        task_id="scrape_minajobs",
        python_callable=scrape_callable,
        op_kwargs={"source": "minajobs"},
    )
    scrape_cameroundesk = PythonOperator(
        task_id="scrape_cameroundesk",
        python_callable=scrape_callable,
        op_kwargs={"source": "cameroundesk"},
    )
    load_minajobs = PythonOperator(
        task_id="load_minajobs",
        python_callable=load_callable,
        op_kwargs={"source": "minajobs"},
    )
    load_cameroundesk = PythonOperator(
        task_id="load_cameroundesk",
        python_callable=load_callable,
        op_kwargs={"source": "cameroundesk"},
    )

    scrape_minajobs >> load_minajobs
    scrape_cameroundesk >> load_cameroundesk
