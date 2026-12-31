"""Run the daily pipeline without Airflow: the same steps as the DAG, one day at a time.

  python scripts/run_pipeline.py                 # every day in data/landing/window.json
  python scripts/run_pipeline.py --days 2018-07-01 2018-07-02

Used by CI. Needs Java (for Spark), pyspark, duckdb and dbt-duckdb. On Windows, run the pipeline through
Airflow in Docker instead, because Spark needs extra Hadoop tools to write files on Windows.
"""
import argparse
import os
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
from common import LAKE, window  # noqa: E402

PY = sys.executable


def run(*cmd: str, cwd: Path = ROOT / "jobs") -> None:
    print("$", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, cwd=cwd, env={**os.environ, "LAKE_DIR": str(LAKE)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", nargs="*")
    ap.add_argument("--dbt", default="dbt")
    args = ap.parse_args()
    if args.days:
        days = args.days
    else:
        start, end = window()
        d, days = date.fromisoformat(start), []
        while d.isoformat() <= end:
            days.append(d.isoformat())
            d += timedelta(days=1)

    dbt_args = ["--project-dir", str(ROOT / "warehouse"), "--profiles-dir", str(ROOT / "warehouse")]
    for ds in days:
        print(f"\n=== {ds}")
        run(PY, "bronze_ingest.py", "--ds", ds)
        run(PY, "silver_transform.py")
        run(args.dbt, "snapshot", *dbt_args)
        run(args.dbt, "run", *dbt_args, "--vars", f"{{run_date: '{ds}'}}")
        run(args.dbt, "test", *dbt_args)
        run(PY, "checks.py", "reconcile", "--ds", ds)
    run(PY, "checks.py", "export")


if __name__ == "__main__":
    main()
