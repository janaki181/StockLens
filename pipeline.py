import logging
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser
from pathlib import Path

from sqlalchemy import text

from db_bootstrap import get_engine
from db_bootstrap import setup_logging

setup_logging()

DASHBOARD_URL = "http://127.0.0.1:8050"


def open_dashboard() -> None:
    """Start the dashboard if needed, wait until it responds, and open it."""
    project_root = Path(__file__).resolve().parent

    def is_ready() -> bool:
        try:
            with urllib.request.urlopen(DASHBOARD_URL, timeout=2) as response:
                return response.status == 200
        except (OSError, urllib.error.URLError):
            return False

    if not is_ready():
        environment = os.environ.copy()
        environment.setdefault("PYTHONIOENCODING", "utf-8")
        creation_flags = (
            getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            | getattr(subprocess, "DETACHED_PROCESS", 0)
        )
        subprocess.Popen(
            [sys.executable, "app.py"],
            cwd=project_root,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creation_flags,
        )

    for _ in range(45):
        if is_ready():
            refresh_request = urllib.request.Request(
                f"{DASHBOARD_URL}/api/refresh-data",
                data=b"",
                method="POST",
            )
            try:
                with urllib.request.urlopen(refresh_request, timeout=15) as response:
                    logging.info("Dashboard refreshed after pipeline (HTTP %s)", response.status)
            except (OSError, urllib.error.URLError) as exc:
                logging.warning("Dashboard did not accept a data refresh request: %s", exc)

            webbrowser.open(DASHBOARD_URL)
            print(f"Dashboard opened at {DASHBOARD_URL}")
            return
        time.sleep(1)

    logging.error("Dashboard did not become ready at %s", DASHBOARD_URL)
    print(f"Pipeline completed, but the dashboard did not start at {DASHBOARD_URL}")


def verify_price_history_consistency() -> bool:
    """Ensure latest stock_data snapshot date exists in price_history for all tickers."""
    engine = get_engine()

    with engine.connect() as conn:
        latest_snapshot_date = conn.execute(
            text("SELECT MAX(DATE(date)) FROM stock_data")
        ).scalar()

        if latest_snapshot_date is None:
            logging.warning("Consistency check skipped: stock_data is empty")
            print("⚠️  Consistency check skipped: stock_data is empty")
            return True

        missing_rows = conn.execute(
            text(
                """
                SELECT s.ticker
                FROM stock_data s
                WHERE DATE(s.date) = :run_date
                  AND NOT EXISTS (
                      SELECT 1
                      FROM price_history p
                      WHERE p.ticker = s.ticker
                        AND DATE(p.date) = :run_date
                  )
                ORDER BY s.ticker
                """
            ),
            {"run_date": latest_snapshot_date},
        ).fetchall()

    if missing_rows:
        missing_tickers = [row[0] for row in missing_rows]
        preview = ", ".join(missing_tickers[:8])
        suffix = "..." if len(missing_tickers) > 8 else ""
        logging.error(
            f"Consistency check failed for {latest_snapshot_date}: "
            f"{len(missing_tickers)} missing tickers in price_history ({preview}{suffix})"
        )
        print(
            f"❌ Consistency check failed for {latest_snapshot_date}: "
            f"{len(missing_tickers)} tickers missing in price_history"
        )
        return False

    logging.info(f"Consistency check passed for {latest_snapshot_date}")
    print(f"✅ Consistency check passed for {latest_snapshot_date}")
    return True


def run_step(script_name: str) -> None:
    project_root = Path(__file__).resolve().parent
    module_name = Path(script_name).with_suffix("").as_posix().replace("/", ".").replace("\\", ".")

    print(f"\n=== Running {script_name} ===")
    logging.info(f"Starting {script_name}")

    completed = subprocess.run([sys.executable, "-m", module_name], cwd=project_root, check=False)
    if completed.returncode != 0:
        logging.error(f"{script_name} failed with exit code {completed.returncode}")
        raise SystemExit(completed.returncode)

    logging.info(f"Completed {script_name}")
    print(f"=== Finished {script_name} ===")


def main() -> None:
    run_step(r"data_pipeline\collect_data.py")
    run_step(r"data_pipeline\clean_data.py")
    run_step(r"data_pipeline\price_history_builder.py")

    # If latest snapshot is not in price_history for some tickers, retry indicators once.
    if not verify_price_history_consistency():
        print("↻ Retrying data_pipeline/price_history_builder.py once to recover missing price_history rows...")
        run_step(r"data_pipeline\price_history_builder.py")
        if not verify_price_history_consistency():
            logging.error("Pipeline failed: latest snapshot not fully reflected in price_history")
            raise SystemExit(1)

    print("\nPipeline completed successfully.")
    open_dashboard()


if __name__ == "__main__":
    main()
