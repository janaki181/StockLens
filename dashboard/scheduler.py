from __future__ import annotations

import logging
import subprocess
import sys
import threading
from datetime import datetime
from pathlib import Path

try:
    import pytz
except ImportError as exc:  # pragma: no cover - handled by requirements
    raise ImportError(
        "pytz is required for the scheduler. Install dependencies with pip install -r requirements.txt"
    ) from exc

from apscheduler.schedulers.background import BackgroundScheduler

IST = pytz.timezone("Asia/Kolkata")
PROJECT_ROOT = Path(__file__).resolve().parents[1]
PIPELINE_SCRIPT = PROJECT_ROOT / "pipeline.py"

_state_lock = threading.Lock()
_scheduler_lock = threading.Lock()
_scheduler: BackgroundScheduler | None = None

_last_success_date = None
_last_run_at = None
_running = False
_refresh_version = 0
_last_message = "Automatic scheduler disabled. Use the manual trigger to run the pipeline."


def _ist_now() -> datetime:
    return datetime.now(IST)


def _format_datetime(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(IST).strftime("%Y-%m-%d %H:%M:%S %Z")


def _format_date(value) -> str | None:
    if value is None:
        return None
    return value.strftime("%Y-%m-%d")


def get_status() -> dict:
    with _state_lock:
        return {
            "running": _running,
            "refresh_version": _refresh_version,
            "last_success_date": _format_date(_last_success_date),
            "last_run_at": _format_datetime(_last_run_at),
            "message": _last_message,
        }


def get_refresh_version() -> int:
    with _state_lock:
        return _refresh_version


def _set_message(message: str) -> None:
    global _last_message
    _last_message = message


def _run_pipeline_task(source: str) -> bool:
    global _last_success_date, _last_run_at, _running, _refresh_version

    today = _ist_now().date()
    with _state_lock:
        if _running:
            _set_message("Pipeline is already running.")
            return False
        if _last_success_date == today:
            _set_message("Pipeline already ran today.")
            return False
        _running = True
        _set_message(f"Pipeline started from {source}.")

    try:
        logging.info("Scheduler: starting pipeline (%s)", source)
        completed = subprocess.run(
            [sys.executable, str(PIPELINE_SCRIPT)],
            cwd=str(PROJECT_ROOT),
            check=False,
        )
        now_ist = _ist_now()
        success = completed.returncode == 0

        with _state_lock:
            _last_run_at = now_ist
            if success:
                _last_success_date = today
                _refresh_version += 1
                _set_message(f"Pipeline completed successfully at {_format_datetime(now_ist)}.")
                logging.info("Scheduler: pipeline completed successfully")
            else:
                _set_message(f"Pipeline failed with exit code {completed.returncode}.")
                logging.error("Scheduler: pipeline failed with exit code %s", completed.returncode)
        return success
    finally:
        with _state_lock:
            _running = False


def request_manual_run() -> dict:
    with _state_lock:
        if _running:
            return {"accepted": False, "message": "Pipeline is already running."}
        if _last_success_date == _ist_now().date():
            return {"accepted": False, "message": "Pipeline already ran today."}

    thread = threading.Thread(target=_run_pipeline_task, args=("manual trigger",), daemon=True)
    thread.start()
    return {"accepted": True, "message": "Pipeline started in background."}


def _scheduled_run() -> None:
    _run_pipeline_task("scheduled job")


def start_scheduler() -> BackgroundScheduler:
    global _scheduler

    with _scheduler_lock:
        if _scheduler is not None:
            return _scheduler

        scheduler = BackgroundScheduler(timezone=IST)
        scheduler.add_job(
            _scheduled_run,
            trigger="cron",
            day_of_week="mon-fri",
            hour=16,
            minute=0,
            id="daily_pipeline",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.start()

        with _state_lock:
            _set_message("Scheduler ready. Next run weekdays at 4:00 PM IST.")

        _scheduler = scheduler
        logging.info("Scheduler started (weekdays 4:00 PM IST)")
        return scheduler
