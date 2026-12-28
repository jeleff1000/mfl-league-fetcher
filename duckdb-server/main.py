"""DuckDB Server — self-hosted league data API."""

import asyncio
from dataclasses import asdict
import hashlib
import json
import logging
import math
import os
import random
import re
import shutil
import sys
import tarfile
import tempfile
import threading
import time
from contextlib import asynccontextmanager, contextmanager, nullcontext, suppress
from pathlib import Path
from typing import Any

import duckdb as _duckdb
from fastapi import FastAPI, HTTPException, Request, Response, UploadFile, File, Header
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel
from starlette.middleware.gzip import GZipMiddleware
from starlette.responses import JSONResponse

try:
    from posthog import Posthog as _Posthog
except Exception as exc:  # pragma: no cover - optional telemetry dependency
    _Posthog = None
    _POSTHOG_IMPORT_ERROR = exc
else:
    _POSTHOG_IMPORT_ERROR = None

import db
from auth import get_bearer_token, validate_read_token, validate_admin_token, AuthError
from swap import atomic_swap, verify_checksum, startup_recovery, SwapError
import fleet_merge
import publish_diff_stats
from storage_guard import (
    RuntimeContract,
    StorageHealth,
    StorageOwner,
    StorageUnhealthyError,
    WalPolicy,
    is_fatal_storage_error,
    wal_state,
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _env_float(
    name: str,
    default: float,
    *,
    min_value: float | None = None,
    max_value: float | None = None,
) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
        if not math.isfinite(value):
            raise ValueError("not finite")
    except ValueError:
        logger.warning("Invalid %s=%r; using %.3f", name, raw, default)
        return default
    if min_value is not None:
        value = max(min_value, value)
    if max_value is not None:
        value = min(max_value, value)
    return value


def _init_posthog_client():
    if _env_bool("POSTHOG_DISABLED"):
        return None

    api_key = os.environ.get("POSTHOG_API_KEY", "").strip()
    if not api_key:
        return None

    if _Posthog is None:
        logger.warning("PostHog disabled: SDK import failed: %s", _POSTHOG_IMPORT_ERROR)
        return None

    try:
        return _Posthog(
            project_api_key=api_key,
            host=os.environ.get("POSTHOG_HOST", "").strip() or "https://us.i.posthog.com",
            enable_exception_autocapture=False,
        )
    except Exception as exc:
        logger.warning("PostHog disabled: client initialization failed: %s", exc)
        return None


posthog_client = _init_posthog_client()
_SERVICE_ID = os.environ.get("FLY_MACHINE_ID", "duckdb-server")
_POSTHOG_QUERY_SAMPLE_RATE = _env_float("POSTHOG_QUERY_SAMPLE_RATE", 0.02, min_value=0.0, max_value=1.0)
_POSTHOG_SLOW_QUERY_THRESHOLD_SECONDS = _env_float(
    "POSTHOG_SLOW_QUERY_THRESHOLD_SECONDS",
    5.0,
    min_value=0.1,
)

MAX_CONCURRENT_QUERIES = int(os.environ.get("MAX_CONCURRENT_QUERIES", "5"))
EXPECTED_DUCKDB_VERSION = os.environ.get("DUCKDB_EXPECTED_VERSION", _duckdb.__version__).lstrip("v")
QUERY_QUEUE_TIMEOUT_SECONDS = _env_float("QUERY_QUEUE_TIMEOUT_SECONDS", 1.0, min_value=0.1)
QUERY_OPS_WRITE_WAIT_SECONDS = _env_float(
    "QUERY_OPS_WRITE_WAIT_SECONDS",
    QUERY_QUEUE_TIMEOUT_SECONDS,
    min_value=0.0,
    max_value=60.0,
)
PUBLIC_QUERY_TIMEOUT = int(os.environ.get("PUBLIC_QUERY_TIMEOUT", "30"))
ADMIN_QUERY_TIMEOUT = int(os.environ.get("ADMIN_QUERY_TIMEOUT", "120"))
WRITE_TIMEOUT_SECONDS = ADMIN_QUERY_TIMEOUT + 5
WRITE_DUCKDB_THREADS = int(os.environ.get("DUCKDB_WRITE_THREADS", "2"))
MERGE_STEP_TIMEOUT_SECONDS = _env_float("MERGE_STEP_TIMEOUT_SECONDS", 180.0, min_value=10.0)
MERGE_HARD_EXIT_SECONDS = _env_float("MERGE_HARD_EXIT_SECONDS", 360.0, min_value=30.0)
# Fleet partition merges touch every batched league in one transaction, so
# they get their own (larger) budgets than single-league delta merges.
FLEET_MERGE_STEP_TIMEOUT_SECONDS = _env_float("FLEET_MERGE_STEP_TIMEOUT_SECONDS", 300.0, min_value=10.0)
FLEET_MERGE_HARD_EXIT_SECONDS = _env_float("FLEET_MERGE_HARD_EXIT_SECONDS", 900.0, min_value=60.0)
# Reserve headroom inside the 40s pilot for admission, receipt reconciliation,
# rollback/cleanup and transport. Never kill the process at this SQL deadline.
DERIVED_REBUILD_TIMEOUT_SECONDS = 35.0
MATCHUP_SEASON_REPAIR_TIMEOUT_SECONDS = 40.0
RENAME_TIMEOUT_SECONDS = 35.0
OPS_WRITE_STALL_DIAGNOSTIC_SECONDS = 10.0
# /merge-ops replaces whole ___ops reference tables (the ~1.2M x 820 super table takes minutes to
# CREATE OR REPLACE), so it needs its own generous ceilings independent of the 120s admin default.
OPS_MERGE_TIMEOUT = _env_float("OPS_MERGE_TIMEOUT", 900.0, min_value=120.0)  # per-table statement
OPS_MERGE_HARD_EXIT = _env_float("OPS_MERGE_HARD_EXIT", 1500.0, min_value=300.0)  # whole /merge-ops call


def _fleet_merge_step_timeout(raw_value: str | None) -> float:
    """Return a bounded caller-specific fleet merge step timeout.

    Full imports keep the configured fleet default. Weekly updates may request
    a smaller ceiling so a tiny partition cannot occupy the sole writer until
    the entire workflow is killed.
    """
    if raw_value is None or not raw_value.strip():
        return FLEET_MERGE_STEP_TIMEOUT_SECONDS
    try:
        timeout_seconds = float(raw_value)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid fleet merge step timeout") from exc
    if not math.isfinite(timeout_seconds) or not 10.0 <= timeout_seconds <= 300.0:
        raise HTTPException(
            status_code=400,
            detail="Fleet merge step timeout must be between 10 and 300 seconds",
        )
    return timeout_seconds
# /compact-db runs with the pool closed (sole open connection), so it can safely
# use more threads/memory than the per-query guardrails to rebuild wide tables fast.
COMPACT_THREADS = int(os.environ.get("COMPACT_THREADS", "4"))
COMPACT_MEMORY_LIMIT = os.environ.get("COMPACT_MEMORY_LIMIT", "5GB")
COMPACT_TIMEOUT_SECONDS = _env_float("COMPACT_TIMEOUT_SECONDS", 800.0, min_value=60.0)
MAX_INFLIGHT_DELTA_PUBLISHES = int(os.environ.get("MAX_INFLIGHT_DELTA_PUBLISHES", "1"))
DELTA_ADMISSION_TIMEOUT_SECONDS = _env_float("DELTA_ADMISSION_TIMEOUT_SECONDS", 1.0, min_value=0.1)
DELTA_BUSY_RETRY_AFTER_SECONDS = _env_float("DELTA_BUSY_RETRY_AFTER_SECONDS", 20.0, min_value=1.0)
ASYNC_DB_STARTUP = _env_bool("ASYNC_DB_STARTUP", False)
DUCKDB_CHECKPOINT_WAL_MB = _env_float("DUCKDB_CHECKPOINT_WAL_MB", 512.0, min_value=0.0)
DUCKDB_CHECKPOINT_TIMEOUT_SECONDS = _env_float("DUCKDB_CHECKPOINT_TIMEOUT_SECONDS", 600.0, min_value=30.0)
SHUTDOWN_DRAIN_SECONDS = _env_float("SHUTDOWN_DRAIN_SECONDS", 240.0, min_value=1.0, max_value=290.0)
DUCKDB_WAL_SOFT_MB = _env_float("DUCKDB_WAL_SOFT_MB", 128.0, min_value=1.0)
DUCKDB_WAL_HARD_MB = _env_float("DUCKDB_WAL_HARD_MB", 512.0, min_value=1.0)
DUCKDB_WAL_MAX_AGE_SECONDS = _env_float("DUCKDB_WAL_MAX_AGE_SECONDS", 300.0, min_value=1.0)
MIN_FREE_DISK_BYTES = int(_env_float("DUCKDB_MIN_FREE_DISK_MB", 1024.0, min_value=1.0) * 1024 * 1024)
SOFT_DRAIN_TIMEOUT = 10
HARD_DRAIN_TIMEOUT = 30
POOL_REOPEN_MAX_ATTEMPTS = int(os.environ.get("POOL_REOPEN_MAX_ATTEMPTS", "8"))
POOL_REOPEN_RETRY_BASE_SECONDS = _env_float(
    "POOL_REOPEN_RETRY_BASE_SECONDS",
    0.25,
    min_value=0.05,
    max_value=5.0,
)
QUERY_RW_STARTUP_WAIT_SECONDS = _env_float(
    "QUERY_RW_STARTUP_WAIT_SECONDS",
    30.0,
    min_value=0.0,
    max_value=120.0,
)

_query_semaphore: asyncio.Semaphore | None = None
_merge_lock: asyncio.Lock | None = None
_ops_nfl_replace_lock: asyncio.Lock | None = None
_delta_publish_semaphore: asyncio.Semaphore | None = None
_delta_publish_inflight = 0
_delta_publish_active: dict[str, dict[str, Any]] = {}
_delta_publish_active_lock = threading.Lock()
_state = {"status": "starting"}
_derived_recovery_lock = threading.Lock()
_derived_recovery_progress: dict[str, Any] = {
    "stage": "idle",
    "completed": 0,
    "total": 0,
    "current_db_name": None,
    "current_table": None,
    "started_at": None,
    "updated_at": None,
    "error": None,
}
_ops_write_count = 0
_ops_read_count = 0
_ops_read_count_lock = threading.Lock()
# Serializes ___ops writers without blocking the dedicated read connection while
# a replacement snapshot is being built.  The old snapshot remains queryable
# until the final close/rename/reopen handoff.
_ops_rebuild_lock = threading.Lock()
# Set only by the holder of _ops_rebuild_lock, while it does nothing to ___ops
# except read or checkpoint it. Metadata reads then need not wait for that lock.
_ops_rebuild_shared = threading.Event()
_storage_health = StorageHealth()
_runtime_contract: RuntimeContract | None = None
_checkpoint_telemetry_lock = threading.Lock()
_checkpoint_telemetry: dict[str, Any] = {
    "status": "never",
    "reason": None,
    "started_at": None,
    "completed_at": None,
    "elapsed_seconds": None,
    "wal_before_bytes": None,
    "wal_after_bytes": None,
    "error": None,
}
_wal_policy = WalPolicy(
    soft_bytes=int(DUCKDB_WAL_SOFT_MB * 1024 * 1024),
    max_age_seconds=DUCKDB_WAL_MAX_AGE_SECONDS,
    hard_bytes=int(DUCKDB_WAL_HARD_MB * 1024 * 1024),
)


def _mark_storage_failure_if_fatal(error: BaseException, stage: str) -> bool:
    if not is_fatal_storage_error(error):
        return False
    _storage_health.mark_unhealthy(stage, error)
    logger.critical("DuckDB storage write-closed after %s: %s", stage, error, exc_info=True)
    return True


def _safe_storage_error(error: object) -> str:
    message = str(error)
    data_dir = str(Path(os.environ.get("DATA_DIR", "/data")))
    if data_dir:
        message = message.replace(data_dir, "<data>")
    return message[:300]


def _checkpoint_telemetry_update(**values: Any) -> None:
    with _checkpoint_telemetry_lock:
        _checkpoint_telemetry.update(values)


def _start_derived_recovery_progress() -> None:
    now = time.time()
    with _derived_recovery_lock:
        _derived_recovery_progress.update(
            {
                "stage": "starting",
                "completed": 0,
                "total": 0,
                "current_db_name": None,
                "current_table": None,
                "started_at": now,
                "updated_at": now,
                "error": None,
            }
        )


def _update_derived_recovery_progress(event: dict[str, Any]) -> None:
    with _derived_recovery_lock:
        _derived_recovery_progress.update(event)
        _derived_recovery_progress["updated_at"] = time.time()


def _fail_derived_recovery_progress(exc: Exception) -> None:
    _update_derived_recovery_progress(
        {"stage": "failed", "current_db_name": None, "error": f"{type(exc).__name__}: {exc}"}
    )


def _derived_recovery_snapshot() -> dict[str, Any]:
    now = time.time()
    with _derived_recovery_lock:
        result = dict(_derived_recovery_progress)
    started_at = result.get("started_at")
    result["elapsed_seconds"] = round(now - float(started_at), 2) if started_at else 0.0
    return result


def _begin_ops_write_state(*, snapshot: bool = False) -> None:
    """Mark an ___ops write; snapshot rebuilds keep reads online."""
    global _ops_write_count
    _ops_write_count += 1
    if _state["status"] == "serving":
        _state["status"] = "ops_snapshotting" if snapshot else "ops_writing"


def _end_ops_write_state() -> None:
    """Return to serving once all concurrent ___ops write requests have finished."""
    global _ops_write_count
    _ops_write_count = max(0, _ops_write_count - 1)
    if _ops_write_count == 0 and _state["status"] in {"ops_writing", "ops_snapshotting"}:
        _state["status"] = "serving"


def _begin_ops_read() -> None:
    global _ops_read_count
    with _ops_read_count_lock:
        _ops_read_count += 1


def _end_ops_read() -> None:
    global _ops_read_count
    with _ops_read_count_lock:
        _ops_read_count = max(0, _ops_read_count - 1)


def _set_serving_or_ops_writing() -> None:
    if _state.get("recovery_error") and db.get_ops_connection() is None:
        _state["status"] = "recovery_failed"
        return
    _state.pop("recovery_error", None)
    _state["status"] = "ops_writing" if _ops_write_count > 0 else "serving"


async def _acquire_delta_publish_slot(db_name: str, bundle_id: str | None = None) -> str:
    global _delta_publish_inflight
    if _state["status"] not in {"serving", "ops_writing"}:
        track_event(
            "league_delta_rejected",
            {"db_name": db_name, "bundle_id": bundle_id, "reason": _state["status"]},
        )
        raise HTTPException(
            status_code=503,
            detail="Delta publish service not ready",
            headers={"Retry-After": "5", "Cache-Control": "no-store"},
        )
    if _delta_publish_semaphore is None:
        track_event("league_delta_rejected", {"db_name": db_name, "reason": "not_ready"})
        raise HTTPException(status_code=503, detail="Delta publish service not ready", headers={"Retry-After": "2"})
    try:
        await asyncio.wait_for(_delta_publish_semaphore.acquire(), timeout=DELTA_ADMISSION_TIMEOUT_SECONDS)
    except TimeoutError as e:
        retry_after = str(int(math.ceil(DELTA_BUSY_RETRY_AFTER_SECONDS)))
        track_event(
            "league_delta_rejected",
            {
                "db_name": db_name,
                "bundle_id": bundle_id,
                "reason": "admission_full",
                "inflight": _delta_publish_inflight,
                "capacity": MAX_INFLIGHT_DELTA_PUBLISHES,
            },
        )
        logger.info(
            "Delta publish admission full for %s bundle=%s inflight=%d capacity=%d retry_after=%.1fs",
            db_name,
            bundle_id or "",
            _delta_publish_inflight,
            MAX_INFLIGHT_DELTA_PUBLISHES,
            DELTA_BUSY_RETRY_AFTER_SECONDS,
        )
        raise HTTPException(
            status_code=429,
            detail="Delta publish server busy; retry later",
            headers={"Retry-After": retry_after, "Cache-Control": "no-store"},
        ) from e
    token = f"{time.time_ns()}-{random.randint(100000, 999999)}"
    with _delta_publish_active_lock:
        _delta_publish_inflight += 1
        _delta_publish_active[token] = {
            "db_name": db_name,
            "bundle_id": bundle_id,
            "stage": "admitted",
            "admitted_at": time.time(),
            "updated_at": time.time(),
        }
    logger.info(
        "Delta publish admitted for %s bundle=%s inflight=%d/%d",
        db_name,
        bundle_id or "",
        _delta_publish_inflight,
        MAX_INFLIGHT_DELTA_PUBLISHES,
    )
    return token


def _update_delta_publish_slot(token: str | None, stage: str, **fields: Any) -> None:
    if not token:
        return
    with _delta_publish_active_lock:
        entry = _delta_publish_active.get(token)
        if entry is None:
            return
        entry.update(fields)
        entry["stage"] = stage
        entry["updated_at"] = time.time()


def _active_delta_publish_snapshot() -> list[dict[str, Any]]:
    now = time.time()
    with _delta_publish_active_lock:
        rows = []
        for entry in _delta_publish_active.values():
            row = dict(entry)
            row["elapsed_seconds"] = round(now - float(row.get("admitted_at", now)), 2)
            row["updated_age_seconds"] = round(now - float(row.get("updated_at", now)), 2)
            row.pop("admitted_at", None)
            row.pop("updated_at", None)
            rows.append(row)
    rows.sort(key=lambda row: (row.get("db_name") or "", row.get("bundle_id") or ""))
    return rows


def _release_delta_publish_slot(token: str | None) -> None:
    global _delta_publish_inflight
    with _delta_publish_active_lock:
        if token is not None:
            _delta_publish_active.pop(token, None)
        _delta_publish_inflight = max(0, _delta_publish_inflight - 1)
    if _delta_publish_semaphore is not None:
        _delta_publish_semaphore.release()


def track_event(event: str, properties: dict | None = None, *, sample_rate: float = 1.0) -> None:
    """Best-effort telemetry; never let analytics affect query handling."""
    if posthog_client is None:
        return
    if sample_rate < 1.0 and random.random() >= sample_rate:
        return
    try:
        event_properties = {
            "service_id": _SERVICE_ID,
            "role": os.environ.get("FLY_ROLE", ""),
            "capacity_mode": os.environ.get("FLY_CAPACITY_MODE", ""),
            **(properties or {}),
        }
        posthog_client.capture(
            distinct_id=_SERVICE_ID,
            event=event,
            properties=event_properties,
        )
    except Exception as exc:
        logger.debug("PostHog capture failed for %s: %s", event, exc)


def cleanup_stale_uploads(data_dir: Path):
    """Remove stale files from interrupted merges. Create spill directory."""
    for pattern in ("league_upload_*.duckdb", "league_upload_*.duckdb.wal"):
        for f in data_dir.glob(pattern):
            size_mb = f.stat().st_size / (1024 * 1024)
            logger.info("Cleaning stale upload: %s (%.1f MB)", f.name, size_mb)
            f.unlink()
    for temp_dir in data_dir.glob("*.duckdb.tmp"):
        if temp_dir.is_dir():
            logger.info("Cleaning stale DuckDB temp directory: %s", temp_dir.name)
            shutil.rmtree(temp_dir, ignore_errors=True)
    (data_dir / "duckdb_tmp").mkdir(exist_ok=True)


def _check_db_health() -> bool:
    """Check if the DB query path is functional."""
    if db.get_active_count() >= db.POOL_SIZE:
        return True
    try:
        conn = db.acquire_connection(timeout=5.0)
        try:
            conn.execute("SELECT 1")
            return True
        finally:
            db.release_connection(conn)
    except Exception:
        return False


async def _watchdog():
    """Monitor DB health and run a drained checkpoint when WAL policy requires it."""
    consecutive_failures = 0
    while True:
        await asyncio.sleep(30)
        if _state["status"] != "serving":
            consecutive_failures = 0
            continue
        if await asyncio.to_thread(_check_db_health):
            consecutive_failures = 0
            await _checkpoint_if_due("watchdog")
        else:
            consecutive_failures += 1
            logger.error("Watchdog: DB health check failed (%d consecutive)", consecutive_failures)
            if consecutive_failures >= 3:
                error = RuntimeError("Watchdog: DB path broken for 90s")
                _storage_health.mark_unhealthy("watchdog", error)
                _state["status"] = "storage_unhealthy"
                logger.critical("Watchdog: DB path broken for 90s; storage is write-closed")
                return


def _get_duckdb_memory_info() -> dict:
    """Best-effort memory telemetry without blocking request handling."""
    try:
        conn = db.acquire_connection(timeout=0.05)
        try:
            rows = conn.execute("SELECT tag, memory_usage_bytes FROM duckdb_memory()").fetchall()
            return {row[0]: row[1] for row in rows}
        finally:
            db.release_connection(conn)
    except Exception:
        return {"error": "pool busy"}


def _query_busy_response(*, reason: str) -> Response:
    """Return a retryable response while the primary is busy writing."""
    return Response(
        content=json.dumps({"detail": "Query service is busy", "reason": reason}),
        media_type="application/json",
        status_code=503,
        headers={"Retry-After": "1", "Cache-Control": "no-store"},
    )


async def _wait_for_ops_write_to_finish() -> bool:
    """Let public reads ride out short ___ops writer windows instead of failing fast."""
    if QUERY_OPS_WRITE_WAIT_SECONDS <= 0:
        return _state["status"] == "serving"
    deadline = time.perf_counter() + QUERY_OPS_WRITE_WAIT_SECONDS
    while _state["status"] == "ops_writing" and time.perf_counter() < deadline:
        await asyncio.sleep(0.05)
    return _state["status"] == "serving"


def _is_duckdb_file_handle_conflict(exc: Exception) -> bool:
    message = str(exc).lower()
    return "unique file handle conflict" in message or "in the process of being detached" in message


async def _reopen_pool_after_write(context: str) -> None:
    for attempt in range(1, POOL_REOPEN_MAX_ATTEMPTS + 1):
        try:
            # Ordinary league writes do not replace either database file and
            # must not rerun the startup-only ___ops schema bootstrap. Reuse
            # the existing lightweight reopen helpers after close_all().
            db.reopen_ops_connection()
            db.reopen_pool()
            db.refresh_metadata()
            return
        except Exception as exc:
            if not _is_duckdb_file_handle_conflict(exc) or attempt >= POOL_REOPEN_MAX_ATTEMPTS:
                _storage_health.mark_unhealthy(f"pool reopen after {context}", exc)
                _state["status"] = "recovery_failed"
                logger.critical("Failed to reopen DuckDB pool after %s: %s", context, exc, exc_info=True)
                raise RuntimeError(f"Failed to reopen DuckDB pool after {context}") from exc

            logger.warning(
                "DuckDB pool reopen hit a file-handle conflict after %s (attempt %d/%d); retrying: %s",
                context,
                attempt,
                POOL_REOPEN_MAX_ATTEMPTS,
                exc,
            )
            try:
                db.close_all()
            except Exception:
                logger.warning("Failed to close partial DuckDB pool after reopen conflict", exc_info=True)
            await asyncio.sleep(min(POOL_REOPEN_RETRY_BASE_SECONDS * attempt, 2.0))


def _wal_size_mb(db_path: Path) -> float:
    wal_path = _wal_path(db_path)
    if not wal_path.exists():
        return 0.0
    return wal_path.stat().st_size / (1024 * 1024)


def _wal_path(db_path: Path) -> Path:
    return db_path.with_name(f"{db_path.name}.wal")


def _is_checkpoint_busy_error(exc: BaseException) -> bool:
    return (
        isinstance(exc, _duckdb.TransactionException)
        and "other write transactions active" in str(exc).lower()
    )


def _checkpoint_connection_if_wal_large(
    conn, db_path: Path, *, reason: str, force: bool = False, raise_on_error: bool = False
) -> bool:
    if DUCKDB_CHECKPOINT_WAL_MB <= 0 and not force:
        return False
    state = wal_state(_wal_path(db_path))
    before_mb = state.bytes / (1024 * 1024)
    if state.bytes <= 0:
        return False
    legacy_soft_bytes = int(DUCKDB_CHECKPOINT_WAL_MB * 1024 * 1024)
    checkpoint_due = _wal_policy.checkpoint_due(state)
    if legacy_soft_bytes > 0 and state.bytes >= legacy_soft_bytes:
        checkpoint_due = True
    if not force and not checkpoint_due:
        return False
    checkpoint_start = time.perf_counter()
    checkpoint_started_at = time.time()
    _checkpoint_telemetry_update(
        status="running",
        reason=reason,
        started_at=checkpoint_started_at,
        completed_at=None,
        elapsed_seconds=None,
        wal_before_bytes=state.bytes,
        wal_after_bytes=None,
        error=None,
    )
    logger.warning(
        "DuckDB WAL %.1f MB exceeds %.1f MB; checkpointing %s",
        before_mb,
        DUCKDB_CHECKPOINT_WAL_MB,
        reason,
    )
    try:
        _interrupting_execute(
            conn,
            "CHECKPOINT",
            step=f"checkpoint {reason}",
            timeout_seconds=DUCKDB_CHECKPOINT_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        if _is_checkpoint_busy_error(exc):
            # DuckDB refused before touching the file. The WAL stays durable and
            # the next watchdog pass retries, so storage is not unhealthy.
            logger.info("DuckDB checkpoint deferred for %s: another write is active", reason)
            _checkpoint_telemetry_update(
                status="deferred",
                completed_at=time.time(),
                elapsed_seconds=round(time.perf_counter() - checkpoint_start, 4),
                wal_after_bytes=wal_state(_wal_path(db_path)).bytes,
                error=None,
            )
            return False
        logger.warning("DuckDB checkpoint failed for %s: %s", reason, exc, exc_info=True)
        _storage_health.mark_unhealthy(f"checkpoint {reason}", exc)
        _checkpoint_telemetry_update(
            status="failed",
            completed_at=time.time(),
            elapsed_seconds=round(time.perf_counter() - checkpoint_start, 4),
            wal_after_bytes=wal_state(_wal_path(db_path)).bytes,
            error=_safe_storage_error(exc),
        )
        if raise_on_error:
            raise
        return False
    after_state = wal_state(_wal_path(db_path))
    after_mb = after_state.bytes / (1024 * 1024)
    _checkpoint_telemetry_update(
        status="succeeded",
        completed_at=time.time(),
        elapsed_seconds=round(time.perf_counter() - checkpoint_start, 4),
        wal_after_bytes=after_state.bytes,
        error=None,
    )
    logger.info(
        "DuckDB checkpoint complete for %s in %.2fs (wal %.1f MB -> %.1f MB)",
        reason,
        time.perf_counter() - checkpoint_start,
        before_mb,
        after_mb,
    )
    return True


def _checkpoint_after_merge(conn, db_path: Path, *, reason: str, hard_exit_timer: threading.Timer) -> bool:
    """Disarm the merge timer and defer checkpointing until admission is idle."""
    hard_exit_timer.cancel()
    logger.info("Checkpoint deferred until publication release after %s", reason)
    return False


def _database_activity_idle() -> bool:
    return (
        db.get_active_count() == 0
        and _ops_read_count == 0
        and _ops_write_count == 0
        and _delta_publish_inflight == 0
    )


def _database_writes_idle() -> bool:
    return _ops_write_count == 0 and _delta_publish_inflight == 0


@contextmanager
def _ops_shared_phase():
    """Let ___ops reads continue while the rebuild-lock holder only reads or checkpoints."""
    _ops_rebuild_shared.set()
    try:
        yield
    finally:
        _ops_rebuild_shared.clear()


def _checkpoint_due_databases(
    states: dict[str, Any], *, reason: str, force: bool = False
) -> bool:
    """Checkpoint due databases with writers excluded and readers online.

    DuckDB checkpoints exclude write transactions only; readers keep their
    snapshot. Each checkpoint therefore uses its own connection, so it takes
    neither a read-pool slot nor the ___ops control connection.
    """
    checkpointed = False
    data_dir = db.get_data_dir()
    for name in ("___ops", "___leagues"):
        state = states.get(name)
        if state is None or state.bytes <= 0:
            continue
        if not force and not _wal_policy.checkpoint_due(state):
            continue
        if name == "___ops":
            # The rebuild lock excludes every ___ops writer and file handoff.
            if not _ops_rebuild_lock.acquire(timeout=5.0):
                logger.info("DuckDB checkpoint deferred for %s ___ops: writer is busy", reason)
                continue
            try:
                with db._ops_lock:
                    control = db.get_ops_connection()
                    conn = control.cursor() if control is not None else None
                if conn is None:
                    continue
                try:
                    conn.execute('USE "___ops"')
                    with _ops_shared_phase():
                        checkpointed |= _checkpoint_connection_if_wal_large(
                            conn,
                            data_dir / "___ops.duckdb",
                            reason=f"{reason} ___ops",
                            force=True,
                            raise_on_error=True,
                        )
                finally:
                    conn.close()
            finally:
                _ops_rebuild_lock.release()
            continue
        leagues_path = data_dir / "___leagues.duckdb"
        conn = db.connect_database(leagues_path, data_dir=data_dir)
        try:
            checkpointed |= _checkpoint_connection_if_wal_large(
                conn,
                leagues_path,
                reason=f"{reason} ___leagues",
                force=True,
                raise_on_error=True,
            )
        finally:
            conn.close()
    return checkpointed


async def _checkpoint_if_due(reason: str, *, force: bool = False) -> bool:
    """Run at most one checkpoint once writes and publications drain.

    Site reads stay online: pausing them turned every import into about half a
    minute of failed pages. The merge lock holds league writers back instead.
    """
    if not _storage_health.snapshot()["healthy"] or _merge_lock is None:
        return False
    states = _storage_wal_states()
    if not force and not any(_wal_policy.checkpoint_due(state) for state in states.values()):
        return False
    if not _database_writes_idle() or _merge_lock.locked():
        return False
    async with _merge_lock:
        states = _storage_wal_states()
        if not force and not any(_wal_policy.checkpoint_due(state) for state in states.values()):
            return False
        if not _database_writes_idle():
            return False
        try:
            return await asyncio.to_thread(
                _checkpoint_due_databases,
                states,
                reason=reason,
                force=force,
            )
        except Exception as exc:
            _storage_health.mark_unhealthy(f"checkpoint {reason}", exc)
            _state["status"] = "storage_unhealthy"
            logger.error("Coordinated checkpoint failed for %s: %s", reason, exc, exc_info=True)
            return False


def _checkpoint_database_if_wal_large(db_path: Path, *, data_dir: Path, reason: str) -> bool:
    if not db_path.exists():
        return False
    before_mb = _wal_size_mb(db_path)
    if before_mb < DUCKDB_CHECKPOINT_WAL_MB:
        logger.info(
            "DuckDB checkpoint skipped for %s; WAL %.1f MB below %.1f MB",
            reason,
            before_mb,
            DUCKDB_CHECKPOINT_WAL_MB,
        )
        return False
    logger.info("DuckDB checkpoint opening %s for %s", db_path.name, reason)
    conn = None
    try:
        conn = db.connect_database(db_path, data_dir=data_dir, threads=WRITE_DUCKDB_THREADS)
        return _checkpoint_connection_if_wal_large(conn, db_path, reason=reason)
    finally:
        if conn is not None:
            conn.close()


def _checkpoint_database_if_wal_exists(db_path: Path, *, data_dir: Path, reason: str) -> bool:
    """Checkpoint any non-empty WAL, regardless of size."""
    if not db_path.exists() or _wal_size_mb(db_path) <= 0:
        return False
    logger.info("DuckDB checkpoint opening %s for %s", db_path.name, reason)
    conn = None
    try:
        conn = db.connect_database(db_path, data_dir=data_dir, threads=WRITE_DUCKDB_THREADS)
        return _checkpoint_connection_if_wal_large(
            conn, db_path, reason=reason, force=True, raise_on_error=True
        )
    finally:
        if conn is not None:
            conn.close()


def _prepare_ops_wal_for_startup(data_dir: Path) -> None:
    """Replay the OPS WAL or fail startup with the original WAL untouched."""
    ops_path = data_dir / "___ops.duckdb"
    if not ops_path.exists() or _wal_size_mb(ops_path) <= 0:
        return
    _checkpoint_database_if_wal_exists(
        ops_path,
        data_dir=data_dir,
        reason="startup ___ops",
    )


def _startup_db_sync(data_dir: Path) -> None:
    global _runtime_contract
    logger.info("DuckDB startup: recovery begin")
    startup_recovery(data_dir)
    logger.info("DuckDB startup: cleanup begin")
    cleanup_stale_uploads(data_dir)
    # Opening/checkpointing each database is its WAL replay gate.  A replay
    # failure stops startup with the original WAL path and bytes untouched;
    # serving stale data or silently dropping committed writes is forbidden.
    _prepare_ops_wal_for_startup(data_dir)
    # Opening the pool is the WAL replay gate.  Do not force a CHECKPOINT for
    # the league WAL here: even a tiny WAL can make DuckDB rewrite the full
    # 16 GB database and keep /ready unavailable for minutes.  If league WAL
    # replay fails, init_pool raises and startup exits without serving stale
    # league data.
    logger.info("DuckDB startup: pool init begin")
    db.init_pool()
    # A narrowly repaired database may intentionally retain its post-repair
    # WAL until a separate maintenance window. Honor the persisted marker so
    # startup and shutdown do not turn a lightweight recovery into a 16 GB
    # checkpoint.
    conn = db.acquire_connection(timeout=10.0)
    try:
        recovery_table = conn.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_catalog=current_database() AND table_schema='merge_admin' "
            "AND table_name='storage_recovery_state'"
        ).fetchone()
        recovery_active = bool(
            recovery_table
            and conn.execute(
                "SELECT 1 FROM merge_admin.storage_recovery_state "
                "WHERE recovery_key='matchup_season_corruption_wal_only' AND active LIMIT 1"
            ).fetchone()
        )
        db.set_storage_recovery_mode(recovery_active)
        if recovery_active:
            conn.execute("SET checkpoint_threshold='100TB'")
            conn.execute("PRAGMA disable_checkpoint_on_shutdown")
            logger.warning(
                "DuckDB storage recovery mode active: automatic checkpoints disabled"
            )
    finally:
        db.release_connection(conn)
    _runtime_contract = _assert_runtime_contract()
    logger.info("DuckDB startup: pool init complete")


def _assert_runtime_contract() -> RuntimeContract:
    """Reject writes when the effective engine settings drift from deployment config."""
    configured = db.get_runtime_config()
    expected = RuntimeContract(
        duckdb_version=f"v{EXPECTED_DUCKDB_VERSION}",
        checkpoint_threshold=str(configured["checkpoint_threshold"]),
        memory_limit=str(configured["memory_limit"]),
        threads=int(configured["threads"]),
        max_temp_directory_size=str(configured["temp_limit"]),
    )
    conn = db.acquire_connection(timeout=10.0)
    try:
        expected.assert_matches(conn)
        return RuntimeContract.read(conn)
    finally:
        db.release_connection(conn)


async def _startup_db_background(data_dir: Path) -> None:
    logger.info("Starting DuckDB pool initialization in background")
    startup_started = time.perf_counter()
    try:
        await asyncio.to_thread(_startup_db_sync, data_dir)
    except Exception:
        logger.exception("DuckDB startup failed; service remains unavailable")
        _state["status"] = "startup_failed"
        return
    _set_serving_or_ops_writing()
    logger.info(
        "DuckDB pool initialization complete in %.2fs; state=%s",
        time.perf_counter() - startup_started,
        _state["status"],
    )


async def _acquire_query_slot(database: str, *, deadline: float | None = None) -> None:
    if _query_semaphore is None:
        track_event("query_rejected", {"database": database, "reason": "not_ready"})
        raise HTTPException(status_code=503, detail="Query service not ready", headers={"Retry-After": "2"})
    timeout = QUERY_QUEUE_TIMEOUT_SECONDS
    if deadline is not None:
        timeout = max(0.0, min(timeout, deadline - time.monotonic()))
    try:
        await asyncio.wait_for(_query_semaphore.acquire(), timeout=timeout)
    except TimeoutError as e:
        if deadline is not None and timeout < QUERY_QUEUE_TIMEOUT_SECONDS:
            raise HTTPException(status_code=504, detail="Read admission deadline exceeded") from e
        track_event("query_rejected", {"database": database, "reason": "queue_timeout"})
        raise HTTPException(status_code=429, detail="Query server busy", headers={"Retry-After": "2"}) from e


async def _wait_for_startup_before_write() -> bool:
    """Avoid write/open races with async DuckDB pool initialization."""
    if _state["status"] != "starting":
        return True
    deadline = time.perf_counter() + QUERY_RW_STARTUP_WAIT_SECONDS
    while _state["status"] == "starting" and time.perf_counter() < deadline:
        await asyncio.sleep(0.25)
    return _state["status"] != "starting"


def begin_shutdown() -> str:
    """Close admission before any checkpoint or connection teardown begins."""
    previous_status = _state["status"]
    _state["status"] = "shutting_down"
    return previous_status


async def wait_for_database_idle(deadline: float) -> bool:
    """Wait for every tracked reader/writer/publication and merge lock to drain."""
    while time.monotonic() < deadline:
        merge_busy = _merge_lock is not None and _merge_lock.locked()
        if _database_activity_idle() and not merge_busy:
            return True
        await asyncio.sleep(0.01)
    merge_busy = _merge_lock is not None and _merge_lock.locked()
    return _database_activity_idle() and not merge_busy


async def shutdown_database(*, deadline: float) -> bool:
    """Drain, checkpoint in-process, then close; never terminate mid-DuckDB call."""
    previous_status = begin_shutdown()
    if not await wait_for_database_idle(deadline):
        error = TimeoutError("DuckDB activity did not drain before shutdown deadline")
        _storage_health.mark_unhealthy("shutdown drain", error)
        _state["status"] = "shutdown_blocked"
        logger.critical("Shutdown blocked: %s", error)
        return False
    if (
        previous_status in {"serving", "ops_writing", "ops_snapshotting"}
        and _storage_health.snapshot()["healthy"]
        and not db.is_storage_recovery_mode()
    ):
        await _checkpoint_if_due("shutdown", force=True)
    db.close_all()
    _state["status"] = "stopped"
    return True


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _query_semaphore, _merge_lock, _ops_nfl_replace_lock, _delta_publish_semaphore, _delta_publish_inflight
    global _ops_read_count, _ops_write_count, _runtime_contract, _storage_health
    _state["status"] = "starting"
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    storage_owner = StorageOwner(data_dir)
    owner_acquired = False
    startup_task: asyncio.Task | None = None
    watchdog_task: asyncio.Task | None = None
    shutdown_clean = False
    try:
        storage_owner.acquire()
        owner_acquired = True
        _storage_health = StorageHealth()
        _runtime_contract = None
        _ops_read_count = 0
        _ops_write_count = 0
        _query_semaphore = asyncio.Semaphore(MAX_CONCURRENT_QUERIES)
        _merge_lock = asyncio.Lock()
        _ops_nfl_replace_lock = asyncio.Lock()
        _delta_publish_semaphore = asyncio.Semaphore(MAX_INFLIGHT_DELTA_PUBLISHES)
        with _delta_publish_active_lock:
            _delta_publish_inflight = 0
            _delta_publish_active.clear()
        if ASYNC_DB_STARTUP:
            startup_task = asyncio.create_task(_startup_db_background(data_dir))
        else:
            _startup_db_sync(data_dir)
            _set_serving_or_ops_writing()
        watchdog_task = asyncio.create_task(_watchdog())
        yield
    finally:
        if watchdog_task is not None:
            watchdog_task.cancel()
        if startup_task is not None:
            startup_task.cancel()
        if watchdog_task is not None:
            with suppress(asyncio.CancelledError):
                await watchdog_task
        if startup_task is not None:
            with suppress(asyncio.CancelledError):
                await startup_task
        if owner_acquired:
            shutdown_clean = await shutdown_database(
                deadline=time.monotonic() + SHUTDOWN_DRAIN_SECONDS
            )
            if shutdown_clean:
                storage_owner.release()
        if posthog_client is not None:
            try:
                posthog_client.flush()
            except Exception as exc:
                logger.debug("PostHog flush failed: %s", exc)


app = FastAPI(lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=3)


def _storage_wal_states() -> dict[str, Any]:
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    return {
        name: wal_state(data_dir / f"{name}.duckdb.wal")
        for name in ("___leagues", "___ops")
    }


def _disk_state() -> dict[str, int | float]:
    usage = shutil.disk_usage(Path(os.environ.get("DATA_DIR", "/data")))
    used = usage.total - usage.free
    return {
        "total_bytes": usage.total,
        "used_bytes": used,
        "free_bytes": usage.free,
        "used_percent": round((used / usage.total) * 100, 2) if usage.total else 0.0,
    }


def _storage_telemetry() -> dict[str, Any]:
    health = _storage_health.snapshot()
    public_health = {
        **health,
        "error": _safe_storage_error(health["error"]) if health.get("error") else None,
    }
    wal = {
        name: {"bytes": state.bytes, "age_seconds": round(state.age_seconds, 3)}
        for name, state in _storage_wal_states().items()
    }
    with _checkpoint_telemetry_lock:
        checkpoint = dict(_checkpoint_telemetry)
    runtime = asdict(_runtime_contract) if _runtime_contract is not None else {
        "duckdb_version": None,
        "checkpoint_threshold": None,
        "memory_limit": None,
        "threads": None,
        "max_temp_directory_size": None,
    }
    return {
        "storage_health": public_health,
        "wal": wal,
        "disk": _disk_state(),
        "checkpoint": checkpoint,
        "runtime_contract": runtime,
    }


def _assert_storage_write_admission() -> None:
    _storage_health.assert_writable()
    blocked = [
        name
        for name, state in _storage_wal_states().items()
        if _wal_policy.write_blocked(state)
    ]
    if blocked:
        raise StorageUnhealthyError(
            "WAL hard limit reached for " + ", ".join(sorted(blocked))
        )
    disk = _disk_state()
    if disk["free_bytes"] < MIN_FREE_DISK_BYTES:
        raise StorageUnhealthyError(
            "DuckDB disk free space is below the write safety reserve"
        )


@app.middleware("http")
async def storage_write_admission(request: Request, call_next):
    if request.method == "POST" and request.url.path not in {"/query", "/query-parquet"}:
        try:
            _assert_storage_write_admission()
        except StorageUnhealthyError as exc:
            return JSONResponse(
                status_code=503,
                content={"detail": str(exc)},
                headers={"Retry-After": "5", "Cache-Control": "no-store"},
            )
    return await call_next(request)

_READ_START_PATTERN = re.compile(r"^\s*(SELECT|WITH|DESCRIBE|SHOW|EXPLAIN)\b", re.IGNORECASE)
_FORBIDDEN_SQL_TOKEN_PATTERN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|COPY|ATTACH|DETACH|LOAD|INSTALL|"
    r"CALL|PRAGMA|VACUUM|EXPORT|IMPORT|MERGE|REPLACE)\b",
    re.IGNORECASE,
)
# Table functions and env readers start with SELECT and carry no forbidden token, so
# the pattern above never sees them — and they reach the filesystem/network when the
# engine permits external access (2026-07-11 audit P0). Blocked here AND at the engine
# (db._apply_access_hardening) AND in the frontend validator (safe-sql.ts). The
# trailing `\s*\(` keeps ordinary identifiers containing these words legal.
_FORBIDDEN_FUNCTION_PATTERN = re.compile(
    r"\b(read_csv(?:_auto)?|read_json(?:_auto|_objects(?:_auto)?)?|read_ndjson(?:_auto|_objects(?:_auto)?)?|"
    r"read_parquet|parquet_scan|parquet_metadata|parquet_schema|read_text|read_blob|read_xlsx|"
    r"glob|getenv|sniff_csv|copy_database|enable_profiling|register_filesystem)\s*\(",
    re.IGNORECASE,
)
_DB_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")
_MERGE_STATE_SCHEMA = "merge_admin"
_MERGE_STATE_TABLE = "league_merge_state"
_DELTA_STATE_TABLE = "league_delta_merge_state"
_DELTA_MANIFEST_VERSION = 1
_DELTA_SCHEMA_VERSION = "league-delta-v1"
_DAMAGED_DERIVED_TARGETS = (
    "homepage_manager_rankings",
    "matchup_h2h_career",
    "player_fantasy_season",
    "player_fantasy_season_all",
    "standings_by_year",
)
_DELTA_MAX_UPLOAD_BYTES = int(os.environ.get("MAX_DELTA_UPLOAD_BYTES", str(1024 * 1024 * 1024)))
_DELTA_ALLOWED_TABLES = {
    "all_play",
    "draft",
    "draft_manager_career",
    "draft_manager_season",
    "draft_player_career",
    "franchise_identity_audit",
    "franchise_identity_registry",
    "h2h_season",
    "homepage_current_standings",
    "homepage_league_summary",
    "homepage_manager_profiles",
    "homepage_manager_rankings",
    "homepage_top_rivalries",
    "keeper_config",
    "league_context",
    "league_rules",
    "league_settings",
    "manager_overrides",
    "matchup",
    "matchup_career",
    "matchup_h2h_career",
    "matchup_h2h_season",
    "matchup_season",
    "player_fantasy",
    "player_fantasy_career",
    "player_fantasy_career_all",
    "player_fantasy_season",
    "player_fantasy_season_all",
    "schedule",
    "schedule_swap",
    "schedule_swap_season",
    "standings_by_year",
    "standings_config",
    "transaction_manager_career",
    "transaction_manager_season",
    "transaction_player_career",
    "transaction_report_card",
    "transactions",
}
_DELTA_FULL_REQUIRED_TABLES = {"matchup", "player_fantasy", "league_settings"}
_DELTA_REQUIRED_FULL_AGGREGATES = {
    "draft": {"draft_manager_career", "draft_manager_season", "draft_player_career"},
    "matchup": {
        "all_play",
        "h2h_season",
        "homepage_current_standings",
        "homepage_league_summary",
        "homepage_manager_profiles",
        "homepage_manager_rankings",
        "homepage_top_rivalries",
        "matchup_career",
        "matchup_h2h_career",
        "matchup_h2h_season",
        "matchup_season",
        "schedule_swap",
        "schedule_swap_season",
        "standings_by_year",
    },
    "player_fantasy": {
        "player_fantasy_career",
        "player_fantasy_career_all",
        "player_fantasy_season",
        "player_fantasy_season_all",
    },
    "transactions": {
        "transaction_manager_career",
        "transaction_manager_season",
        "transaction_player_career",
        "transaction_report_card",
    },
}
_DELTA_CORE_IDENTITY_KEYS = {
    "draft": ("db_name", "year", "draft_id", "round", "pick"),
    "franchise_identity_audit": ("db_name", "assignment_key"),
    "franchise_identity_registry": ("db_name", "resolved_franchise_id"),
    "keeper_config": ("db_name", "year"),
    "league_context": ("db_name",),
    "league_rules": ("db_name",),
    "league_settings": ("db_name", "year"),
    "manager_overrides": ("db_name", "id"),
    "matchup": ("db_name", "manager_week"),
    "player_fantasy": ("db_name", "player_week"),
    "schedule": ("db_name", "manager_week"),
    "standings_config": ("db_name",),
    "transactions": ("db_name", "transaction_id", "transaction_sequence"),
}
_FAST_PATH_SENTINEL_MAX_TABLES = 12
_FAST_PATH_SENTINEL_MAX_INCOMING_ROWS = 1000
_FAST_PATH_EXCLUDED_PREFIXES = ("player_fantasy",)


def _strip_sql_literals_and_comments(sql: str, *, strip_double_quoted_identifiers: bool = True) -> str:
    """Remove SQL comments/literals before statement safety checks."""
    out = []
    i = 0
    in_single_quote = False
    in_double_quote = False
    in_line_comment = False
    in_block_comment = False

    while i < len(sql):
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < len(sql) else ""

        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                out.append(ch)
            i += 1
            continue

        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                i += 2
            else:
                i += 1
            continue

        if in_single_quote:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_single_quote = False
            out.append(" ")
            i += 1
            continue

        if in_double_quote:
            if ch == '"' and nxt == '"':
                if not strip_double_quoted_identifiers:
                    out.append(ch)
                    out.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_double_quote = False
                out.append(" " if strip_double_quoted_identifiers else ch)
            else:
                out.append(" " if strip_double_quoted_identifiers else ch)
            i += 1
            continue

        if ch == "-" and nxt == "-":
            in_line_comment = True
            i += 2
            continue

        if ch == "/" and nxt == "*":
            in_block_comment = True
            i += 2
            continue

        if ch == "'":
            in_single_quote = True
            out.append(" ")
            i += 1
            continue

        if ch == '"':
            in_double_quote = True
            out.append(" " if strip_double_quoted_identifiers else ch)
            i += 1
            continue

        out.append(ch)
        i += 1

    return "".join(out)


def is_read_only_sql(sql: str) -> bool:
    """Check if SQL is a single read-only statement."""
    scrubbed = _strip_sql_literals_and_comments(sql)
    statements = [stmt.strip() for stmt in scrubbed.split(";") if stmt.strip()]
    if len(statements) != 1:
        return False
    stmt = statements[0]
    if not _READ_START_PATTERN.match(stmt):
        return False
    if _FORBIDDEN_FUNCTION_PATTERN.search(stmt):
        return False
    return not bool(_FORBIDDEN_SQL_TOKEN_PATTERN.search(stmt))


class QueryRequest(BaseModel):
    sql: str
    database: str = "___leagues"
    timeout_seconds: float | None = None


def _remaining_read(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Read request deadline exceeded")
    return remaining


def _ops_read_deadline(req: QueryRequest) -> float:
    budget = req.timeout_seconds
    if budget is not None and (not math.isfinite(budget) or budget <= 0):
        raise HTTPException(status_code=400, detail="timeout_seconds must be finite and positive")
    budget = min(budget, PUBLIC_QUERY_TIMEOUT) if budget is not None else PUBLIC_QUERY_TIMEOUT
    return time.monotonic() + budget


async def _read_admission(function, deadline, *args):
    try:
        timeout = _remaining_read(deadline)
        return await asyncio.wait_for(function(*args), timeout=timeout)
    except TimeoutError as exc:
        raise HTTPException(status_code=504, detail="Read admission deadline exceeded") from exc


async def _run_ops_read(req: QueryRequest, request: Request, *, parquet: bool = False, deadline=None):
    """Honor a shorter worker budget and retain admission until its SQL thread exits."""
    deadline = deadline if deadline is not None else _ops_read_deadline(req)
    request_id = request.headers.get("X-Request-ID", "")
    if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", request_id):
        request_id = hashlib.sha256(os.urandom(16)).hexdigest()[:32]
    timings = {}
    def response_headers():
        return {"X-Request-ID": request_id,
                "Server-Timing": f"queue;dur={timings.get('queue_ms', 0):.3f}, "
                                 f"execute;dur={timings.get('execute_ms', 0):.3f}"}
    execute = _execute_ops_query_parquet if parquet else _execute_ops_query
    started = time.monotonic()
    worker = asyncio.create_task(asyncio.to_thread(
        execute, req.sql, deadline=deadline, timings=timings,
    ))
    outcome = "failed"
    try:
        result = await asyncio.shield(worker)
        outcome = "success"
        return result, response_headers()
    except TimeoutError as exc:
        outcome = "timeout"
        raise HTTPException(status_code=504, detail="Query timed out", headers=response_headers()) from exc
    except asyncio.CancelledError:
        outcome = "cancelled"
        # Cancelling to_thread does not stop DuckDB. Its bounded interrupt must
        # complete before the endpoint releases admission/connection ownership.
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not worker.cancelled():
            worker.exception()
        raise
    finally:
        logger.info("public_read request_id=%s database=___ops queue_ms=%.3f execute_ms=%.3f "
                    "elapsed_ms=%.3f outcome=%s", request_id, timings.get("queue_ms", 0),
                    timings.get("execute_ms", 0), (time.monotonic() - started) * 1000, outcome)


@app.post("/query")
async def query_endpoint(req: QueryRequest, request: Request):
    try:
        validate_read_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/query"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if not is_read_only_sql(req.sql):
        raise HTTPException(status_code=403, detail="Write operations not allowed")

    if _state["status"] == "starting":
        return _query_busy_response(reason="starting")

    # ___ops-only queries use a dedicated connection — no pool contention.
    # These work even during draining since they don't touch ___leagues.
    if req.database == "___ops" and not re.search(r"\b___leagues\b", req.sql, re.IGNORECASE):
        deadline = _ops_read_deadline(req)
        pooled = _ops_read_uses_pool(req.sql)
        if pooled and _state["status"] == "ops_writing" \
                and not await _read_admission(_wait_for_ops_write_to_finish, deadline):
            return _query_busy_response(reason=_state["status"])
        if pooled and _state["status"] not in {"serving", "ops_snapshotting"}:
            return _query_busy_response(reason=_state["status"])
        if pooled:
            await _acquire_query_slot(req.database, deadline=deadline)
        else:
            _begin_ops_read()
        t0 = time.perf_counter()
        try:
            result, read_headers = await _run_ops_read(req, request, deadline=deadline)
            elapsed = time.perf_counter() - t0
            if elapsed > _POSTHOG_SLOW_QUERY_THRESHOLD_SECONDS:
                logger.warning("Slow ___ops query (%.1fs): %s", elapsed, req.sql[:500])
                track_event("query_slow", {"database": "___ops", "elapsed_seconds": round(elapsed, 2)})
            track_event(
                "query_executed",
                {"database": "___ops", "elapsed_seconds": round(elapsed, 2)},
                sample_rate=_POSTHOG_QUERY_SAMPLE_RATE,
            )
            return JSONResponse(content=jsonable_encoder(result), headers=read_headers)
        except HTTPException:
            raise
        except TimeoutError as e:
            logger.error("___ops query timeout (30s): %s", req.sql[:500])
            track_event("query_timed_out", {"database": "___ops", "timeout_seconds": PUBLIC_QUERY_TIMEOUT})
            raise HTTPException(status_code=504, detail="Query timed out") from e
        except _duckdb.CatalogException as e:
            raise HTTPException(status_code=500, detail=f"Catalog Error: {e}") from e
        except _duckdb.BinderException as e:
            raise HTTPException(status_code=500, detail=f"Binder Error: {e}") from e
        except Exception as e:
            logger.error("___ops query failed: %s", req.sql[:500], exc_info=True)
            track_event("query_failed", {"database": "___ops", "error": type(e).__name__})
            raise HTTPException(status_code=500, detail=f"{type(e).__name__}: {e}") from e
        finally:
            if pooled:
                _query_semaphore.release()
            else:
                _end_ops_read()

    # ___ops reads use the dedicated connection above and continue on the old snapshot during an
    # online rebuild. League reads remain conservative for ordinary ___ops writes, which still
    # use the legacy close/reopen path.
    if _state["status"] == "ops_writing" and not await _wait_for_ops_write_to_finish():
        return _query_busy_response(reason=_state["status"])
    if _state["status"] not in {"serving", "ops_snapshotting"}:
        return _query_busy_response(reason=_state["status"])

    await _acquire_query_slot(req.database)
    conn = None
    try:
        try:
            conn = db.acquire_connection()
        except RuntimeError as e:
            track_event("query_rejected", {"database": req.database, "reason": "pool_exhausted"})
            raise HTTPException(
                status_code=429,
                detail="Too many concurrent queries",
                headers={"Retry-After": "2"},
            ) from e
        t0 = time.perf_counter()
        try:
            result = await asyncio.wait_for(
                asyncio.to_thread(_execute_query, conn, req.sql, req.database),
                timeout=PUBLIC_QUERY_TIMEOUT + 5,
            )
            elapsed = time.perf_counter() - t0
            if elapsed > _POSTHOG_SLOW_QUERY_THRESHOLD_SECONDS:
                logger.warning("Slow query (%.1fs): %s", elapsed, req.sql[:500])
                track_event("query_slow", {"database": req.database, "elapsed_seconds": round(elapsed, 2)})
            track_event(
                "query_executed",
                {"database": req.database, "elapsed_seconds": round(elapsed, 2)},
                sample_rate=_POSTHOG_QUERY_SAMPLE_RATE,
            )
            return result
        except TimeoutError as e:
            logger.error("Query timeout (30s): %s", req.sql[:500])
            track_event("query_timed_out", {"database": req.database, "timeout_seconds": PUBLIC_QUERY_TIMEOUT})
            raise HTTPException(status_code=504, detail="Query timed out") from e
        except _duckdb.CatalogException as e:
            raise HTTPException(status_code=500, detail=f"Catalog Error: {e}") from e
        except _duckdb.BinderException as e:
            raise HTTPException(status_code=500, detail=f"Binder Error: {e}") from e
        except Exception as e:
            logger.error("Query failed on %s: %s", req.database, req.sql[:500], exc_info=True)
            track_event("query_failed", {"database": req.database, "error": type(e).__name__})
            raise HTTPException(status_code=500, detail=f"{type(e).__name__}: {e}") from e
    finally:
        if conn is not None:
            db.release_connection(conn)
        _query_semaphore.release()


@app.post("/query-parquet")
async def query_parquet_endpoint(req: QueryRequest, request: Request):
    """Return a read-only ___ops query as compact Parquet bytes."""
    try:
        validate_read_token(get_bearer_token(request))
    except AuthError as exc:
        raise HTTPException(status_code=401, detail="Unauthorized") from exc
    if req.database != "___ops":
        raise HTTPException(status_code=400, detail="Parquet query transport is limited to ___ops")
    if not is_read_only_sql(req.sql):
        raise HTTPException(status_code=403, detail="Write operations not allowed")
    deadline = _ops_read_deadline(req)
    if _state["status"] == "starting":
        return _query_busy_response(reason="starting")
    pooled = _ops_read_uses_pool(req.sql)
    if pooled and _state["status"] not in {"serving", "ops_snapshotting"}:
        return _query_busy_response(reason=_state["status"])
    if pooled:
        await _acquire_query_slot(req.database, deadline=deadline)
    else:
        _begin_ops_read()
    try:
        payload, read_headers = await _run_ops_read(req, request, parquet=True, deadline=deadline)
        return Response(
            content=payload,
            media_type="application/vnd.apache.parquet",
            headers={"Content-Encoding": "identity", **read_headers},
        )
    except HTTPException:
        raise
    except TimeoutError as exc:
        raise HTTPException(status_code=504, detail="Query timed out") from exc
    except _duckdb.CatalogException as exc:
        raise HTTPException(status_code=500, detail=f"Catalog Error: {exc}") from exc
    except _duckdb.BinderException as exc:
        raise HTTPException(status_code=500, detail=f"Binder Error: {exc}") from exc
    except Exception as exc:
        logger.error("___ops Parquet query failed: %s", req.sql[:500], exc_info=True)
        raise HTTPException(status_code=500, detail=f"{type(exc).__name__}: {exc}") from exc
    finally:
        if pooled:
            _query_semaphore.release()
        else:
            _end_ops_read()


@app.post("/query-rw")
async def query_rw_endpoint(req: QueryRequest, request: Request):
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/query-rw"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if not _DB_NAME_PATTERN.fullmatch(req.database):
        raise HTTPException(status_code=400, detail="Invalid database name")

    if _state["status"] == "starting":
        if not await _wait_for_startup_before_write():
            return _query_busy_response(reason="starting")

    if _state["status"] not in {"serving", "ops_writing"}:
        return _query_busy_response(reason=_state["status"])

    if req.database == "___ops":
        # ___ops writes need to briefly close the read pool because public
        # connections attach ___ops read-only, but they do not mutate
        # ___leagues and must not sit in the same global queue as league
        # publishes. The thread-side _ops_lock still serializes the actual
        # DuckDB ___ops writer.
        t0_rw = time.perf_counter()
        deadline = None
        request_timeout = ADMIN_QUERY_TIMEOUT + 5
        committed = None
        if req.timeout_seconds is not None:
            if not math.isfinite(req.timeout_seconds) or not 0.1 <= req.timeout_seconds <= ADMIN_QUERY_TIMEOUT:
                raise HTTPException(
                    status_code=400,
                    detail=f"timeout_seconds must be between 0.1 and {ADMIN_QUERY_TIMEOUT:g}",
                )
            deadline = time.monotonic() + req.timeout_seconds
            request_timeout = req.timeout_seconds + 0.25
            committed = threading.Event()
        try:
            result = await asyncio.wait_for(
                asyncio.to_thread(
                    _execute_ops_query_rw_serialized,
                    req.sql,
                    deadline=deadline,
                    on_commit=committed.set if committed is not None else None,
                ),
                timeout=request_timeout,
            )
            track_event(
                "query_rw_executed",
                {"database": "___ops", "elapsed_seconds": round(time.perf_counter() - t0_rw, 2)},
            )
            return result
        except TimeoutError as e:
            if committed is not None and committed.is_set():
                logger.warning("___ops write committed before cleanup exceeded request deadline")
                track_event("query_rw_committed_cleanup_pending", {"database": "___ops"})
                return []
            logger.error("___ops read-write query timeout (%ss): %s", ADMIN_QUERY_TIMEOUT, req.sql[:500])
            raise HTTPException(status_code=504, detail="Query timed out") from e
    if _league_write_stays_online(req.sql, req.database):
        # Same online writer as a league merge: its own connection, serialized
        # by the merge lock, while the read pool keeps the file open.
        async with _merge_lock:
            if _state["status"] not in {"serving", "ops_writing", "ops_snapshotting"}:
                return _query_busy_response(reason=_state["status"])
            t0_rw = time.perf_counter()
            try:
                result = await asyncio.to_thread(_execute_query_rw, req.sql, req.database)
            except TimeoutError as e:
                logger.error("Read-write query timeout (%ss): %s", ADMIN_QUERY_TIMEOUT, req.sql[:500])
                raise HTTPException(status_code=504, detail="Query timed out") from e
            track_event(
                "query_rw_executed",
                {
                    "database": req.database,
                    "elapsed_seconds": round(time.perf_counter() - t0_rw, 2),
                    "online": True,
                },
            )
            return result

    async with _merge_lock:
        _state["status"] = "draining"
        elapsed = 0
        while db.get_active_count() > 0 and elapsed < SOFT_DRAIN_TIMEOUT:
            await asyncio.sleep(0.5)
            elapsed += 0.5
        db.close_all()

        t0_rw = time.perf_counter()
        try:
            result = await asyncio.to_thread(_execute_query_rw, req.sql, req.database)
            track_event(
                "query_rw_executed",
                {"database": req.database, "elapsed_seconds": round(time.perf_counter() - t0_rw, 2)},
            )
            return result
        except TimeoutError as e:
            logger.error("Read-write query timeout (%ss): %s", ADMIN_QUERY_TIMEOUT, req.sql[:500])
            raise HTTPException(status_code=504, detail="Query timed out") from e
        finally:
            await _reopen_pool_after_write("read-write query")
            _set_serving_or_ops_writing()


def _json_safe_row(row: dict) -> dict:
    """Convert DuckDB non-finite numeric values to JSON-safe SQL NULLs."""
    return {
        key: None if isinstance(value, float) and not math.isfinite(value) else value
        for key, value in row.items()
    }


def _execute_with_timeout(conn, sql: str, timeout_seconds: float) -> list[dict]:
    """Execute query with hard wall-clock timeout via interrupt()."""
    timer = threading.Timer(timeout_seconds, conn.interrupt)
    timer.start()
    try:
        result = conn.execute(sql)
        if result.description is None:
            return []
        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()
        return [_json_safe_row(dict(zip(columns, row))) for row in rows]
    except _duckdb.InterruptException as exc:
        raise TimeoutError(f"Query exceeded {timeout_seconds}s wall-clock limit") from exc
    except Exception as exc:
        _mark_storage_failure_if_fatal(exc, "query execution")
        raise
    finally:
        timer.cancel()
        timer.join()  # A late interrupt must not hit the next user of this connection.


def _split_sql_statements(sql: str) -> list[str]:
    """Split a small admin SQL script without breaking quoted literals."""
    statements: list[str] = []
    current: list[str] = []
    quote: str | None = None
    line_comment = False
    block_comment = False
    index = 0
    while index < len(sql):
        char = sql[index]
        following = sql[index + 1] if index + 1 < len(sql) else ""
        current.append(char)
        if line_comment:
            if char in "\r\n":
                line_comment = False
        elif block_comment:
            if char == "*" and following == "/":
                current.append(following)
                index += 1
                block_comment = False
        elif quote is not None:
            if char == quote:
                if following == quote:
                    current.append(following)
                    index += 1
                else:
                    quote = None
        elif char in {"'", '"'}:
            quote = char
        elif char == "-" and following == "-":
            current.append(following)
            index += 1
            line_comment = True
        elif char == "/" and following == "*":
            current.append(following)
            index += 1
            block_comment = True
        elif char == ";":
            statement = "".join(current[:-1]).strip()
            if statement:
                statements.append(statement)
            current = []
        index += 1
    statement = "".join(current).strip()
    if statement:
        statements.append(statement)
    return statements


def _execute_script_with_timeout(
    conn,
    sql: str,
    timeout_seconds: float,
    *,
    on_commit=None,
) -> list[dict]:
    """Execute one or more write statements with a hard wall-clock timeout."""
    timer = threading.Timer(timeout_seconds, conn.interrupt)
    timer.start()
    try:
        result = None
        # DuckDB versions differ on multi-statement conn.execute() behavior.
        # Keep execution predictable without splitting semicolons embedded in
        # status/error strings or quoted identifiers.
        statements = _split_sql_statements(sql)
        for index, statement in enumerate(statements):
            result = conn.execute(statement)
            if (
                on_commit is not None
                and index == len(statements) - 1
                and re.fullmatch(r"COMMIT(?:\s+TRANSACTION)?", statement.strip(), flags=re.IGNORECASE)
            ):
                on_commit()
        if result is None or result.description is None:
            return []
        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()
        return [_json_safe_row(dict(zip(columns, row))) for row in rows]
    except _duckdb.InterruptException as exc:
        raise TimeoutError(f"Query exceeded {timeout_seconds}s wall-clock limit") from exc
    except Exception as exc:
        _mark_storage_failure_if_fatal(exc, "admin write execution")
        raise
    finally:
        timer.cancel()


def _interrupting_execute(
    conn, sql: str, params=None, *, step: str, timeout_seconds: float = MERGE_STEP_TIMEOUT_SECONDS
):
    """Execute a merge write step with a DuckDB interrupt timer."""

    def interrupt() -> None:
        logger.error("Merge step timed out after %.1fs: %s", timeout_seconds, step)
        try:
            conn.interrupt()
        except Exception as exc:
            logger.warning("Failed to interrupt timed-out merge step %s: %s", step, exc)

    timer = threading.Timer(timeout_seconds, interrupt)
    timer.daemon = True
    timer.start()
    try:
        if params is None:
            return conn.execute(sql)
        return conn.execute(sql, params)
    except _duckdb.InterruptException as exc:
        raise TimeoutError(f"Merge step exceeded {timeout_seconds:.1f}s: {step}") from exc
    except Exception as exc:
        _mark_storage_failure_if_fatal(exc, step)
        raise
    finally:
        timer.cancel()


class _MergeDeadlineTimer(threading.Timer):
    """Serialize cancellation with cooperative expiry and connection interrupt."""

    def __init__(self, interval, function, expire_action):
        self._exit_lock = threading.Lock()
        self._expire_action = expire_action
        super().__init__(interval, function)

    def cancel(self):
        with self._exit_lock:
            super().cancel()

    def expire_if_armed(self):
        with self._exit_lock:
            if not self.finished.is_set():
                self._expire_action()


def _commit_merge(
    conn,
    *,
    step: str,
    hard_exit_timer: threading.Timer,
    timeout_seconds: float = MERGE_STEP_TIMEOUT_SECONDS,
):
    """Disarm process termination before COMMIT can run an automatic checkpoint.

    The statement still has its DuckDB interrupt timeout; worker deadlines are
    unchanged. Cancelling only before the later explicit checkpoint is too late.
    """
    hard_exit_timer.cancel()
    return _interrupting_execute(conn, "COMMIT", step=step, timeout_seconds=timeout_seconds)


def _start_merge_hard_exit_timer(
    db_name: str,
    seconds: float | None = None,
    interrupt=None,
) -> threading.Timer:
    """Write-close storage and interrupt the connection when a merge deadline expires."""
    budget = MERGE_HARD_EXIT_SECONDS if seconds is None else seconds

    def expire_action() -> None:
        error = TimeoutError(f"League merge for {db_name} exceeded {budget:.1f}s")
        _storage_health.mark_unhealthy(f"merge deadline {db_name}", error)
        _state["status"] = "storage_unhealthy"
        if interrupt is not None:
            try:
                interrupt()
            except Exception as exc:
                logger.error("Failed to interrupt expired merge for %s: %s", db_name, exc)

    def deadline_expired() -> None:
        logger.critical(
            "League merge for %s exceeded %.1fs; interrupting and write-closing storage",
            db_name,
            budget,
        )
        timer.expire_if_armed()

    timer = _MergeDeadlineTimer(budget, deadline_expired, expire_action)
    timer.daemon = True
    timer.start()
    return timer


def _ops_read_uses_pool(sql: str) -> bool:
    """Registered NFL relations use the pool's already attached NFL catalog."""
    scrubbed = _strip_sql_literals_and_comments(sql, strip_double_quoted_identifiers=False)
    nfl_reference = r"\b(?:___ops_nfl|nfl_historical)\b"
    if re.search(nfl_reference, scrubbed, re.IGNORECASE):
        return True
    # Existing schema discovery filters catalogs by string literals. Those
    # literals name the catalog to inspect, not a harmless projected value.
    introspection = r"\b(?:information_schema|duckdb_columns|duckdb_tables|duckdb_views|duckdb_databases)\b"
    return bool(re.search(introspection, scrubbed, re.IGNORECASE)
                and re.search(nfl_reference, sql, re.IGNORECASE))


def _acquire_ops_read_gate(deadline: float | None) -> bool:
    """Wait for ___ops file work; return whether the rebuild lock is now held."""
    while not _ops_rebuild_shared.is_set():
        remaining = _remaining_read(deadline) if deadline is not None else 0.05
        if _ops_rebuild_lock.acquire(timeout=min(0.05, remaining)):
            return True
    return False


@contextmanager
def _ops_read_connection(sql: str, *, deadline: float | None = None, timings: dict | None = None):
    """Own the connection until native execution/serialization actually finishes."""
    # Match every OPS writer and OPS-backed fleet merge's lock order. Without
    # this outer gate, a metadata read can take ``_ops_lock`` after a fleet
    # merge has taken ``_ops_rebuild_lock`` but before it registers the shared
    # read-only attachment. The merge then times out after two seconds even
    # though both operations are individually healthy. Once that attachment is
    # registered the merge only reads ___ops, so the gate opens for other reads.
    started = time.monotonic()
    try:
        holds_rebuild_lock = _acquire_ops_read_gate(deadline)
    except TimeoutError as exc:
        if timings is not None:
            timings["queue_ms"] = (time.monotonic() - started) * 1000
        raise TimeoutError("Read deadline exceeded waiting for OPS publication") from exc
    try:
        if not db._ops_lock.acquire(timeout=_remaining_read(deadline) if deadline is not None else -1):
            if timings is not None:
                timings["queue_ms"] = (time.monotonic() - started) * 1000
            raise TimeoutError("Read deadline exceeded waiting for OPS writer")
        try:
            conn = db.get_ops_connection() or db.reopen_ops_connection()
            if conn is None:
                raise RuntimeError("___ops connection is unavailable")
            if timings is not None:
                timings["queue_ms"] = (time.monotonic() - started) * 1000
            yield conn
        finally:
            db._ops_lock.release()
    finally:
        if holds_rebuild_lock:
            _ops_rebuild_lock.release()


def _execute_ops_query(sql: str, *, deadline: float | None = None, timings: dict | None = None) -> list[dict]:
    """Metadata stays dedicated; NFL reads reuse the existing admitted pool."""
    deadline = deadline if deadline is not None else time.monotonic() + PUBLIC_QUERY_TIMEOUT
    with _ops_read_connection(sql, deadline=deadline, timings=timings) as conn:
        started = time.monotonic()
        try:
            result = _execute_with_timeout(conn, sql, _remaining_read(deadline))
            _remaining_read(deadline)
            return result
        finally:
            if timings is not None:
                timings["execute_ms"] = (time.monotonic() - started) * 1000


def _execute_ops_query_parquet(sql: str, *, deadline: float | None = None, timings: dict | None = None) -> bytes:
    """Execute one ___ops query and serialize it in Arrow/Parquet, not Python rows."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    deadline = deadline if deadline is not None else time.monotonic() + PUBLIC_QUERY_TIMEOUT
    with _ops_read_connection(sql, deadline=deadline, timings=timings) as conn:
        started = time.monotonic()
        timer = threading.Timer(_remaining_read(deadline), conn.interrupt)
        timer.start()
        try:
            table = conn.execute(sql).to_arrow_table()
            sink = pa.BufferOutputStream()
            pq.write_table(table, sink, compression="zstd")
            _remaining_read(deadline)
            return sink.getvalue().to_pybytes()
        except _duckdb.InterruptException as exc:
            raise TimeoutError(f"Query exceeded {PUBLIC_QUERY_TIMEOUT}s wall-clock limit") from exc
        except Exception as exc:
            _mark_storage_failure_if_fatal(exc, "OPS parquet query")
            raise
        finally:
            timer.cancel()
            timer.join()
            if timings is not None:
                timings["execute_ms"] = (time.monotonic() - started) * 1000


def _sql_requests_checkpoint(sql: str) -> bool:
    """Identify admin scripts whose work includes a DuckDB checkpoint."""
    scrubbed = _strip_sql_literals_and_comments(sql, strip_double_quoted_identifiers=False)
    return re.search(r"\b(?:FORCE\s+)?CHECKPOINT\b", scrubbed, flags=re.IGNORECASE) is not None


def _sql_changes_catalog(sql: str) -> bool:
    """Return whether an admin script changes schemas, tables, views, or attachments."""
    scrubbed = _strip_sql_literals_and_comments(sql, strip_double_quoted_identifiers=False)
    return re.search(
        r"\b(?:CREATE|ALTER|DROP|RENAME|ATTACH|DETACH|USE)\b",
        scrubbed,
        flags=re.IGNORECASE,
    ) is not None


_ONLINE_LEAGUE_STATEMENT = re.compile(
    r"\s*(?:BEGIN|START|COMMIT|ROLLBACK|SELECT|WITH|VALUES|INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP)\b",
    flags=re.IGNORECASE,
)


def _league_write_stays_online(sql: str, database: str) -> bool:
    """Ordinary league SQL commits beside open reads, exactly like a league merge.

    Settings saves and import receipts arrive here. The close/reopen path makes
    each one checkpoint and reopen the whole league file, so one owner saving a
    few settings used to take every page down for minutes. It remains only for
    checkpoints and for statements that act on the connection or the file.
    """
    if database != "___leagues" or _sql_requests_checkpoint(sql):
        return False
    statements = [
        statement
        for raw in _split_sql_statements(sql)
        if (statement := _strip_sql_literals_and_comments(raw).strip(" \t\r\n;"))
    ]
    return bool(statements) and all(_ONLINE_LEAGUE_STATEMENT.match(s) for s in statements)


def _ops_write_needs_nfl_attachment(sql: str) -> bool:
    """Source-free metadata DDL/VALUES/UPDATE does not need the NFL catalog.

    Keep attachment for source queries, view publication and session-changing
    scripts rather than trying to resolve their indirect view dependencies.
    """
    scrubbed = _strip_sql_literals_and_comments(sql, strip_double_quoted_identifiers=False)
    return bool(re.search(
        r"\b(?:___ops_nfl|nfl_historical|USE|CALL|EXECUTE)\b|(?:^|;)\s*SET\b",
        scrubbed, flags=re.IGNORECASE,
    ))


@contextmanager
def _ops_write_phase(phase: str):
    """One bounded owner-stack diagnostic per slow phase; never SQL or locals."""
    started = time.monotonic()
    owner = threading.get_ident()
    logger.info("ops_write phase=%s status=started thread_id=%s", phase, owner)

    def stalled():
        frame = sys._current_frames().get(owner)
        locations = []
        try:
            while frame is not None and len(locations) < 16:
                locations.append(f"{Path(frame.f_code.co_filename).name}:{frame.f_lineno}:{frame.f_code.co_name}")
                frame = frame.f_back
        finally:
            del frame  # Do not retain SQL/connection locals through frame references.
        logger.warning("ops_write_stalled phase=%s elapsed_seconds=%.3f thread_id=%s stack=%s",
                       phase, time.monotonic() - started, owner, " <- ".join(locations))

    timer = threading.Timer(OPS_WRITE_STALL_DIAGNOSTIC_SECONDS, stalled)
    timer.daemon = True
    timer.start()
    status = "completed"
    try:
        yield
    except BaseException:
        status = "failed"
        raise
    finally:
        timer.cancel()
        timer.join()
        logger.info("ops_write phase=%s status=%s elapsed_seconds=%.3f thread_id=%s",
                    phase, status, time.monotonic() - started, owner)


def _execute_ops_query_rw(sql: str, *, operation=None, deadline: float | None = None, on_commit=None):
    """Execute an admin write against ___ops without draining ___leagues reads."""
    import db as _db

    data_dir = _db.get_data_dir()
    ops_path = data_dir / "___ops.duckdb"
    conn = None
    result = None
    completed = False

    # Autocommit DDL/DML and connection close can checkpoint implicitly.
    # Interrupt queries, but never terminate the server inside those writes.
    checkpoint_sql = _sql_requests_checkpoint(sql)
    changes_catalog = operation is None and _sql_changes_catalog(sql)
    needs_nfl_attachment = operation is None and _ops_write_needs_nfl_attachment(sql)
    reuse_hot_ops_connection = (
        operation is None
        and not changes_catalog
        and not needs_nfl_attachment
        and not checkpoint_sql
    )
    borrowed_hot_connection = False
    def remaining():
        if deadline is None:
            return ADMIN_QUERY_TIMEOUT
        budget = deadline - time.monotonic()
        if budget <= 0:
            raise TimeoutError("League rename exceeded its SQL deadline")
        return budget

    if not _db._ops_lock.acquire(timeout=remaining() if deadline is not None else -1):
        raise TimeoutError("OPS writer lock exceeded the rename deadline")
    try:
        # Pending writers must not advertise a site outage while a fleet
        # reader holds OPS. Keep the attachment gate locked, but enter the
        # exclusive-write state/cleanup only after existing references drain.
        try:
            _drain_ops_attachments_for_snapshot(
                timeout_seconds=min(PUBLIC_QUERY_TIMEOUT, ADMIN_QUERY_TIMEOUT / 2, remaining()))
        except RuntimeError as exc:
            if deadline is not None:
                raise TimeoutError("OPS readers did not drain within the rename deadline") from exc
            raise
        remaining()
        _begin_ops_write_state()
        try:
            if reuse_hot_ops_connection:
                conn = _db.get_ops_connection() or _db.reopen_ops_connection()
                if conn is None:
                    raise RuntimeError("Unable to reuse the ___ops writer connection")
                borrowed_hot_connection = True
            else:
                with _ops_write_phase("reader_close"):
                    _db.close_ops_connection()
                last_connect_error: Exception | None = None
                for attempt in range(8):
                    remaining()
                    try:
                        with _ops_write_phase("conn_open"):
                            conn = _db.connect_database(ops_path, data_dir=data_dir)
                        break
                    except _duckdb.BinderException as exc:
                        last_connect_error = exc
                        if "unique file handle conflict" not in str(exc).lower() or attempt == 7:
                            raise
                        # Let a read-only attachment finish detaching, but never
                        # close unrelated public connections to force an OPS write.
                        time.sleep(min(0.25 * (attempt + 1), remaining()))
                        _db.close_ops_connection()
                if conn is None:
                    raise RuntimeError(f"Unable to open ___ops writer: {last_connect_error}")
            if operation is not None:
                # Rename reuses the exclusive OPS lifecycle, not SQL-script
                # checkpointing or the legacy public-pool-close fallback.
                with _ops_write_phase("sql"):
                    result = operation(conn)
                completed = True
                return result
            if needs_nfl_attachment:
                with _ops_write_phase("nfl_attach"):
                    _db._attach_ops_nfl(fleet_merge._AggregationConnection(
                        conn, lambda raw, statement, params=None, **_: _interrupting_execute(
                            raw, statement, params, step="OPS NFL attachment",
                            timeout_seconds=min(MERGE_STEP_TIMEOUT_SECONDS, remaining()))))
            with _ops_write_phase("sql"):
                script_timeout = min(
                    DUCKDB_CHECKPOINT_TIMEOUT_SECONDS if checkpoint_sql else ADMIN_QUERY_TIMEOUT,
                    remaining(),
                )
                if on_commit is None:
                    result = _execute_script_with_timeout(conn, sql, script_timeout)
                else:
                    result = _execute_script_with_timeout(
                        conn,
                        sql,
                        script_timeout,
                        on_commit=on_commit,
                    )
            with _ops_write_phase("checkpoint"):
                _checkpoint_connection_if_wal_large(conn, ops_path, reason="___ops write")
            completed = True
            return result
        finally:
            cleanup_error: Exception | None = None
            try:
                # Keep the serialized OPS handle hot after ordinary DML. On a
                # failed write, discard it so no aborted transaction or
                # invalidated connection can leak into the next request.
                if conn is not None and (not borrowed_hot_connection or not completed):
                    with _ops_write_phase("close"):
                        if borrowed_hot_connection:
                            _db.close_ops_connection()
                        else:
                            conn.close()
            except Exception as exc:
                cleanup_error = exc
                logger.exception("Failed closing ___ops writer")
            reopen_actions = []
            if not borrowed_hot_connection or not completed:
                reopen_actions.append(("reopen ___ops connection", _db.reopen_ops_connection))
            if changes_catalog:
                reopen_actions.append(("refresh DuckDB metadata", _db.refresh_metadata))
            for label, action in reopen_actions:
                try:
                    with _ops_write_phase("reopen" if label == "reopen ___ops connection" else "metadata"):
                        action()
                except Exception as exc:
                    if cleanup_error is None:
                        cleanup_error = exc
                    logger.exception("Failed to %s after ___ops write", label)
                    if operation is not None and label == "reopen ___ops connection":
                        # Commit durability and reader recovery are separate.
                        # Keep the receipt result, but never advertise a ready
                        # service with its OPS reader missing. Exclude raw error
                        # details from the response and readiness surface.
                        recovery_error = f"OPS reader recovery failed ({type(exc).__name__})"
                        _state.update(status="recovery_failed", recovery_error=recovery_error)
                        if result is not None:
                            result["recovery_error"] = recovery_error
            try:
                if cleanup_error is not None and operation is None:
                    raise cleanup_error
            finally:
                _end_ops_write_state()
    finally:
        _db._ops_lock.release()


def _execute_ops_query_rw_serialized(
    sql: str,
    *,
    operation=None,
    deadline: float | None = None,
    on_commit=None,
):
    """Run an ___ops write without racing an online replacement snapshot."""
    if deadline is None:
        with _ops_rebuild_lock:
            if on_commit is None:
                return _execute_ops_query_rw(sql)
            return _execute_ops_query_rw(sql, on_commit=on_commit)
    if not _ops_rebuild_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise TimeoutError("OPS publication lock exceeded the rename deadline")
    try:
        return _execute_ops_query_rw(
            sql,
            operation=operation,
            deadline=deadline,
            on_commit=on_commit,
        )
    finally:
        _ops_rebuild_lock.release()


_OPS_MERGE_SCHEMA = "nfl_historical"
_OPS_MERGE_IDENT = re.compile(r"^[A-Za-z0-9_]+$")


def _merge_ops_tables(incoming_path: Path) -> dict:
    """Build and atomically hand off a new ___ops snapshot.

    Rebuilding the incoming tables happens against a staging copy while the old dedicated read
    connection remains available. Only the final close/rename/reopen is serialized with readers.
    """
    import db as _db

    data_dir = _db.get_data_dir()
    ops_path = data_dir / "___ops.duckdb"
    staging_path = data_dir / f"___ops.merge.{time.time_ns()}.duckdb"
    conn = None

    def deadline_expired() -> None:
        error = TimeoutError(f"/merge-ops exceeded {OPS_MERGE_HARD_EXIT:.1f}s")
        _storage_health.mark_unhealthy("OPS merge deadline", error)
        _state["status"] = "storage_unhealthy"
        logger.critical(
            "/merge-ops exceeded %.1fs; interrupting and write-closing storage",
            OPS_MERGE_HARD_EXIT,
        )
        if conn is not None:
            with suppress(Exception):
                conn.interrupt()

    hard_timer = threading.Timer(OPS_MERGE_HARD_EXIT, deadline_expired)
    hard_timer.daemon = True
    hard_timer.start()
    result: dict | None = None
    try:
        with _ops_rebuild_lock:
            # Briefly gate ___ops readers for a consistent checkpoint. Once the
            # staging copy exists, reads resume against the old snapshot.
            _begin_ops_write_state(snapshot=False)
            try:
                _drain_ops_attachments_for_snapshot()
                with _db._ops_lock:
                    _db.close_ops_connection()
                    _db.close_pool()
                    checkpoint_conn = _db.connect_database(ops_path, data_dir=data_dir)
                    try:
                        checkpoint_conn.execute("CHECKPOINT")
                    finally:
                        checkpoint_conn.close()
                    # Linux can copy the checkpointed snapshot while the shared
                    # writable attachment is open. Windows denies that file
                    # share mode, so its test/runtime reopens immediately after
                    # the copy instead.
                    if os.name != "nt":
                        _db.reopen_ops_connection()
                        _db.reopen_pool()

                # The expensive copy and table rebuild run with the old snapshot
                # queryable. Only the final handoff below gates readers again.
                _state["status"] = "ops_snapshotting"

                shutil.copy2(ops_path, staging_path)
                if os.name == "nt":
                    _db.reopen_ops_connection()
                    _db.reopen_pool()
                conn = _db.connect_database(staging_path, data_dir=data_dir, threads=WRITE_DUCKDB_THREADS)

                conn.execute(f"ATTACH '{incoming_path.as_posix()}' AS _incoming (READ_ONLY)")
                try:
                    rows = conn.execute(
                        "SELECT table_schema, table_name FROM information_schema.tables "
                        "WHERE table_catalog = '_incoming' AND table_type = 'BASE TABLE' "
                        "ORDER BY table_name"
                    ).fetchall()
                    if not rows:
                        raise RuntimeError("uploaded bundle contains no tables")
                    merged: dict[str, int] = {}
                    conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{_OPS_MERGE_SCHEMA}"')
                    for schema, table in rows:
                        if not _OPS_MERGE_IDENT.match(str(table)):
                            raise RuntimeError(f"unsafe table name in bundle: {table!r}")
                        tgt = f'"{_OPS_MERGE_SCHEMA}"."{table}"'
                        src = f'_incoming."{schema}"."{table}"'
                        _execute_script_with_timeout(
                            conn, f"CREATE OR REPLACE TABLE {tgt} AS SELECT * FROM {src}", OPS_MERGE_TIMEOUT
                        )
                        n = conn.execute(f"SELECT COUNT(*) FROM {tgt}").fetchone()[0]
                        merged[str(table)] = int(n)
                        logger.info("/merge-ops replaced %s.%s -> %d rows", _OPS_MERGE_SCHEMA, table, n)
                finally:
                    try:
                        conn.execute("DETACH _incoming")
                    except Exception:
                        logger.exception("/merge-ops failed to DETACH incoming bundle")
                _checkpoint_connection_if_wal_large(conn, staging_path, reason="merge-ops staging", force=True)
                result = {"status": "merged", "database": "___ops", "tables": merged}
            finally:
                cleanup_error: Exception | None = None
                try:
                    if conn is not None:
                        conn.close()
                except Exception as exc:
                    cleanup_error = exc
                    logger.exception("Failed closing ___ops writer after /merge-ops")
                if cleanup_error is None and result is not None:
                    try:
                        # The old snapshot was online while the staging file was built. This is
                        # the final exclusive handoff for in-flight ___ops reads.
                        _state["status"] = "ops_writing"
                        _drain_ops_attachments_for_snapshot()
                        with _db._ops_lock:
                            _db.close_ops_connection()
                            _db.close_pool()
                            os.replace(staging_path, ops_path)
                            _db.reopen_ops_connection()
                            _db.reopen_pool()
                            _db.refresh_metadata()
                    except Exception as exc:
                        cleanup_error = exc
                        logger.exception("Failed to hand off rebuilt ___ops snapshot")
                elif _db.get_ops_connection() is None:
                    try:
                        with _db._ops_lock:
                            _db.reopen_ops_connection()
                    except Exception as exc:
                        cleanup_error = exc
                        logger.exception("Failed to restore ___ops read connection")
                staging_path.unlink(missing_ok=True)
                try:
                    if cleanup_error is not None:
                        raise cleanup_error
                finally:
                    _end_ops_write_state()
            return result
    finally:
        hard_timer.cancel()


_OPS_REFERENCE_PATTERN = re.compile(r'(?<![\w])"?___ops"?(?=\s*\.)', re.IGNORECASE)
_ops_attachment_lock = threading.Lock()
_ops_attachment_users = 0


def _query_needs_ops_attachment(sql: str, database: str) -> bool:
    if database == "___ops":
        return True
    scrubbed = _strip_sql_literals_and_comments(sql, strip_double_quoted_identifiers=False)
    return bool(_OPS_REFERENCE_PATTERN.search(scrubbed))


def _acquire_ops_attachment(conn, *, lock_timeout: float | None = None) -> None:
    """Count a query using the process-wide shared ___ops attachment.

    DuckDB connections opened on the same database file share attached catalogs.
    The count lets exclusive snapshot/catalog handoffs wait for every active
    reader before they briefly detach the shared catalog.
    """
    global _ops_attachment_users
    if not (db.get_data_dir() / "___ops.duckdb").exists():
        raise RuntimeError("___ops database is unavailable")
    # Match the OPS writer's lock order. A new read cannot enter between the
    # writer detaching the shared handle and finishing its exclusive work.
    # Release needs only the attachment lock so existing readers can drain.
    # Keep lock waiting inside the HTTP query's existing five-second margin;
    # a timed-out thread must not resume using a connection returned to the pool.
    if lock_timeout is None:
        lock_timeout = min(2.0, PUBLIC_QUERY_TIMEOUT)
    if not db._ops_lock.acquire(timeout=lock_timeout):
        raise TimeoutError("OPS attachment is busy with a metadata writer")
    try:
        with _ops_attachment_lock:
            catalogs = {row[0] for row in conn.execute(
                "SELECT database_name FROM duckdb_databases()"
            ).fetchall()}
            if "___ops" not in catalogs:
                raise RuntimeError("shared ___ops attachment is unavailable")
            _ops_attachment_users += 1
    finally:
        db._ops_lock.release()


def _release_ops_attachment(conn) -> None:
    global _ops_attachment_users
    with _ops_attachment_lock:
        if _ops_attachment_users <= 0:
            logger.error("___ops attachment user count underflow")
            _ops_attachment_users = 0
            return
        _ops_attachment_users -= 1


def _drain_ops_attachments_for_snapshot(timeout_seconds: float = QUERY_OPS_WRITE_WAIT_SECONDS) -> None:
    """Wait for read-pool ___ops attachments before opening or replacing its file.

    DuckDB shares attachments across connections to the same database instance. An
    active public query can therefore keep the old ___ops file attached even after
    the dedicated ___ops read connection is closed. Snapshot handoff must drain
    those readers at its two short exclusive boundaries; staging remains online.
    """
    deadline = time.perf_counter() + timeout_seconds
    while True:
        with _ops_attachment_lock:
            active = _ops_attachment_users
        if active == 0:
            return
        if time.perf_counter() >= deadline:
            raise RuntimeError(
                f"timed out waiting for {active} public ___ops attachment(s) to drain before snapshot handoff"
            )
        time.sleep(0.05)


def _execute_query(conn, sql: str, database: str = "___leagues") -> list[dict]:
    # Set the active database so unqualified table references resolve correctly
    switched = False
    attached_ops = False
    needs_ops = _query_needs_ops_attachment(sql, database)
    if needs_ops:
        _acquire_ops_attachment(conn)
        attached_ops = True
    if database and database != "___leagues":
        try:
            conn.execute(f'USE "{database}"')
            switched = True
        except Exception:
            pass
    try:
        return _execute_with_timeout(conn, sql, PUBLIC_QUERY_TIMEOUT)
    finally:
        if switched:
            try:
                conn.execute('USE "___leagues"')
            except Exception:
                pass
        if attached_ops:
            _release_ops_attachment(conn)


def _execute_query_rw(sql: str, database: str = "___leagues") -> list[dict]:
    data_dir = db.get_data_dir()
    db_path = data_dir / f"{database}.duckdb"
    conn = None

    # Ordinary autocommit writes can checkpoint too; retain only interruption.
    checkpoint_sql = _sql_requests_checkpoint(sql)
    try:
        # This endpoint can run while the public pool is open. Use the same
        # DuckDB connection config as the pool so concurrent connections to
        # ___leagues.duckdb are compatible.
        conn = db.connect_database(db_path, data_dir=data_dir)
        conn.execute("CREATE SCHEMA IF NOT EXISTS public")
        result = _execute_script_with_timeout(
            conn,
            sql,
            DUCKDB_CHECKPOINT_TIMEOUT_SECONDS if checkpoint_sql else ADMIN_QUERY_TIMEOUT,
        )
        return result
    finally:
        if conn is not None:
            conn.close()


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "state": _state["status"],
        "databases": db.get_metadata(),
    }


@app.get("/ready")
async def ready():
    # ___ops replacement is snapshot-based: the old read snapshot remains online while the new
    # file is built. Keep Fly routing traffic during that bounded handoff instead of advertising a
    # machine outage for every research publish.
    storage = _storage_telemetry()
    if (
        _state["status"] not in {"serving", "ops_snapshotting"}
        or not storage["storage_health"]["healthy"]
    ):
        payload = {
            "status": _state["status"],
            "ready": False,
            "accepting_queries": False,
            "recovery_error": _state.get("recovery_error"),
            "role": os.environ.get("FLY_ROLE", "primary"),
            "active_queries": db.get_active_count(),
            "ops_writes": _ops_write_count,
            "delta_publishes": _delta_publish_inflight,
            "delta_publish_capacity": MAX_INFLIGHT_DELTA_PUBLISHES,
            "pool_size": db.POOL_SIZE,
            **storage,
        }
        return Response(
            content=json.dumps(payload),
            media_type="application/json",
            status_code=503,
            headers={"Retry-After": "2"},
        )
    meta = db.get_metadata()
    return {
        "status": _state["status"],
        "ready": True,
        "accepting_queries": True,
        "role": os.environ.get("FLY_ROLE", "primary"),
        "active_queries": db.get_active_count(),
        "ops_writes": _ops_write_count,
        "delta_publishes": _delta_publish_inflight,
        "delta_publish_capacity": MAX_INFLIGHT_DELTA_PUBLISHES,
        "pool_size": db.POOL_SIZE,
        "league_file_hash": meta.get("___leagues", {}).get("file_hash", "unknown"),
        "databases": meta,
        **storage,
    }


@app.get("/internal/server-state")
async def server_state():
    meta = db.get_metadata()
    storage = _storage_telemetry()
    try:
        memory_info = await asyncio.wait_for(asyncio.to_thread(_get_duckdb_memory_info), timeout=0.5)
    except TimeoutError:
        memory_info = {"error": "pool busy"}
    return {
        "machine_id": os.environ.get("FLY_MACHINE_ID", "unknown"),
        "role": os.environ.get("FLY_ROLE", "primary"),
        "state": _state["status"],
        "active_queries": db.get_active_count(),
        "query_capacity": MAX_CONCURRENT_QUERIES,
        "query_queue_timeout_seconds": QUERY_QUEUE_TIMEOUT_SECONDS,
        "query_ops_write_wait_seconds": QUERY_OPS_WRITE_WAIT_SECONDS,
        "pool_size": db.POOL_SIZE,
        "ops_writes": _ops_write_count,
        "delta_publishes": _delta_publish_inflight,
        "delta_publish_capacity": MAX_INFLIGHT_DELTA_PUBLISHES,
        "delta_admission_timeout_seconds": DELTA_ADMISSION_TIMEOUT_SECONDS,
        "delta_busy_retry_after_seconds": DELTA_BUSY_RETRY_AFTER_SECONDS,
        "active_delta_publishes": _active_delta_publish_snapshot(),
        "derived_recovery": _derived_recovery_snapshot(),
        "league_file_hash": meta.get("___leagues", {}).get("file_hash", "unknown"),
        "databases": meta,
        "duckdb_memory": memory_info,
        "duckdb_config": db.get_runtime_config(),
        **storage,
    }


# Full database replacement is admin-only and currently needs to accommodate
# the verified wide NFL Ops snapshot. Keep the ceiling bounded (the smaller
# delta lane has its own independent limit), but leave enough headroom for an
# artifact that has outgrown the legacy 5 GiB cap.
MAX_UPLOAD_BYTES = int(os.environ.get("MAX_FULL_DATABASE_UPLOAD_BYTES", str(8 * 1024 * 1024 * 1024)))
MAX_CANONICAL_TABLE_REPLACEMENT_BYTES = int(
    os.environ.get("MAX_CANONICAL_TABLE_REPLACEMENT_BYTES", str(3 * 1024 * 1024 * 1024))
)
_FILE_PARAM = File(...)

_CANONICAL_TABLE_REPLACEMENTS = {
    ("___leagues", "league_settings"): ("db_name", "year"),
    ("___leagues", "homepage_manager_rankings"): ("db_name", "franchise_id"),
    ("___leagues", "matchup_h2h_career"): (
        "db_name",
        "franchise_id",
        "opponent_franchise_id",
    ),
    ("___leagues", "player_fantasy_season"): ("db_name", "NFL_player_id", "year"),
    ("___leagues", "player_fantasy_season_all"): ("db_name", "NFL_player_id", "year"),
    ("___leagues", "standings_by_year"): ("db_name", "franchise_id", "year"),
}

_MATCHUP_SEASON_REPAIR_CONFIRMATION = "rebuild-matchup-season-from-matchup"


def _quote_identifier(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def _checkpoint_result(conn) -> tuple[bool, str | None]:
    """Checkpoint without turning a committed write into an ambiguous failure."""
    try:
        conn.execute("CHECKPOINT")
    except Exception as exc:
        return False, str(exc)
    return True, None


def _scoped_recovery_checkpoint_result(conn) -> tuple[bool, str | None]:
    """Respect the server's temporary WAL-only mode for a scoped repair."""
    if DUCKDB_CHECKPOINT_WAL_MB <= 0:
        return False, "checkpoint deferred while WAL checkpointing is disabled"
    return _checkpoint_result(conn)


def _replace_canonical_table(
    database_path: Path,
    incoming_path: Path,
    *,
    database_name: str,
    table_name: str,
    expected_rows: int,
    recovery_since: str | None = None,
    expected_overlay_leagues: int | None = None,
    expected_overlay_rows: int | None = None,
) -> dict[str, Any]:
    """Atomically replace one explicitly allowlisted canonical table.

    This is a storage-recovery primitive, not an import path.  The uploaded
    bundle must contain exactly the target table with the live table's exact
    column names/types.  The live DDL is reused so constraints and indexes are
    preserved across the transactional rename.
    """
    key_columns = _CANONICAL_TABLE_REPLACEMENTS.get((database_name, table_name))
    if key_columns is None:
        raise ValueError("canonical table replacement target is not allowlisted")
    if expected_rows <= 0:
        raise ValueError("x-expected-rows must be a positive integer")

    conn = None
    attached = False
    replacement_name = f"__recovered_{table_name}_{time.time_ns()}"
    replaced_name = f"__replaced_{table_name}_{time.time_ns()}"
    target_ref = f"public.{_quote_identifier(table_name)}"
    replacement_ref = f"public.{_quote_identifier(replacement_name)}"
    replaced_ref = f"public.{_quote_identifier(replaced_name)}"
    incoming_ref = f"_incoming.public.{_quote_identifier(table_name)}"

    try:
        # The HTTP handler drains and closes the public pool before invoking
        # this exclusive storage-recovery primitive. Open the sole writer
        # directly; acquiring from the intentionally empty pool can never work.
        conn = db.connect_database(
            database_path,
            data_dir=db.get_data_dir(),
            threads=WRITE_DUCKDB_THREADS,
        )
        conn.execute(f"ATTACH '{incoming_path.as_posix()}' AS _incoming (READ_ONLY)")
        attached = True

        incoming_tables = conn.execute(
            "SELECT schema, name FROM (SHOW ALL TABLES) "
            "WHERE database = '_incoming' ORDER BY schema, name"
        ).fetchall()
        if incoming_tables != [("public", table_name)]:
            raise ValueError(
                "replacement bundle must contain exactly one public table named "
                f"{table_name}; found {incoming_tables!r}"
            )

        target_row = conn.execute(
            "SELECT sql FROM duckdb_tables() "
            "WHERE database_name = ? AND schema_name = 'public' AND table_name = ?",
            [database_name, table_name],
        ).fetchone()
        if not target_row or not target_row[0]:
            raise ValueError(f"target table public.{table_name} does not exist")
        target_ddl = str(target_row[0])

        target_schema = [(row[0], str(row[1]).upper()) for row in conn.execute(f"DESCRIBE {target_ref}").fetchall()]
        incoming_schema = [
            (row[0], str(row[1]).upper()) for row in conn.execute(f"DESCRIBE {incoming_ref}").fetchall()
        ]
        if incoming_schema != target_schema:
            raise ValueError(
                "replacement table schema does not exactly match the live canonical schema"
            )

        incoming_rows = int(conn.execute(f"SELECT COUNT(*) FROM {incoming_ref}").fetchone()[0])
        if recovery_since is None and incoming_rows != expected_rows:
            raise ValueError(
                f"replacement row count {incoming_rows} does not match expected {expected_rows}"
            )

        keys = ", ".join(_quote_identifier(column) for column in key_columns)
        null_predicate = " OR ".join(
            f"{_quote_identifier(column)} IS NULL" for column in key_columns
        )
        null_keys = int(
            conn.execute(f"SELECT COUNT(*) FROM {incoming_ref} WHERE {null_predicate}").fetchone()[0]
        )
        duplicate_keys = int(
            conn.execute(
                f"SELECT COUNT(*) FROM (SELECT {keys}, COUNT(*) AS n FROM {incoming_ref} "
                f"GROUP BY {keys} HAVING COUNT(*) <> 1)"
            ).fetchone()[0]
        )
        if null_keys or duplicate_keys:
            raise ValueError(
                "replacement table has invalid canonical keys: "
                f"null={null_keys}, duplicate={duplicate_keys}"
            )

        replacement_ddl = re.sub(
            rf"(?i)^CREATE TABLE\s+(?:\"?public\"?\.)?\"?{re.escape(table_name)}\"?",
            f"CREATE TABLE public.{_quote_identifier(replacement_name)}",
            target_ddl,
            count=1,
        )
        if replacement_ddl == target_ddl:
            raise ValueError("could not derive replacement DDL from the live canonical table")

        conn.execute(replacement_ddl)
        conn.execute(f"INSERT INTO {replacement_ref} BY NAME SELECT * FROM {incoming_ref}")

        overlay_names: list[str] = []
        overlay_rows = 0
        ops_attached = False
        if recovery_since is not None:
            try:
                conn.execute("SELECT CAST(? AS TIMESTAMP)", [recovery_since]).fetchone()
            except Exception as exc:
                raise ValueError("x-recovery-since must be an ISO timestamp") from exc

            context_table = conn.execute(
                "SELECT 1 FROM duckdb_tables() "
                "WHERE database_name = ? AND schema_name = 'public' "
                "AND table_name = 'league_context'",
                [database_name],
            ).fetchone()
            if not context_table:
                raise ValueError("live database has no public.league_context recovery ledger")
            names = {
                str(row[0])
                for row in conn.execute(
                    "SELECT DISTINCT db_name FROM public.league_context "
                    "WHERE updated_at >= CAST(? AS TIMESTAMP) AND db_name IS NOT NULL",
                    [recovery_since],
                ).fetchall()
            }

            ops_path = db.get_data_dir() / "___ops.duckdb"
            if ops_path.exists():
                conn.execute(f"ATTACH '{ops_path.as_posix()}' AS _ops_recovery (READ_ONLY)")
                ops_attached = True
                dispatch_table = conn.execute(
                    "SELECT 1 FROM duckdb_tables() "
                    "WHERE database_name = '_ops_recovery' AND schema_name = 'accounts' "
                    "AND table_name = 'league_update_dispatches'"
                ).fetchone()
                if dispatch_table:
                    names.update(
                        str(row[0])
                        for row in conn.execute(
                            "SELECT DISTINCT database_name "
                            "FROM _ops_recovery.accounts.league_update_dispatches "
                            "WHERE updated_at >= CAST(? AS TIMESTAMP) "
                            "AND database_name IS NOT NULL",
                            [recovery_since],
                        ).fetchall()
                    )

            overlay_names = sorted(name for name in names if name)
            if expected_overlay_leagues is None or expected_overlay_rows is None:
                raise ValueError(
                    "recovery overlay requires expected league and row counts"
                )
            if len(overlay_names) != expected_overlay_leagues:
                raise ValueError(
                    "recovery overlay league count does not match expectation: "
                    f"actual={len(overlay_names)}, expected={expected_overlay_leagues}"
                )

            for db_name in overlay_names:
                conn.execute(
                    f"DELETE FROM {replacement_ref} WHERE db_name = ?",
                    [db_name],
                )
                current_rows = int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM {target_ref} WHERE db_name = ?",
                        [db_name],
                    ).fetchone()[0]
                )
                conn.execute(
                    f"INSERT INTO {replacement_ref} BY NAME "
                    f"SELECT * FROM {target_ref} WHERE db_name = ?",
                    [db_name],
                )
                overlay_rows += current_rows
            if overlay_rows != expected_overlay_rows:
                raise ValueError(
                    "recovery overlay row count does not match expectation: "
                    f"actual={overlay_rows}, expected={expected_overlay_rows}"
                )
            if ops_attached:
                conn.execute("DETACH _ops_recovery")
                ops_attached = False

        staged_rows = int(conn.execute(f"SELECT COUNT(*) FROM {replacement_ref}").fetchone()[0])
        if staged_rows != expected_rows:
            raise ValueError(
                f"staged replacement row count {staged_rows} does not match expected {expected_rows}"
            )

        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                f"ALTER TABLE {target_ref} RENAME TO {_quote_identifier(replaced_name)}"
            )
            conn.execute(
                f"ALTER TABLE {replacement_ref} RENAME TO {_quote_identifier(table_name)}"
            )
            conn.execute(f"DROP TABLE {replaced_ref}")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

        final_rows = int(conn.execute(f"SELECT COUNT(*) FROM {target_ref}").fetchone()[0])
        final_distinct = int(
            conn.execute(
                f"SELECT COUNT(*) FROM (SELECT {keys} FROM {target_ref} GROUP BY {keys})"
            ).fetchone()[0]
        )
        if final_rows != expected_rows or final_distinct != expected_rows:
            raise RuntimeError(
                "post-replacement validation failed: "
                f"rows={final_rows}, distinct_keys={final_distinct}, expected={expected_rows}"
            )
        checkpointed, checkpoint_error = _checkpoint_result(conn)
        return {
            "status": "replaced",
            "database": database_name,
            "table": table_name,
            "rows": final_rows,
            "distinct_keys": final_distinct,
            "snapshot_rows": incoming_rows,
            "overlay_leagues": len(overlay_names),
            "overlay_rows": overlay_rows,
            "checkpointed": checkpointed,
            "checkpoint_error": checkpoint_error,
        }
    finally:
        if conn is not None:
            with suppress(Exception):
                if attached:
                    conn.execute("DETACH _incoming")
            with suppress(Exception):
                conn.execute(f"DROP TABLE IF EXISTS {replacement_ref}")
            conn.close()


def _rebuild_league_derived_from_sources(
    database_path: Path,
    *,
    db_name: str,
    run_id: str,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Rebuild one league's canonical derived outputs from persisted source facts.

    This is an admin recovery primitive for a damaged derived table, not an
    alternate import path. It calls the same complete-chain aggregators used by
    fleet publication and never fetches provider data or rewrites source facts.
    ``run_id`` is persisted in the normal generation ledger so a retry after an
    ambiguous HTTP response is idempotent while that generation is still latest.
    After an intervening publication, the same run_id rebuilds the current facts.
    """
    if not _DB_NAME_PATTERN.fullmatch(db_name):
        raise ValueError("invalid league database name")
    if not run_id or len(run_id) > 200:
        raise ValueError("run_id is required and must be at most 200 characters")

    rebuild_timeout = (
        DERIVED_REBUILD_TIMEOUT_SECONDS
        if timeout_seconds is None
        else float(timeout_seconds)
    )
    deadline = time.monotonic() + rebuild_timeout
    raw_conn = db.connect_database(
        database_path,
        data_dir=db.get_data_dir(),
        threads=WRITE_DUCKDB_THREADS,
    )
    committed = False
    commit_started = False
    ops_attached = False
    completed_stages = 0
    expired = threading.Event()

    def interrupt_deadline():
        expired.set()
        try:
            raw_conn.interrupt()
        except Exception:
            logger.exception("Failed to interrupt derived rebuild for %s", db_name)

    timer = threading.Timer(max(0.0, deadline - time.monotonic()), interrupt_deadline)
    timer.daemon = True
    timer.start()

    def stop_timer():
        timer.cancel()
        timer.join()  # No late interrupt may race rollback, detach, or close.

    def remaining_budget():
        remaining = deadline - time.monotonic()
        if expired.is_set() or remaining <= 0:
            raise TimeoutError(f"Derived rebuild exceeded {rebuild_timeout:g}s SQL deadline")
        return remaining

    def execute_step(step_conn, sql, params=None, *, step=""):
        budget = min(MERGE_STEP_TIMEOUT_SECONDS, remaining_budget())
        try:
            return _interrupting_execute(step_conn, sql, params, step=step, timeout_seconds=budget)
        except TimeoutError:
            expired.set()  # Shared helpers must not swallow a timeout and then commit.
            raise

    conn = fleet_merge._AggregationConnection(raw_conn, execute_step)

    def run_stage(stage: str, operation):
        nonlocal completed_stages
        started = time.monotonic()
        _update_derived_recovery_progress(
            {
                "stage": "reaggregating",
                "completed": completed_stages,
                "total": 6,
                "current_db_name": db_name,
                "current_table": stage,
            }
        )
        logger.info(
            "league_derived_rebuild league=%s stage=%s status=started",
            db_name,
            stage,
        )
        try:
            remaining_budget()
            result = operation()
            remaining_budget()
        except TimeoutError:
            raise
        except Exception as exc:
            remaining_budget()
            logger.exception(
                "league_derived_rebuild league=%s stage=%s status=failed elapsed_seconds=%.3f",
                db_name,
                stage,
                time.monotonic() - started,
            )
            raise RuntimeError(
                f"{stage} failed: {type(exc).__name__}: {exc}"
            ) from exc
        completed_stages += 1
        logger.info(
            "league_derived_rebuild league=%s stage=%s status=completed elapsed_seconds=%.3f",
            db_name,
            stage,
            time.monotonic() - started,
        )
        return result

    try:
        fleet_merge.ensure_generation_tables(conn)
        prior = conn.execute(
            "SELECT generation, lane, run_id FROM merge_admin.league_publish_generations "
            "WHERE db_name = ?",
            [db_name],
        ).fetchone()
        if prior and str(prior[1] or "") == "derived_recovery" and str(prior[2] or "") == run_id:
            return {
                "status": "ALREADY_COMMITTED",
                "db_name": db_name,
                "generation": int(prior[0]),
                "run_id": run_id,
                "checkpointed": False,
            }

        if fleet_merge.fleet_publish_locked(conn):
            raise DeltaConflictError("Fleet publish window is locked; retry derived rebuild later")
        # Reuse the pool's permanent, idempotent NFL attachment (also supports
        # direct/offline helper calls). OPS is reference-counted across readers.
        db._attach_ops_nfl(conn)
        _acquire_ops_attachment(conn)
        ops_attached = True

        from multi_league.transformations.aggregation.aggregate_standings import (
            aggregate_standings,
        )
        from multi_league.transformations.aggregation.aggregation_utils import (
            aggregate_career_rollups,
            aggregate_complete_chain_season_rollups,
            aggregate_homepage_rollups,
        )

        source_counts = run_stage(
            "source_validation",
            lambda: {
                table: int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM public.{_quote_identifier(table)} WHERE db_name = ?",
                        [db_name],
                    ).fetchone()[0]
                )
                for table in ("matchup", "player_fantasy", "league_settings")
            },
        )
        if any(source_counts[table] <= 0 for table in source_counts):
            raise ValueError(
                f"cannot rebuild {db_name}: required persisted source facts are missing {source_counts}"
            )
        years = [
            int(row[0])
            for row in conn.execute(
                "SELECT DISTINCT TRY_CAST(year AS INTEGER) FROM public.matchup "
                "WHERE db_name = ? AND TRY_CAST(year AS INTEGER) IS NOT NULL ORDER BY 1",
                [db_name],
            ).fetchall()
        ]
        if not years:
            raise ValueError(f"cannot rebuild {db_name}: matchup history has no seasons")

        conn.execute("BEGIN TRANSACTION")
        try:
            season_rollups = run_stage(
                "season_rollups",
                lambda: aggregate_complete_chain_season_rollups(conn, db_name),
            )
            career_rollups = run_stage(
                "career_rollups",
                lambda: aggregate_career_rollups(conn, db_name),
            )
            run_stage(
                "standings_by_year",
                lambda: aggregate_standings(conn, db_name, years),
            )
            homepage_rollups = run_stage(
                "homepage_rollups",
                lambda: aggregate_homepage_rollups(conn, db_name),
            )
            target_counts = run_stage(
                "target_validation",
                lambda: {
                    table: int(
                        conn.execute(
                            f"SELECT COUNT(*) FROM public.{_quote_identifier(table)} WHERE db_name = ?",
                            [db_name],
                        ).fetchone()[0]
                    )
                    for table in (
                        "homepage_manager_rankings",
                        "matchup_h2h_career",
                        "player_fantasy_season",
                        "player_fantasy_season_all",
                        "standings_by_year",
                    )
                },
            )
            empty_targets = sorted(table for table, count in target_counts.items() if count <= 0)
            if empty_targets:
                raise RuntimeError(
                    f"derived recovery produced empty required tables for {db_name}: {empty_targets}"
                )
            fleet_merge.bump_generations(
                conn,
                [db_name],
                lane="derived_recovery",
                run_id=run_id,
            )
            generation = fleet_merge.current_generations(conn, [db_name])[db_name]
            commit_started = True
            conn.execute("COMMIT")
            committed = True
        except Exception:
            stop_timer()
            try:
                raw_conn.execute("ROLLBACK")
            except Exception:
                logger.exception("Derived rebuild rollback failed for %s", db_name)
            if commit_started:
                # COMMIT may have durably finished before an interrupt surfaces
                # (including during automatic checkpointing). Read the existing
                # receipt only AFTER rollback so uncommitted rows cannot qualify.
                try:
                    witness = db.connect_database(database_path, data_dir=db.get_data_dir())
                    try:
                        receipt = _interrupting_execute(
                            witness,
                            "SELECT generation, lane, run_id FROM merge_admin.league_publish_generations "
                            "WHERE db_name = ?",
                            [db_name], step="reconcile derived rebuild commit", timeout_seconds=2.0,
                        ).fetchone()
                        committed = receipt == (generation, "derived_recovery", run_id)
                    finally:
                        witness.close()
                except Exception:
                    logger.exception("Could not reconcile derived rebuild commit for %s", db_name)
            if not committed:
                raise

        # The publication is already committed. Return an explicit durable
        # state instead of converting a post-commit maintenance failure into
        # an ambiguous HTTP 500 that callers might blindly retry.
        return {
            "status": "COMMITTED",
            "db_name": db_name,
            "run_id": run_id,
            "generation": generation,
            "checkpointed": False,
            "checkpoint_error": "checkpoint deferred for online derived rebuild; committed to WAL",
            "source_counts": source_counts,
            "target_counts": target_counts,
            "season_rollups": season_rollups,
            "career_rollups": career_rollups,
            "homepage_rollups": homepage_rollups,
        }
    except Exception:
        if committed:
            logger.exception("Post-commit derived recovery failure for %s", db_name)
        raise
    finally:
        stop_timer()
        try:
            if ops_attached:
                _release_ops_attachment(raw_conn)
        except Exception:
            logger.exception("Derived rebuild OPS cleanup failed for %s (committed=%s)", db_name, committed)
        finally:
            try:
                raw_conn.close()
            except Exception:
                logger.exception("Derived rebuild connection cleanup failed for %s (committed=%s)", db_name, committed)


def _rename_league_server_side(
    *,
    data_dir: Path,
    source_db: str,
    target_db: str,
    display_name: str,
    operation_id: str,
) -> dict[str, Any]:
    """Resume the two existing rename transactions without closing public reads.

    OPS completion is not evidence of physical completion. Each phase keeps
    its existing permanent operation receipt; a retry finishes the other phase.
    """
    from multi_league.core.delta_publish import canonical_table_registry
    from multi_league.core.league_rename import (
        consolidate_canonical_league,
        retarget_league_control_plane,
        validate_control_plane_rename,
    )

    leagues_path = data_dir / "___leagues.duckdb"
    ops_path = data_dir / "___ops.duckdb"
    if not leagues_path.exists() or not ops_path.exists():
        raise ValueError("league rename requires both ___leagues and ___ops databases")

    deadline = time.monotonic() + RENAME_TIMEOUT_SECONDS
    kwargs = dict(source_db=source_db, target_db=target_db,
                  display_name=display_name, operation_id=operation_id)

    def remaining():
        budget = deadline - time.monotonic()
        if budget <= 0:
            raise TimeoutError(f"League rename exceeded {RENAME_TIMEOUT_SECONDS:g}s SQL deadline")
        return budget

    def execute_step(conn, sql, params=None, *, step="rename validation"):
        return _interrupting_execute(conn, sql, params, step=step,
                                     timeout_seconds=min(MERGE_STEP_TIMEOUT_SECONDS, remaining()))

    def run_phase(raw, path, operation, *, control=False):
        commit_started = False
        expired = threading.Event()

        def interrupt():
            expired.set()
            raw.interrupt()

        timer = threading.Timer(remaining(), interrupt)
        timer.daemon = True
        timer.start()

        def stop_timer():
            timer.cancel()
            timer.join()  # No late interrupt may race rollback or receipt reconciliation.

        def execute(conn, sql, params=None, *, step=""):
            nonlocal commit_started
            statement = sql.strip().upper()
            if statement == "ROLLBACK":
                stop_timer()
                return _interrupting_execute(conn, sql, step="rename rollback", timeout_seconds=2)
            if expired.is_set():
                raise TimeoutError("League rename exceeded its SQL deadline")
            remaining()
            if statement == "COMMIT":
                commit_started = True
            return execute_step(conn, sql, params, step="rename control" if control else "rename data")

        try:
            timed_conn = fleet_merge._AggregationConnection(raw, execute)
            if not control and fleet_merge.fleet_publish_locked(timed_conn):
                raise DeltaConflictError("Fleet publish window is locked; retry league rename later")
            return operation(timed_conn)
        except Exception:
            stop_timer()
            with suppress(Exception):
                _interrupting_execute(raw, "ROLLBACK", step="rename rollback", timeout_seconds=2)
            if commit_started:
                # The core's COMMIT (or its subsequent Python/ROLLBACK) can
                # raise after durability. An independent transaction, never
                # this writer's uncommitted receipt, establishes completion.
                witness = None
                try:
                    witness = db.connect_database(path, data_dir=data_dir)
                    schema = "accounts" if control else "merge_admin"
                    result_column = "status" if control else "result_json"
                    receipt = _interrupting_execute(
                        witness,
                        f"SELECT {result_column} FROM {schema}.league_rename_operations "
                        "WHERE operation_id=? AND source_db=? AND target_db=? AND status=?",
                        [operation_id, source_db, target_db, "COMMITTED" if control else "CONSOLIDATED"],
                        step="rename durable receipt", timeout_seconds=2,
                    ).fetchone()
                    if receipt:
                        return {"status": "COMMITTED", **kwargs} if control else json.loads(receipt[0])
                except Exception:
                    logger.exception("Unable to reconcile rename receipt for %s", operation_id)
                finally:
                    if witness is not None:
                        with suppress(Exception):
                            witness.close()
            if expired.is_set():
                raise TimeoutError("League rename exceeded its SQL deadline") from None
            raise
        finally:
            stop_timer()

    # Use the existing OPS read gate. No RW handle, DDL, credential value read,
    # or inventory reconciliation is needed for an exact completed OPS phase.
    if not db._ops_lock.acquire(timeout=remaining()):
        raise TimeoutError("OPS validation lock exceeded the rename deadline")
    ops_conn = None
    control_done = False
    try:
        ops_conn = db.connect_database(ops_path, read_only=True, data_dir=data_dir)
        validation = fleet_merge._AggregationConnection(ops_conn, execute_step)
        validate_control_plane_rename(validation, source_db=source_db, target_db=target_db)
        receipt_exists = validation.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_catalog=current_database() "
            "AND table_schema='accounts' AND table_name='league_rename_operations'"
        ).fetchone()[0]
        if receipt_exists:
            prior = validation.execute(
                "SELECT source_db, target_db, status FROM accounts.league_rename_operations WHERE operation_id=?",
                [operation_id],
            ).fetchone()
            if prior and tuple(prior[:2]) != (source_db, target_db):
                raise ValueError("operation_id already belongs to a different rename")
            if prior and prior[2] == "COMMITTED":
                credentials_exist = validation.execute(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_catalog=current_database() "
                    "AND table_schema='main' AND table_name='league_credentials'"
                ).fetchone()[0]
                control_done = bool(credentials_exist and validation.execute(
                    "SELECT 1 FROM main.league_credentials WHERE database_name=? LIMIT 1", [target_db]
                ).fetchone())
                # Credential-free leagues retain the core's normal retry path.
    finally:
        try:
            if ops_conn is not None:
                ops_conn.close()
        finally:
            db._ops_lock.release()

    remaining()
    leagues_conn = db.connect_database(leagues_path, data_dir=data_dir, threads=WRITE_DUCKDB_THREADS)
    try:
        data_result = run_phase(
            leagues_conn, leagues_path,
            lambda conn: consolidate_canonical_league(conn, **kwargs, registry=canonical_table_registry()),
        )
    finally:
        try:
            leagues_conn.close()
        except Exception:
            logger.exception("Failed closing rename data writer for %s", operation_id)

    if control_done:
        control_result = {"status": "ALREADY_COMMITTED"}
    else:
        control_result = _execute_ops_query_rw_serialized(
            "", deadline=deadline,
            operation=lambda raw: run_phase(
                raw, ops_path, lambda conn: retarget_league_control_plane(conn, **kwargs), control=True),
        )

    return {
        "status": "COMMITTED",
        "operation_id": operation_id,
        "source_db": source_db,
        "target_db": target_db,
        "target_years": data_result.get("target_years", []),
        "data_status": data_result.get("status"),
        "control_status": control_result.get("status"),
        "recovery_error": control_result.get("recovery_error"),
        "data_checkpointed": False,
        "data_checkpoint_error": None,
        "ops_checkpointed": False,
        "ops_checkpoint_error": None,
    }


def _reaggregate_damaged_derived_from_sources(
    database_path: Path,
    *,
    mode: str,
    db_name: str | None = None,
) -> dict[str, Any]:
    """Rebuild only the five damaged aggregate tables from persisted facts."""
    from fly_reaggregate_derived import (
        _attach_if_present,
        clear_recovery_targets,
        discover_leagues,
        drop_complete_quarantine,
        quarantine_corrupt_targets,
        reaggregate_one_league,
        reaggregate_parallel,
        validate_targets,
    )
    from multi_league.core.aggregate_ddl import AGGREGATE_TABLE_SPECS

    data_dir = db.get_data_dir()
    ops_nfl_path = data_dir / "___ops_nfl.duckdb"
    ops_path = data_dir / "___ops.duckdb"
    if mode == "scoped_rebuild":
        if not db_name or not _DB_NAME_PATTERN.fullmatch(db_name):
            raise ValueError("scoped_rebuild requires a valid db_name")
        conn = db.acquire_connection(timeout=10.0)
        started = time.monotonic()
        attached_ops = False
        try:
            _attach_if_present(conn, ops_nfl_path, "___ops_nfl")
            if ops_path.is_file():
                _acquire_ops_attachment(conn)
                attached_ops = True
            conn.execute("BEGIN TRANSACTION")
            try:
                target_counts = reaggregate_one_league(
                    conn,
                    db_name,
                    progress_callback=_update_derived_recovery_progress,
                )
                for table, row_count in target_counts.items():
                    if row_count <= 0:
                        raise RuntimeError(
                            f"{table} is empty after scoped reaggregation for {db_name}"
                        )
                    keys = ("db_name", *AGGREGATE_TABLE_SPECS[table].primary_key)
                    key_sql = ", ".join(_quote_identifier(key) for key in keys)
                    distinct_keys = int(
                        conn.execute(
                            f"SELECT COUNT(*) FROM (SELECT {key_sql} "
                            f"FROM public.{_quote_identifier(table)} WHERE db_name = ? "
                            f"GROUP BY {key_sql})",
                            [db_name],
                        ).fetchone()[0]
                    )
                    if distinct_keys != row_count:
                        raise RuntimeError(
                            f"{table} has duplicate scoped keys for {db_name}: "
                            f"rows={row_count}, distinct={distinct_keys}"
                        )
                fleet_merge.ensure_generation_tables(conn)
                fleet_merge.bump_generations(
                    conn, [db_name], lane="derived-recovery", run_id="scoped-rebuild"
                )
                generation = fleet_merge.current_generations(conn, [db_name])[db_name]
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        finally:
            if attached_ops:
                _release_ops_attachment(conn)
            db.release_connection(conn)
        elapsed_seconds = round(time.monotonic() - started, 3)
        _update_derived_recovery_progress(
            {
                "stage": "complete",
                "completed": 1,
                "total": 1,
                "current_db_name": None,
                "current_table": None,
            }
        )
        return {
            "status": "COMMITTED",
            "mode": mode,
            "db_name": db_name,
            "leagues": 1,
            "targets": list(_DAMAGED_DERIVED_TARGETS),
            "target_counts": target_counts,
            "generation": generation,
            "elapsed_seconds": elapsed_seconds,
            "checkpointed": False,
        }

    conn = db.connect_database(
        database_path,
        data_dir=db.get_data_dir(),
        threads=WRITE_DUCKDB_THREADS,
    )
    try:
        _attach_if_present(conn, ops_nfl_path, "___ops_nfl")
        _attach_if_present(conn, ops_path, "___ops")
        quarantined: dict[str, str] = {}
        if mode == "quarantine_and_rebuild":
            quarantined = quarantine_corrupt_targets(conn)
        elif mode != "resume_rebuild":
            raise ValueError("mode must be quarantine_and_rebuild or resume_rebuild")
        dropped_quarantine = (
            drop_complete_quarantine(conn) if mode == "resume_rebuild" else []
        )
        clear_recovery_targets(conn)
        leagues = discover_leagues(conn)
    finally:
        conn.close()

    result = reaggregate_parallel(
        database_path,
        db_names=leagues,
        ops_path=ops_path,
        ops_nfl_path=ops_nfl_path,
        max_workers=min(4, WRITE_DUCKDB_THREADS),
        progress_callback=_update_derived_recovery_progress,
    )
    _update_derived_recovery_progress(
        {"stage": "validating", "completed": len(leagues), "total": len(leagues), "current_db_name": None}
    )
    verify_conn = db.connect_database(
        database_path,
        data_dir=db.get_data_dir(),
        threads=WRITE_DUCKDB_THREADS,
    )
    try:
        targets = validate_targets(verify_conn)
        verify_conn.execute("CHECKPOINT")
    finally:
        verify_conn.close()
    _update_derived_recovery_progress(
        {"stage": "complete", "completed": len(leagues), "total": len(leagues), "current_db_name": None}
    )
    result.update(
        {
            "status": "COMMITTED",
            "mode": mode,
            "quarantined": quarantined,
            "dropped_quarantine": dropped_quarantine,
            "targets": list(_DAMAGED_DERIVED_TARGETS),
            "target_receipts": targets,
        }
    )
    return result


class DeltaValidationError(ValueError):
    """Client-supplied delta bundle is invalid and must not be retried as-is."""


class DeltaConflictError(RuntimeError):
    """Delta bundle conflicts with committed server state."""


def _qident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _sql_literal(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sha256_json(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _delta_state_ref() -> str:
    return f"{_qident(_MERGE_STATE_SCHEMA)}.{_qident(_DELTA_STATE_TABLE)}"


def _ensure_delta_state_table(conn) -> None:
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {_qident(_MERGE_STATE_SCHEMA)}")
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {_delta_state_ref()} (
            db_name VARCHAR,
            bundle_id VARCHAR,
            bundle_hash VARCHAR,
            import_run_id VARCHAR,
            publish_sequence BIGINT,
            status VARCHAR,
            received_at TIMESTAMP,
            updated_at TIMESTAMP,
            committed_at TIMESTAMP,
            import_mode VARCHAR,
            platform VARCHAR,
            manifest_json VARCHAR,
            result_json VARCHAR,
            error_type VARCHAR,
            error_message VARCHAR
        )
        """
    )


def _delta_state_row(conn, db_name: str, bundle_id: str) -> dict | None:
    row = conn.execute(
        f"""
        SELECT
            db_name,
            bundle_id,
            bundle_hash,
            import_run_id,
            publish_sequence,
            status,
            CAST(received_at AS VARCHAR) AS received_at,
            CAST(updated_at AS VARCHAR) AS updated_at,
            CAST(committed_at AS VARCHAR) AS committed_at,
            import_mode,
            platform,
            result_json,
            error_type,
            error_message
        FROM {_delta_state_ref()}
        WHERE db_name = ? AND bundle_id = ?
        ORDER BY updated_at DESC
        LIMIT 1
        """,
        [db_name, bundle_id],
    ).fetchone()
    if row is None:
        return None
    columns = [
        "db_name",
        "bundle_id",
        "bundle_hash",
        "import_run_id",
        "publish_sequence",
        "status",
        "received_at",
        "updated_at",
        "committed_at",
        "import_mode",
        "platform",
        "result_json",
        "error_type",
        "error_message",
    ]
    payload = dict(zip(columns, row))
    if payload.get("result_json"):
        try:
            payload["result"] = json.loads(payload["result_json"])
        except Exception:
            pass
    payload.pop("result_json", None)
    return payload


def _delta_upsert_state(
    conn,
    manifest: dict,
    status: str,
    *,
    result: dict | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
) -> None:
    if status in {"FAILED_MERGE", "CONFLICT"}:
        # COMMIT can succeed before its automatic checkpoint reports an error.
        # Keep its atomic receipt so the existing retry/status path can reconcile
        # publication instead of overwriting success with a later failure.
        existing = _delta_state_row(conn, manifest["db_name"], manifest["bundle_id"])
        if existing is not None and existing.get("status") == "COMMITTED":
            logger.warning("Preserving committed receipt after %s for %s", status, manifest["db_name"])
            return
    conn.execute(
        f"DELETE FROM {_delta_state_ref()} WHERE db_name = ? AND bundle_id = ?",
        [manifest["db_name"], manifest["bundle_id"]],
    )
    conn.execute(
        f"""
        INSERT INTO {_delta_state_ref()} (
            db_name,
            bundle_id,
            bundle_hash,
            import_run_id,
            publish_sequence,
            status,
            received_at,
            updated_at,
            committed_at,
            import_mode,
            platform,
            manifest_json,
            result_json,
            error_type,
            error_message
        )
        VALUES (
            ?, ?, ?, ?, ?, ?,
            current_timestamp,
            current_timestamp,
            CASE WHEN ? = 'COMMITTED' THEN current_timestamp ELSE NULL END,
            ?, ?, ?, ?, ?, ?
        )
        """,
        [
            manifest["db_name"],
            manifest["bundle_id"],
            manifest["bundle_hash"],
            str(manifest.get("import_run_id") or ""),
            int(manifest.get("publish_sequence") or 0),
            status,
            status,
            str(manifest.get("import_mode") or ""),
            str(manifest.get("platform") or ""),
            json.dumps(manifest, sort_keys=True, default=str),
            json.dumps(result, sort_keys=True, default=str) if result is not None else None,
            error_type,
            error_message,
        ],
    )


def _delta_archive_member_name(member: tarfile.TarInfo, error_cls: type[Exception] = DeltaValidationError) -> str:
    name = member.name.replace("\\", "/")
    if not name or name.startswith("/") or name.startswith("../") or "/../" in name:
        raise error_cls(f"Unsafe archive path: {member.name!r}")
    if name != member.name:
        raise error_cls(f"Archive path must use forward slashes only: {member.name!r}")
    if member.issym() or member.islnk():
        raise error_cls(f"Archive links are not allowed: {member.name!r}")
    if member.isdir():
        if name.rstrip("/") != "tables":
            raise error_cls(f"Unexpected archive directory: {member.name!r}")
    elif not member.isfile():
        raise error_cls(f"Unexpected archive member type: {member.name!r}")
    return name.rstrip("/")


def _validate_delta_manifest_shape(
    manifest: dict,
    *,
    db_name: str,
    expected_bundle_id: str | None,
    expected_bundle_hash: str | None,
) -> tuple[set[str], dict[str, dict]]:
    required_fields = {
        "manifest_version",
        "schema_version",
        "db_name",
        "league_id",
        "platform",
        "import_mode",
        "import_run_id",
        "publish_sequence",
        "bundle_id",
        "bundle_hash",
        "tables",
        "omitted_tables",
    }
    missing = sorted(required_fields - set(manifest))
    if missing:
        raise DeltaValidationError(f"Manifest missing required fields: {', '.join(missing)}")
    if manifest["manifest_version"] != _DELTA_MANIFEST_VERSION:
        raise DeltaValidationError(f"Unsupported manifest_version: {manifest['manifest_version']!r}")
    if manifest["schema_version"] != _DELTA_SCHEMA_VERSION:
        raise DeltaValidationError(f"Unsupported schema_version: {manifest['schema_version']!r}")
    if manifest["db_name"] != db_name:
        raise DeltaValidationError("Manifest db_name does not match X-Db-Name")
    if expected_bundle_id and manifest["bundle_id"] != expected_bundle_id:
        raise DeltaValidationError("Manifest bundle_id does not match X-Bundle-Id")
    if expected_bundle_hash and manifest["bundle_hash"] != expected_bundle_hash:
        raise DeltaValidationError("Manifest bundle_hash does not match X-Bundle-Hash")
    if not isinstance(manifest["tables"], list):
        raise DeltaValidationError("Manifest tables must be a list")
    if not isinstance(manifest["omitted_tables"], list):
        raise DeltaValidationError("Manifest omitted_tables must be a list")
    if "base_generation" in manifest and (
        isinstance(manifest["base_generation"], bool)
        or not isinstance(manifest["base_generation"], int)
        or manifest["base_generation"] < 0
    ):
        raise DeltaValidationError("base_generation must be a nonnegative integer")

    logical_payload = {
        "manifest_version": manifest["manifest_version"],
        "schema_version": manifest["schema_version"],
        "db_name": manifest["db_name"],
        "league_id": manifest.get("league_id"),
        "platform": manifest.get("platform"),
        "import_mode": manifest.get("import_mode"),
        "import_run_id": str(manifest.get("import_run_id") or ""),
        "publish_sequence": int(manifest.get("publish_sequence") or 0),
        "tables": [
            {
                "table": t.get("table"),
                "row_count": t.get("row_count"),
                "columns": t.get("columns"),
                "partition_keys": t.get("partition_keys"),
                "primary_keys": t.get("primary_keys"),
                "merge_mode": t.get("merge_mode"),
                "scope": t.get("scope"),
                "fingerprints": t.get("fingerprints"),
            }
            for t in manifest["tables"]
        ],
        "omitted_tables": manifest["omitted_tables"],
    }
    if "base_generation" in manifest:
        logical_payload["base_generation"] = manifest["base_generation"]
    recalculated_bundle_hash = _sha256_json(logical_payload)
    if recalculated_bundle_hash != manifest["bundle_hash"]:
        raise DeltaValidationError("Logical bundle_hash does not match manifest content")

    seen_tables: set[str] = set()
    seen_paths: set[str] = set()
    table_entries: dict[str, dict] = {}
    allowed_paths = {"manifest.json"}
    for entry in manifest["tables"]:
        if not isinstance(entry, dict):
            raise DeltaValidationError("Each table entry must be an object")
        table = str(entry.get("table") or "")
        if table not in _DELTA_ALLOWED_TABLES:
            raise DeltaValidationError(f"Unsupported canonical table: {table!r}")
        if table in seen_tables:
            raise DeltaValidationError(f"Duplicate table entry: {table}")
        seen_tables.add(table)
        expected_path = f"tables/{table}.parquet"
        if entry.get("path") != expected_path:
            raise DeltaValidationError(f"Invalid path for {table}: {entry.get('path')!r}")
        path_key = expected_path.lower()
        if path_key in seen_paths:
            raise DeltaValidationError(f"Duplicate table path: {expected_path}")
        seen_paths.add(path_key)
        if entry.get("format") != "parquet":
            raise DeltaValidationError(f"Unsupported table format for {table}: {entry.get('format')!r}")
        if entry.get("merge_mode") != "replace_league":
            raise DeltaValidationError(f"Unsupported merge_mode for {table}: {entry.get('merge_mode')!r}")
        if not isinstance(entry.get("row_count"), int) or entry["row_count"] < 0:
            raise DeltaValidationError(f"Invalid row_count for {table}")
        declared_columns = entry.get("columns")
        if not isinstance(declared_columns, list) or not declared_columns:
            raise DeltaValidationError(f"Missing declared columns for {table}")
        declared_names = [str(col.get("name") or "") for col in declared_columns if isinstance(col, dict)]
        if len(declared_names) != len(declared_columns) or len(set(declared_names)) != len(declared_names):
            raise DeltaValidationError(f"Invalid declared columns for {table}")
        if "db_name" not in declared_names:
            raise DeltaValidationError(f"{table} is missing required db_name partition column")
        allowed_paths.add(expected_path)
        table_entries[table] = entry

    import_mode = str(manifest.get("import_mode") or "").lower()
    if import_mode in {"full", "fleet", "all_years"}:
        missing_required = sorted(_DELTA_FULL_REQUIRED_TABLES - seen_tables)
        if missing_required:
            raise DeltaValidationError(f"Full delta missing required tables: {', '.join(missing_required)}")
        for source_table, required_aggregates in sorted(_DELTA_REQUIRED_FULL_AGGREGATES.items()):
            source_entry = table_entries.get(source_table)
            source_has_rows = bool(source_entry and source_entry.get("row_count", 0) > 0)
            if source_has_rows:
                missing_aggregates = sorted(required_aggregates - seen_tables)
                if missing_aggregates:
                    raise DeltaValidationError(
                        f"Full delta with {source_table} missing required derived tables: "
                        + ", ".join(missing_aggregates)
                    )

    omitted_names = set()
    for omitted in manifest["omitted_tables"]:
        if not isinstance(omitted, dict) or "table" not in omitted or "reason" not in omitted:
            raise DeltaValidationError("Each omitted table must include table and reason")
        table = str(omitted["table"])
        if table not in _DELTA_ALLOWED_TABLES:
            raise DeltaValidationError(f"Unsupported omitted table: {table!r}")
        if table in seen_tables:
            raise DeltaValidationError(f"Table cannot be both included and omitted: {table}")
        omitted_names.add(table)

    unknown_manifest_tables = _DELTA_ALLOWED_TABLES - seen_tables - omitted_names
    if unknown_manifest_tables:
        raise DeltaValidationError(
            "Manifest must distinguish included and omitted canonical tables; missing: "
            + ", ".join(sorted(unknown_manifest_tables))
        )

    return allowed_paths, table_entries


def _validate_delta_parquet_tables(manifest: dict, table_entries: dict[str, dict], extract_dir: Path) -> None:
    validation_conn = _duckdb.connect(":memory:")
    try:
        for table, entry in sorted(table_entries.items()):
            parquet_path = extract_dir / entry["path"]
            if not parquet_path.exists():
                raise DeltaValidationError(f"Missing Parquet file for {table}")
            if _sha256_file(parquet_path) != entry.get("sha256"):
                raise DeltaValidationError(f"Parquet sha256 mismatch for {table}")

            parquet_ref = f"read_parquet({_sql_literal(parquet_path)})"
            schema_rows = validation_conn.execute(f"DESCRIBE SELECT * FROM {parquet_ref}").fetchall()
            actual_cols = [row[0] for row in schema_rows]
            declared_cols = [col["name"] for col in entry["columns"]]
            if actual_cols != declared_cols:
                raise DeltaValidationError(
                    f"Parquet schema mismatch for {table}: actual {actual_cols!r}, manifest {declared_cols!r}"
                )

            actual_count = int(validation_conn.execute(f"SELECT COUNT(*) FROM {parquet_ref}").fetchone()[0] or 0)
            if actual_count != entry["row_count"]:
                raise DeltaValidationError(
                    f"Parquet row_count mismatch for {table}: actual {actual_count}, manifest {entry['row_count']}"
                )

            bad_db_rows = int(
                validation_conn.execute(
                    f"SELECT COUNT(*) FROM {parquet_ref} WHERE db_name IS NULL OR db_name <> ?",
                    [manifest["db_name"]],
                ).fetchone()[0]
                or 0
            )
            if bad_db_rows:
                raise DeltaValidationError(f"{table} contains {bad_db_rows} rows outside db_name={manifest['db_name']}")

            identity_keys = list(entry.get("primary_keys") or entry.get("identity_keys") or ())
            if not identity_keys:
                identity_keys = [key for key in _DELTA_CORE_IDENTITY_KEYS.get(table, ()) if key in actual_cols]
            missing_identity = [key for key in identity_keys if key not in actual_cols]
            if missing_identity:
                raise DeltaValidationError(f"{table} is missing identity columns: {', '.join(missing_identity)}")
            if identity_keys:
                null_checks = ", ".join(
                    f"SUM(CASE WHEN {_qident(key)} IS NULL THEN 1 ELSE 0 END)::BIGINT" for key in identity_keys
                )
                null_row = validation_conn.execute(f"SELECT {null_checks} FROM {parquet_ref}").fetchone()
                null_counts = {key: int(null_row[idx] or 0) for idx, key in enumerate(identity_keys)}
                bad_nulls = {key: count for key, count in null_counts.items() if count}
                if bad_nulls:
                    raise DeltaValidationError(f"{table} contains null identity keys: {bad_nulls}")
                key_expr = ", ".join(_qident(key) for key in identity_keys)
                duplicates = int(
                    validation_conn.execute(
                        f"""
                        SELECT COALESCE(SUM(cnt - 1), 0)::BIGINT
                        FROM (
                            SELECT {key_expr}, COUNT(*) AS cnt
                            FROM {parquet_ref}
                            GROUP BY {key_expr}
                            HAVING COUNT(*) > 1
                        )
                        """
                    ).fetchone()[0]
                    or 0
                )
                if duplicates:
                    raise DeltaValidationError(f"{table} contains {duplicates} duplicate identity rows")
    finally:
        validation_conn.close()


def _validate_bundle_archive(
    archive_path: Path,
    *,
    extract_prefix: str,
    validate_manifest_shape,
    validate_parquet_tables,
    error_cls: type[Exception],
    invalid_label: str,
) -> tuple[dict, Path]:
    """Shared tar.gz walk for delta and fleet bundles.

    ``validate_manifest_shape(manifest) -> (allowed_paths, table_entries)``
    runs before extraction; ``validate_parquet_tables(manifest, table_entries,
    extract_dir)`` runs after. Archive-level violations raise ``error_cls``.
    """
    extract_dir = Path(tempfile.mkdtemp(prefix=extract_prefix, dir=archive_path.parent))
    try:
        try:
            with tarfile.open(archive_path, "r:gz") as tar:
                members = tar.getmembers()
                if not members:
                    raise error_cls("Archive is empty")
                seen_names: set[str] = set()
                total_size = 0
                manifest_member = None
                for member in members:
                    name = _delta_archive_member_name(member, error_cls)
                    if member.isdir():
                        continue
                    lower_name = name.lower()
                    if lower_name in seen_names:
                        raise error_cls(f"Duplicate archive path: {name}")
                    seen_names.add(lower_name)
                    total_size += int(member.size or 0)
                    if total_size > _DELTA_MAX_UPLOAD_BYTES * 2:
                        raise error_cls("Expanded archive payload is too large")
                    if name == "manifest.json":
                        manifest_member = member
                if manifest_member is None:
                    raise error_cls("Archive missing manifest.json")
                if manifest_member.size > 2 * 1024 * 1024:
                    raise error_cls("manifest.json is too large")
                manifest_fh = tar.extractfile(manifest_member)
                if manifest_fh is None:
                    raise error_cls("Unable to read manifest.json")
                manifest = json.loads(manifest_fh.read().decode("utf-8"))
                allowed_paths, table_entries = validate_manifest_shape(manifest)
                unexpected = sorted(name for name in seen_names if name not in {p.lower() for p in allowed_paths})
                if unexpected:
                    raise error_cls(f"Unexpected archive paths: {', '.join(unexpected)}")
                if len(seen_names) != len(allowed_paths):
                    missing_paths = sorted(p for p in allowed_paths if p.lower() not in seen_names)
                    raise error_cls(f"Archive missing paths: {', '.join(missing_paths)}")
                for member in members:
                    if not member.isfile():
                        continue
                    name = _delta_archive_member_name(member, error_cls)
                    target = extract_dir / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source = tar.extractfile(member)
                    if source is None:
                        raise error_cls(f"Unable to extract archive member: {name}")
                    with source, open(target, "wb") as out:
                        shutil.copyfileobj(source, out)
        except (tarfile.TarError, OSError, json.JSONDecodeError) as exc:
            raise error_cls(f"Invalid {invalid_label} archive: {exc}") from exc

        validate_parquet_tables(manifest, table_entries, extract_dir)
        return manifest, extract_dir
    except Exception:
        shutil.rmtree(extract_dir, ignore_errors=True)
        raise


def _validate_delta_archive(
    archive_path: Path,
    *,
    db_name: str,
    expected_bundle_id: str | None,
    expected_bundle_hash: str | None,
) -> tuple[dict, Path]:
    return _validate_bundle_archive(
        archive_path,
        extract_prefix=f"delta_{db_name}_",
        validate_manifest_shape=lambda manifest: _validate_delta_manifest_shape(
            manifest,
            db_name=db_name,
            expected_bundle_id=expected_bundle_id,
            expected_bundle_hash=expected_bundle_hash,
        ),
        validate_parquet_tables=_validate_delta_parquet_tables,
        error_cls=DeltaValidationError,
        invalid_label="delta",
    )


def _validate_fleet_archive(
    archive_path: Path,
    *,
    expected_bundle_id: str | None,
    expected_bundle_hash: str | None,
) -> tuple[dict, Path]:
    return _validate_bundle_archive(
        archive_path,
        extract_prefix="fleet_partition_",
        validate_manifest_shape=lambda manifest: fleet_merge.validate_fleet_manifest_shape(
            manifest,
            allowed_tables=_DELTA_ALLOWED_TABLES,
            identity_keys=_DELTA_CORE_IDENTITY_KEYS,
            expected_bundle_id=expected_bundle_id,
            expected_bundle_hash=expected_bundle_hash,
        ),
        validate_parquet_tables=lambda manifest, table_entries, extract_dir: fleet_merge.validate_fleet_parquet_tables(
            manifest,
            table_entries,
            extract_dir,
            sha256_file=_sha256_file,
        ),
        error_cls=fleet_merge.FleetValidationError,
        invalid_label="fleet",
    )


def _delta_latest_committed_order(conn, db_name: str) -> tuple[int, int] | None:
    row = conn.execute(
        f"""
        SELECT import_run_id, publish_sequence
        FROM {_delta_state_ref()}
        WHERE db_name = ? AND status = 'COMMITTED'
        ORDER BY committed_at DESC NULLS LAST, updated_at DESC
        LIMIT 1
        """,
        [db_name],
    ).fetchone()
    if row is None:
        return None
    try:
        return int(row[0]), int(row[1])
    except Exception:
        return None


def _merge_delta_bundle(leagues_path: Path, manifest: dict, extract_dir: Path) -> dict:
    """Atomically merge a validated delta bundle into ___leagues.duckdb."""
    db_name = manifest["db_name"]
    # Setup/receipt writes autocommit and may checkpoint. Arm only after BEGIN.
    hard_exit_timer = None
    conn = None
    in_transaction = False
    try:
        # Delta merges keep public reads online, so the writer must use the
        # same connection config as the read pool. DuckDB rejects concurrent
        # connections to one file when config differs.
        conn = db.connect_database(leagues_path, data_dir=db.get_data_dir())
        _ensure_delta_state_table(conn)

        # G14: repairs may not commit during the fleet publish window —
        # a mid-window repair would force the fleet bundle's generation
        # check to reject at 4am. Queued repairs retry after the window.
        if fleet_merge.fleet_publish_locked(conn):
            raise DeltaConflictError(
                "Fleet publish window active; repair-lane commits are queued — retry after the window"
            )

        existing = _delta_state_row(conn, db_name, manifest["bundle_id"])
        if existing is not None:
            if existing.get("bundle_hash") != manifest["bundle_hash"]:
                raise DeltaConflictError("Same bundle_id was previously recorded with a different bundle_hash")
            if existing.get("status") == "COMMITTED":
                result = existing.get("result") or {}
                result["idempotent_replay"] = True
                return result

        # Enable after the public import workflows have been rolled out and
        # older in-flight imports have drained. Prior committed bundles may
        # still replay idempotently, but a new unfenced writer cannot publish.
        if _env_bool("REQUIRE_DELTA_BASE_GENERATION", False) and "base_generation" not in manifest:
            raise DeltaConflictError("Delta import missing required pre-source base_generation")

        latest_order = _delta_latest_committed_order(conn, db_name)
        current_order = None
        try:
            current_order = (int(manifest.get("import_run_id") or 0), int(manifest.get("publish_sequence") or 0))
        except Exception:
            current_order = None
        if latest_order is not None and current_order is not None and current_order < latest_order:
            _delta_upsert_state(
                conn,
                manifest,
                "CONFLICT",
                error_type="older_bundle",
                error_message="Bundle order is older than the latest committed publish for this league",
            )
            raise DeltaConflictError("Older bundle cannot commit over newer committed state")

        _delta_upsert_state(conn, manifest, "RECEIVED")
        _delta_upsert_state(conn, manifest, "VALIDATED")

        def target_ref(table: str) -> str:
            return f"public.{_qident(table)}"

        def target_exists(table: str) -> bool:
            try:
                conn.execute(f"DESCRIBE {target_ref(table)}")
                return True
            except Exception:
                return False

        merged: dict[str, int] = {}
        timings: dict[str, dict[str, float]] = {}
        # Measure-only (never alters the write; fail-open): pre-image on a
        # separate cursor before the transaction starts.
        diff_probe = publish_diff_stats.begin(
            conn, [db_name], lane="delta", bundle_id=str(manifest["bundle_id"])
        )
        total_start = time.perf_counter()
        try:
            _interrupting_execute(conn, "BEGIN TRANSACTION", step=f"begin delta {db_name}")
            in_transaction = True
            hard_exit_timer = _start_merge_hard_exit_timer(db_name, None, conn.interrupt)
            if "base_generation" in manifest:
                fleet_merge.ensure_generation_tables(conn)
                current_generation = fleet_merge.current_generations(conn, [db_name])[db_name]
                if current_generation != manifest["base_generation"]:
                    raise DeltaConflictError(
                        f"Snapshot generation {manifest['base_generation']} for {db_name} "
                        f"is stale; current generation is {current_generation}"
                    )
            _delta_upsert_state(conn, manifest, "STAGED")

            for entry in manifest["tables"]:
                table = entry["table"]
                table_start = time.perf_counter()
                parquet_path = extract_dir / entry["path"]
                parquet_ref = f"read_parquet({_sql_literal(parquet_path)})"
                incoming_schema = conn.execute(f"DESCRIBE SELECT * FROM {parquet_ref}").fetchall()
                incoming_col_types = {row[0]: row[1] for row in incoming_schema}
                incoming_cols = list(incoming_col_types.keys())
                source_cols = [col for col in incoming_cols if col != "db_name"]

                if not target_exists(table):
                    if source_cols:
                        select_cols = ", ".join(_qident(col) for col in source_cols)
                        _interrupting_execute(
                            conn,
                            f"CREATE TABLE {target_ref(table)} AS "
                            f"SELECT CAST(NULL AS VARCHAR) AS db_name, {select_cols} "
                            f"FROM {parquet_ref} WHERE FALSE",
                            step=f"delta create {db_name}.{table}",
                        )
                    else:
                        _interrupting_execute(
                            conn,
                            f"CREATE TABLE {target_ref(table)} (db_name VARCHAR)",
                            step=f"delta create {db_name}.{table}",
                        )

                target_col_types = {row[0]: row[1] for row in conn.execute(f"DESCRIBE {target_ref(table)}").fetchall()}
                if "db_name" not in target_col_types:
                    _interrupting_execute(
                        conn,
                        f"ALTER TABLE {target_ref(table)} ADD COLUMN db_name VARCHAR",
                        step=f"delta add db_name {db_name}.{table}",
                    )
                    target_col_types = {
                        row[0]: row[1] for row in conn.execute(f"DESCRIBE {target_ref(table)}").fetchall()
                    }

                missing_cols = [col for col in source_cols if col not in target_col_types]
                for col in missing_cols:
                    _interrupting_execute(
                        conn,
                        f"ALTER TABLE {target_ref(table)} ADD COLUMN {_qident(col)} {incoming_col_types[col]}",
                        step=f"delta add column {db_name}.{table}.{col}",
                    )
                if missing_cols:
                    target_col_types = {
                        row[0]: row[1] for row in conn.execute(f"DESCRIBE {target_ref(table)}").fetchall()
                    }

                common_cols = [col for col in source_cols if col in target_col_types]
                insert_cols = ["db_name"] + common_cols
                select_exprs = ["? AS db_name"]
                for col in common_cols:
                    incoming_type = str(incoming_col_types.get(col) or "").upper()
                    target_type = str(target_col_types[col]).upper()
                    if incoming_type == target_type:
                        select_exprs.append(_qident(col))
                    else:
                        select_exprs.append(f"TRY_CAST({_qident(col)} AS {target_col_types[col]}) AS {_qident(col)}")

                delete_start = time.perf_counter()
                _interrupting_execute(
                    conn,
                    f"DELETE FROM {target_ref(table)} WHERE db_name = ?",
                    [db_name],
                    step=f"delta delete {db_name}.{table}",
                )
                insert_start = time.perf_counter()
                _interrupting_execute(
                    conn,
                    f"INSERT INTO {target_ref(table)} ({', '.join(_qident(col) for col in insert_cols)}) "
                    f"SELECT {', '.join(select_exprs)} FROM {parquet_ref}",
                    [db_name],
                    step=f"delta insert {db_name}.{table}",
                )
                stored_count = int(
                    conn.execute(f"SELECT COUNT(*) FROM {target_ref(table)} WHERE db_name = ?", [db_name]).fetchone()[0]
                    or 0
                )
                expected_count = int(entry["row_count"])
                if stored_count != expected_count:
                    raise RuntimeError(
                        f"Post-insert row count mismatch for {table}: expected {expected_count}, stored {stored_count}"
                    )
                merged[table] = expected_count
                timings[table] = {
                    "delete_seconds": round(insert_start - delete_start, 4),
                    "insert_verify_seconds": round(time.perf_counter() - insert_start, 4),
                    "total_seconds": round(time.perf_counter() - table_start, 4),
                }

            fleet_merge.ensure_generation_tables(conn)
            fleet_merge.bump_generations(
                conn, [db_name], lane="repair", run_id=str(manifest.get("import_run_id") or "")
            )
            result = {
                "status": "COMMITTED",
                "db_name": db_name,
                "bundle_id": manifest["bundle_id"],
                "bundle_hash": manifest["bundle_hash"],
                "tables": merged,
                "table_count": len(merged),
                "row_count": sum(merged.values()),
                "timings": timings,
                "elapsed_seconds": round(time.perf_counter() - total_start, 4),
            }
            _delta_upsert_state(conn, manifest, "COMMITTED", result=result)
            _commit_merge(conn, step=f"commit delta {db_name}", hard_exit_timer=hard_exit_timer)
            in_transaction = False
            _checkpoint_after_merge(
                conn,
                leagues_path,
                reason=f"delta merge {db_name}",
                hard_exit_timer=hard_exit_timer,
            )
            publish_diff_stats.finish(diff_probe)
            return result
        except Exception as exc:
            publish_diff_stats.abandon(diff_probe)
            if hard_exit_timer is not None:
                hard_exit_timer.cancel()
            if in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except Exception as rollback_exc:
                    logger.error("Delta rollback failed for %s: %s", db_name, rollback_exc, exc_info=True)
                in_transaction = False
            _delta_upsert_state(
                conn,
                manifest,
                "CONFLICT" if isinstance(exc, DeltaConflictError) else "FAILED_MERGE",
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            raise
    finally:
        if hard_exit_timer is not None:
            hard_exit_timer.cancel()
        if conn is not None:
            conn.close()


def _merge_fleet_bundle(
    leagues_path: Path,
    manifest: dict,
    extract_dir: Path,
    *,
    step_timeout_seconds: float = FLEET_MERGE_STEP_TIMEOUT_SECONDS,
) -> dict:
    """Atomically merge a validated fleet partition bundle into ___leagues.duckdb.

    Shares the delta publish-state table (db_name = ``___fleet``) for
    idempotent replay, but every table merges with a scoped
    delete bounded by the db_names actually present in the uploaded parquet.
    """
    sentinel = fleet_merge.FLEET_DB_SENTINEL
    # Autocommit setup and failure reporting are outside the kill-timer scope.
    hard_exit_timer = None
    conn = None
    in_transaction = False
    ops_attached = False
    try:
        conn = db.connect_database(leagues_path, data_dir=db.get_data_dir())
        _ensure_delta_state_table(conn)

        existing = _delta_state_row(conn, sentinel, manifest["bundle_id"])
        if existing is not None:
            if existing.get("bundle_hash") != manifest["bundle_hash"]:
                raise DeltaConflictError("Same bundle_id was previously recorded with a different bundle_hash")
            if existing.get("status") == "COMMITTED":
                result = existing.get("result") or {}
                result["idempotent_replay"] = True
                return result

        # ___fleet is a receipt namespace, not a shared data generation.
        # Independent leagues may finish in any run-ID order. The mandatory
        # league_generations contract is checked inside apply_fleet_merge's
        # transaction, before any facts change, across all publication lanes.

        _delta_upsert_state(conn, manifest, "RECEIVED")
        _delta_upsert_state(conn, manifest, "VALIDATED")
        # Measure-only (never alters the write; fail-open): pre-image on a
        # separate cursor before the transaction starts.
        diff_probe = publish_diff_stats.begin(
            conn,
            list(manifest.get("db_names") or []),
            lane="fleet",
            bundle_id=str(manifest["bundle_id"]),
        )

        def execute_step(step_conn, sql, params=None, *, step: str = ""):
            return _interrupting_execute(
                step_conn,
                sql,
                params,
                step=step,
                timeout_seconds=step_timeout_seconds,
            )

        try:
            if manifest.get("schema_version") in {
                fleet_merge.FLEET_CAREER_SCHEMA_VERSION, fleet_merge.FLEET_HOMEPAGE_SCHEMA_VERSION,
            }:
                # A metadata read may own the control connection for its full
                # budget; a publish can wait that long before it starts.
                _acquire_ops_attachment(conn, lock_timeout=PUBLIC_QUERY_TIMEOUT + 5)
                ops_attached = True
                # From here this publish only reads ___ops, under the rebuild lock.
                _ops_rebuild_shared.set()
            _interrupting_execute(conn, "BEGIN TRANSACTION", step="begin fleet partition")
            in_transaction = True
            hard_exit_timer = _start_merge_hard_exit_timer(
                sentinel,
                FLEET_MERGE_HARD_EXIT_SECONDS,
                conn.interrupt,
            )
            _delta_upsert_state(conn, manifest, "STAGED")
            try:
                result = fleet_merge.apply_fleet_merge(
                    conn,
                    manifest,
                    extract_dir,
                    execute=execute_step,
                    manage_transaction=False,
                )
            except fleet_merge.FleetGenerationConflict as exc:
                raise DeltaConflictError(str(exc)) from exc
            _delta_upsert_state(conn, manifest, "COMMITTED", result=result)
            _commit_merge(
                conn,
                step="commit fleet partition",
                hard_exit_timer=hard_exit_timer,
                timeout_seconds=step_timeout_seconds,
            )
            in_transaction = False
            _checkpoint_after_merge(
                conn,
                leagues_path,
                reason="fleet partition merge",
                hard_exit_timer=hard_exit_timer,
            )
            publish_diff_stats.finish(diff_probe)
            return result
        except Exception as exc:
            publish_diff_stats.abandon(diff_probe)
            if hard_exit_timer is not None:
                hard_exit_timer.cancel()
            if in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except Exception as rollback_exc:
                    logger.error("Fleet merge rollback failed: %s", rollback_exc, exc_info=True)
                in_transaction = False
            _delta_upsert_state(
                conn,
                manifest,
                "FAILED_MERGE",
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            raise
    finally:
        if hard_exit_timer is not None:
            hard_exit_timer.cancel()
        if conn is not None:
            if ops_attached:
                _ops_rebuild_shared.clear()
                _release_ops_attachment(conn)
            conn.close()


def _relation_fingerprint(conn, table_name: str) -> tuple[int, int]:
    """Return a compact identity witness without scanning wide payloads."""
    columns = [row[0] for row in conn.execute(f"DESCRIBE public.{_quote_identifier(table_name)}").fetchall()]
    if not columns:
        return (0, 0)
    identity_candidates = (
        "db_name", "franchise_id", "franchise_id_1", "franchise_id_2",
        "manager", "year", "data_year", "data_week", "rank",
    )
    identity_columns = [column for column in identity_candidates if column in columns]
    if not identity_columns:
        identity_columns = [columns[0]]
    args = ", ".join(_quote_identifier(column) for column in identity_columns)
    row = conn.execute(
        f"SELECT COUNT(*), COALESCE(BIT_XOR(HASH({args})), 0) "
        f"FROM public.{_quote_identifier(table_name)}"
    ).fetchone()
    return int(row[0]), int(row[1])


def _rebuild_canonical_matchup_season(database_path: Path) -> dict[str, Any]:
    """Rebuild exactly ``public.matchup_season`` and atomically swap it.

    The candidate is generated in one set-based pass from healthy canonical
    ``matchup`` and ``league_settings`` facts.  Homepage relations are
    fingerprinted inside the swap transaction and are never regenerated.
    """
    del database_path  # The live pooled connection is already bound to ___leagues.
    started = time.monotonic()
    deadline = started + MATCHUP_SEASON_REPAIR_TIMEOUT_SECONDS
    staging_name = f"__recovered_matchup_season_{time.time_ns()}"
    replaced_name = f"__replaced_matchup_season_{time.time_ns()}"
    target_ref = 'public."matchup_season"'
    staging_ref = f"public.{_quote_identifier(staging_name)}"
    conn = db.acquire_connection(timeout=10.0)
    expired = threading.Event()

    def interrupt_deadline():
        expired.set()
        with suppress(Exception):
            conn.interrupt()

    timer = threading.Timer(max(0.0, deadline - time.monotonic()), interrupt_deadline)
    timer.daemon = True
    timer.start()
    committed = False
    try:
        # The existing corrupt block is only encountered by CHECKPOINT. Keep
        # this one-table repair WAL-only; a persisted marker reapplies the same
        # guardrail on future starts until controlled storage maintenance.
        conn.execute("SET checkpoint_threshold='100TB'")
        conn.execute("PRAGMA disable_checkpoint_on_shutdown")
        target_row = conn.execute(
            "SELECT sql FROM duckdb_tables() WHERE database_name = current_database() "
            "AND schema_name = 'public' AND table_name = 'matchup_season'"
        ).fetchone()
        if not target_row or not target_row[0]:
            raise RuntimeError("public.matchup_season canonical table is missing")
        target_ddl = str(target_row[0])
        staging_ddl = re.sub(
            r'(?i)^CREATE TABLE\s+(?:"?public"?\.)?"?matchup_season"?',
            f"CREATE TABLE {staging_ref}",
            target_ddl,
            count=1,
        )
        if staging_ddl == target_ddl:
            raise RuntimeError("could not derive matchup_season staging DDL")
        conn.execute(staging_ddl)

        homepage_tables = [
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_catalog=current_database() AND table_schema='public' "
                "AND table_name LIKE 'homepage_%' ORDER BY table_name"
            ).fetchall()
        ]
        homepage_before = {
            table: _relation_fingerprint(conn, table) for table in homepage_tables
        }

        from multi_league.transformations.aggregation.aggregate_matchup_context import (
            rebuild_matchup_season_fleet,
        )

        receipts = rebuild_matchup_season_fleet(conn, target_table=staging_name)
        if expired.is_set() or time.monotonic() >= deadline:
            raise TimeoutError(
                f"matchup_season repair exceeded {MATCHUP_SEASON_REPAIR_TIMEOUT_SECONDS:g}s deadline"
            )

        # Keep the timer armed through candidate creation only.  The final
        # metadata-only swap must not receive a late interrupt after COMMIT.
        timer.cancel()
        timer.join()

        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                f"ALTER TABLE {target_ref} RENAME TO {_quote_identifier(replaced_name)}"
            )
            conn.execute(
                f"ALTER TABLE {staging_ref} RENAME TO {_quote_identifier('matchup_season')}"
            )

            final_rows = int(conn.execute(f"SELECT COUNT(*) FROM {target_ref}").fetchone()[0])
            final_keys = int(conn.execute(
                f"SELECT COUNT(*) FROM (SELECT db_name, franchise_id, year FROM {target_ref} "
                "GROUP BY db_name, franchise_id, year)"
            ).fetchone()[0])
            if final_rows != receipts["rows"] or final_keys != receipts["distinct_keys"]:
                raise RuntimeError(
                    "matchup_season post-swap receipt mismatch: "
                    f"rows={final_rows}, keys={final_keys}, expected={receipts}"
                )
            homepage_after = {
                table: _relation_fingerprint(conn, table) for table in homepage_tables
            }
            if homepage_after != homepage_before:
                raise RuntimeError("homepage table fingerprint changed during matchup_season repair")
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"matchup_season repair exceeded {MATCHUP_SEASON_REPAIR_TIMEOUT_SECONDS:g}s deadline"
                )
            conn.execute("CREATE SCHEMA IF NOT EXISTS merge_admin")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS merge_admin.storage_recovery_state ("
                "recovery_key VARCHAR PRIMARY KEY, active BOOLEAN NOT NULL, "
                "updated_at TIMESTAMP NOT NULL, detail VARCHAR)"
            )
            conn.execute(
                "INSERT OR REPLACE INTO merge_admin.storage_recovery_state VALUES "
                "('matchup_season_corruption_wal_only', TRUE, current_timestamp, "
                "'canonical matchup_season rebuilt; checkpoint deferred')"
            )
            conn.execute("COMMIT")
            committed = True
            db.set_storage_recovery_mode(True)
        except Exception:
            with suppress(Exception):
                conn.execute("ROLLBACK")
            raise

        quarantine_cleanup = "retained"
        try:
            conn.execute("BEGIN TRANSACTION")
            conn.execute(
                f"DROP TABLE public.{_quote_identifier(replaced_name)}"
            )
            conn.execute("COMMIT")
            quarantine_cleanup = "dropped"
        except Exception:
            with suppress(Exception):
                conn.execute("ROLLBACK")
            logger.exception(
                "Canonical matchup_season is live, but corrupt quarantine cleanup was deferred"
            )

        return {
            "status": "COMMITTED",
            "table": "matchup_season",
            **receipts,
            "homepage_tables_verified": len(homepage_tables),
            "quarantined_table": replaced_name,
            "quarantine_cleanup": quarantine_cleanup,
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "checkpointed": False,
        }
    finally:
        if timer.is_alive():
            timer.cancel()
            timer.join()
        if not committed:
            with suppress(Exception):
                conn.execute("ROLLBACK")
        with suppress(Exception):
            conn.execute(f"DROP TABLE IF EXISTS {staging_ref}")
        db.release_connection(conn)


def _merge_fleet_bundle_serialized(
    leagues_path: Path,
    manifest: dict,
    extract_dir: Path,
    *,
    step_timeout_seconds: float = FLEET_MERGE_STEP_TIMEOUT_SECONDS,
) -> dict:
    """Keep OPS-backed rollups from racing their lifecycle metadata writes."""
    if manifest.get("schema_version") in {
        fleet_merge.FLEET_CAREER_SCHEMA_VERSION,
        fleet_merge.FLEET_HOMEPAGE_SCHEMA_VERSION,
    }:
        with _ops_rebuild_lock:
            return _merge_fleet_bundle(
                leagues_path,
                manifest,
                extract_dir,
                step_timeout_seconds=step_timeout_seconds,
            )
    return _merge_fleet_bundle(
        leagues_path,
        manifest,
        extract_dir,
        step_timeout_seconds=step_timeout_seconds,
    )


@app.post("/merge-fleet-partition")
async def merge_fleet_partition(
    request: Request,
    file: UploadFile = _FILE_PARAM,
    x_bundle_id: str | None = Header(None),
    x_bundle_hash: str | None = Header(None),
    x_merge_step_timeout_seconds: str | None = Header(None),
):
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/merge-fleet-partition"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    merge_step_timeout = _fleet_merge_step_timeout(x_merge_step_timeout_seconds)
    sentinel = fleet_merge.FLEET_DB_SENTINEL
    publish_token: str | None = None
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    leagues_path = data_dir / "___leagues.duckdb"
    incoming_path = data_dir / f"fleet_partition_{time.time_ns()}_{random.randint(100000, 999999)}.tar.gz"
    extract_dir: Path | None = None

    written = 0
    try:
        with open(incoming_path, "wb") as f:
            while chunk := await file.read(1024 * 1024):
                written += len(chunk)
                if written > _DELTA_MAX_UPLOAD_BYTES:
                    raise HTTPException(status_code=413, detail="Fleet bundle too large")
                f.write(chunk)

        validation_start = time.perf_counter()
        try:
            manifest, extract_dir = await asyncio.to_thread(
                _validate_fleet_archive,
                incoming_path,
                expected_bundle_id=x_bundle_id,
                expected_bundle_hash=x_bundle_hash,
            )
        except fleet_merge.FleetValidationError as exc:
            track_event("fleet_partition_validation_failed", {"error": str(exc)[:200]})
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        logger.info(
            "Fleet partition bundle validated: %s tables, %.1f MB in %.2fs",
            len(manifest.get("tables", [])),
            written / (1024 * 1024),
            time.perf_counter() - validation_start,
        )

        publish_token = await _acquire_delta_publish_slot(sentinel, manifest.get("bundle_id") or x_bundle_id)
        lock_wait_start = time.perf_counter()
        _update_delta_publish_slot(
            publish_token,
            "waiting_merge_lock",
            table_count=len(manifest.get("tables", [])),
            size_mb=round(written / (1024 * 1024), 2),
        )
        async with _merge_lock:
            lock_wait_seconds = time.perf_counter() - lock_wait_start
            merge_start = time.perf_counter()
            _update_delta_publish_slot(
                publish_token,
                "merging",
                lock_wait_seconds=round(lock_wait_seconds, 2),
                table_count=len(manifest.get("tables", [])),
                size_mb=round(written / (1024 * 1024), 2),
            )
            try:
                result = await asyncio.to_thread(
                    _merge_fleet_bundle_serialized,
                    leagues_path,
                    manifest,
                    extract_dir,
                    step_timeout_seconds=merge_step_timeout,
                )
            except DeltaConflictError as exc:
                track_event("fleet_partition_conflict", {"bundle_id": manifest.get("bundle_id")})
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except fleet_merge.FleetValidationError as exc:
                track_event("fleet_partition_validation_failed", {"error": str(exc)[:200]})
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            except Exception as exc:
                logger.error("Fleet partition merge failed: %s", exc, exc_info=True)
                track_event("fleet_partition_merge_failed", {"error": type(exc).__name__})
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            db.refresh_metadata()
            elapsed = time.perf_counter() - merge_start
            result["merge_seconds"] = round(elapsed, 4)
            result["lock_wait_seconds"] = round(lock_wait_seconds, 4)
            result["server_total_seconds"] = round(time.perf_counter() - validation_start, 4)
            logger.info("Fleet partition merge complete (%.2fs): %s", elapsed, result)
            track_event(
                "fleet_partition_merged",
                {
                    "bundle_id": manifest.get("bundle_id"),
                    "elapsed_seconds": round(elapsed, 2),
                    "lock_wait_seconds": round(lock_wait_seconds, 2),
                    "table_count": result.get("table_count", 0),
                    "row_count": result.get("row_count", 0),
                    "size_mb": round(written / (1024 * 1024), 1),
                },
            )
            return result
    finally:
        _release_delta_publish_slot(publish_token)
        incoming_path.unlink(missing_ok=True)
        if extract_dir is not None:
            shutil.rmtree(extract_dir, ignore_errors=True)


@app.post("/fleet-publish-lock")
async def fleet_publish_lock_endpoint(request: Request):
    """Set/clear the G14 fleet publish window lock (admin).

    Body: {"locked": bool, "run_id": str}. While locked, repair-lane delta
    merges are rejected with 409 so they cannot race the fleet bundle's
    generation check. The orchestrator locks at stage-5 start and unlocks
    after the pointer flip.
    """
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/fleet-publish-lock"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    body = await request.json()
    locked = bool(body.get("locked"))
    run_id = str(body.get("run_id") or "")

    def _apply() -> dict:
        leagues_path = db.get_data_dir() / "___leagues.duckdb"
        conn = db.connect_database(leagues_path, data_dir=db.get_data_dir())
        try:
            fleet_merge.set_fleet_publish_lock(conn, locked, run_id=run_id)
            return {"locked": locked, "run_id": run_id}
        finally:
            conn.close()

    async with _merge_lock:
        result = await asyncio.to_thread(_apply)
    track_event("fleet_publish_lock", result)
    return result


@app.post("/replace-canonical-table")
async def replace_canonical_table(
    request: Request,
    file: UploadFile = _FILE_PARAM,
    x_db_name: str = Header(...),
    x_table_name: str = Header(...),
    x_expected_rows: str = Header(...),
    x_content_sha256: str = Header(None),
    x_recovery_since: str | None = Header(None),
    x_expected_overlay_leagues: str | None = Header(None),
    x_expected_overlay_rows: str | None = Header(None),
):
    """Atomically replace one allowlisted canonical table from a DuckDB bundle."""
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as exc:
        track_event("auth_failed", {"endpoint": "/replace-canonical-table"})
        raise HTTPException(status_code=401, detail="Unauthorized") from exc

    table_name = str(x_table_name or "").strip()
    if (x_db_name, table_name) not in _CANONICAL_TABLE_REPLACEMENTS:
        raise HTTPException(
            status_code=400,
            detail="canonical table replacement target is not allowlisted",
        )
    try:
        expected_rows = int(x_expected_rows)
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="x-expected-rows must be an integer") from exc
    if expected_rows <= 0:
        raise HTTPException(status_code=400, detail="x-expected-rows must be positive")
    expected_overlay_leagues = None
    expected_overlay_rows = None
    if x_recovery_since:
        try:
            expected_overlay_leagues = int(str(x_expected_overlay_leagues))
            expected_overlay_rows = int(str(x_expected_overlay_rows))
        except (TypeError, ValueError) as exc:
            raise HTTPException(
                status_code=400,
                detail="recovery overlay requires integer expected league and row counts",
            ) from exc
        if expected_overlay_leagues < 0 or expected_overlay_rows < 0:
            raise HTTPException(
                status_code=400,
                detail="recovery overlay expected counts cannot be negative",
            )

    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    database_path = data_dir / f"{x_db_name}.duckdb"
    incoming_path = data_dir / (
        f"canonical_table_{table_name}_{time.time_ns()}_{random.randint(100000, 999999)}.duckdb"
    )
    written = 0
    try:
        with open(incoming_path, "wb") as output:
            while chunk := await file.read(1024 * 1024):
                written += len(chunk)
                if written > MAX_CANONICAL_TABLE_REPLACEMENT_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail="Canonical table replacement bundle is too large",
                    )
                output.write(chunk)
        if x_content_sha256:
            try:
                verify_checksum(incoming_path, x_content_sha256)
            except SwapError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        async with _merge_lock:
            _state["status"] = "draining"
            elapsed = 0.0
            while db.get_active_count() > 0 and elapsed < SOFT_DRAIN_TIMEOUT:
                await asyncio.sleep(0.5)
                elapsed += 0.5
            if db.get_active_count() > 0:
                await asyncio.sleep(HARD_DRAIN_TIMEOUT - SOFT_DRAIN_TIMEOUT)
            db.close_pool()
            _state["status"] = "writing"
            try:
                result = await asyncio.to_thread(
                    _replace_canonical_table,
                    database_path,
                    incoming_path,
                    database_name=x_db_name,
                    table_name=table_name,
                    expected_rows=expected_rows,
                    recovery_since=x_recovery_since,
                    expected_overlay_leagues=expected_overlay_leagues,
                    expected_overlay_rows=expected_overlay_rows,
                )
            except ValueError as exc:
                await _reopen_pool_after_write("rejected canonical table replacement")
                _set_serving_or_ops_writing()
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except Exception as exc:
                logger.error(
                    "Canonical table replacement failed for %s.%s: %s",
                    x_db_name,
                    table_name,
                    exc,
                    exc_info=True,
                )
                await _reopen_pool_after_write("failed canonical table replacement")
                _set_serving_or_ops_writing()
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            await _reopen_pool_after_write(f"{x_db_name}.{table_name} replacement")
            _set_serving_or_ops_writing()
            track_event(
                "canonical_table_replaced",
                {
                    "database": x_db_name,
                    "table": table_name,
                    "rows": result["rows"],
                    "size_mb": round(written / (1024 * 1024), 2),
                },
            )
            return result
    finally:
        incoming_path.unlink(missing_ok=True)


@app.post("/rename-league")
async def rename_league(request: Request):
    """Resume the receipted league and OPS transactions under online admission."""
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as exc:
        track_event("auth_failed", {"endpoint": "/rename-league"})
        raise HTTPException(status_code=401, detail="Unauthorized") from exc

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="request body must be JSON") from exc
    source_db = str(body.get("source_db") or "").strip()
    target_db = str(body.get("target_db") or "").strip()
    display_name = str(body.get("display_name") or "").strip()
    operation_id = str(body.get("operation_id") or "").strip()
    if not _DB_NAME_PATTERN.fullmatch(source_db) or not _DB_NAME_PATTERN.fullmatch(target_db):
        raise HTTPException(status_code=400, detail="invalid league database name")
    if source_db == target_db:
        raise HTTPException(status_code=400, detail="source and target league names must differ")
    if not display_name or len(display_name) > 100:
        raise HTTPException(status_code=400, detail="display_name is required and must be at most 100 characters")
    if not operation_id or len(operation_id) > 200:
        raise HTTPException(status_code=400, detail="operation_id is required and must be at most 200 characters")

    publish_token = await _acquire_delta_publish_slot(target_db, operation_id)
    lock_acquired = False
    try:
        _update_delta_publish_slot(publish_token, "waiting_merge_lock")
        try:
            await asyncio.wait_for(_merge_lock.acquire(), timeout=DELTA_ADMISSION_TIMEOUT_SECONDS)
            lock_acquired = True
        except TimeoutError as exc:
            raise HTTPException(status_code=429, detail="Delta publish server busy; retry later",
                                headers={"Retry-After": str(int(math.ceil(DELTA_BUSY_RETRY_AFTER_SECONDS))),
                                         "Cache-Control": "no-store"}) from exc
        _update_delta_publish_slot(publish_token, "merging")
        try:
            worker = asyncio.create_task(asyncio.to_thread(
                _rename_league_server_side,
                data_dir=db.get_data_dir(),
                source_db=source_db,
                target_db=target_db,
                display_name=display_name,
                operation_id=operation_id,
            ))
            try:
                result = await asyncio.shield(worker)
            except asyncio.CancelledError:
                # Cancellation cannot abandon a live SQL thread or release
                # admission until its deadline, rollback and cleanup finish.
                while not worker.done():
                    try:
                        await asyncio.shield(worker)
                    except asyncio.CancelledError:
                        continue
                    except Exception:
                        break
                if not worker.cancelled():
                    worker.exception()
                raise
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except DeltaConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except TimeoutError as exc:
            raise HTTPException(status_code=504, detail=str(exc)) from exc
        except Exception as exc:
            logger.error(
                "League rename failed for %s -> %s: %s",
                source_db,
                target_db,
                exc,
                exc_info=True,
            )
            raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if lock_acquired:
            _merge_lock.release()
        _release_delta_publish_slot(publish_token)

    track_event(
        "league_renamed",
        {
            "source_db": source_db,
            "target_db": target_db,
            "operation_id": operation_id,
            "status": result["status"],
        },
    )
    return result


@app.post("/rebuild-league-derived")
async def rebuild_league_derived(request: Request):
    """Recompute one league's derived tables from its persisted full chain."""
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as exc:
        track_event("auth_failed", {"endpoint": "/rebuild-league-derived"})
        raise HTTPException(status_code=401, detail="Unauthorized") from exc

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="request body must be JSON") from exc
    db_name = str(body.get("db_name") or "").strip()
    run_id = str(body.get("run_id") or "").strip()
    if not _DB_NAME_PATTERN.fullmatch(db_name):
        raise HTTPException(status_code=400, detail="invalid league database name")
    if not run_id or len(run_id) > 200:
        raise HTTPException(status_code=400, detail="run_id is required and must be at most 200 characters")
    requested_timeout = body.get("timeout_seconds")
    rebuild_timeout = DERIVED_REBUILD_TIMEOUT_SECONDS
    if requested_timeout is not None:
        try:
            rebuild_timeout = float(requested_timeout)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="invalid derived rebuild timeout") from exc
        if not math.isfinite(rebuild_timeout) or not 10.0 <= rebuild_timeout <= 120.0:
            raise HTTPException(
                status_code=400,
                detail="derived rebuild timeout must be between 10 and 120 seconds",
            )

    database_path = db.get_data_dir() / "___leagues.duckdb"
    publish_token = await _acquire_delta_publish_slot(db_name, run_id)
    lock_acquired = False
    try:
        _update_delta_publish_slot(publish_token, "waiting_merge_lock")
        try:
            await asyncio.wait_for(_merge_lock.acquire(), timeout=DELTA_ADMISSION_TIMEOUT_SECONDS)
            lock_acquired = True
        except TimeoutError as exc:
            raise HTTPException(
                status_code=429, detail="Delta publish server busy; retry later",
                headers={"Retry-After": str(int(math.ceil(DELTA_BUSY_RETRY_AFTER_SECONDS))),
                         "Cache-Control": "no-store"},
            ) from exc
        _start_derived_recovery_progress()
        _update_delta_publish_slot(publish_token, "merging")
        try:
            worker = asyncio.create_task(asyncio.to_thread(
                _rebuild_league_derived_from_sources,
                database_path,
                db_name=db_name,
                run_id=run_id,
                timeout_seconds=rebuild_timeout,
            ))
            try:
                result = await asyncio.shield(worker)
            except asyncio.CancelledError:
                # Cancelling to_thread does not stop SQL. Retain admission and
                # the merge lock until the server-side deadline/cleanup finishes.
                while not worker.done():
                    try:
                        await asyncio.shield(worker)
                    except asyncio.CancelledError:
                        continue
                    except Exception:
                        break
                if not worker.cancelled():
                    worker.exception()
                raise
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except DeltaConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except TimeoutError as exc:
            raise HTTPException(status_code=504, detail=str(exc)) from exc
        except Exception as exc:
            logger.error("Derived recovery failed for %s: %s", db_name, exc, exc_info=True)
            raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if lock_acquired:
            _merge_lock.release()
        _release_delta_publish_slot(publish_token)

    track_event(
        "league_derived_recovered",
        {
            "db_name": db_name,
            "run_id": run_id,
            "status": result["status"],
            "generation": result["generation"],
            "checkpointed": result["checkpointed"],
        },
    )
    return result


@app.post("/repair-matchup-season")
async def repair_matchup_season(request: Request):
    """Rebuild and atomically swap only the reproducible matchup_season table."""
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as exc:
        track_event("auth_failed", {"endpoint": "/repair-matchup-season"})
        raise HTTPException(status_code=401, detail="Unauthorized") from exc

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="request body must be JSON") from exc
    if body.get("confirm") != _MATCHUP_SEASON_REPAIR_CONFIRMATION:
        raise HTTPException(status_code=400, detail="exact matchup_season repair confirmation is required")

    database_path = db.get_data_dir() / "___leagues.duckdb"
    async with _merge_lock:
        try:
            worker = asyncio.create_task(
                asyncio.to_thread(_rebuild_canonical_matchup_season, database_path)
            )
            try:
                result = await asyncio.shield(worker)
            except asyncio.CancelledError:
                # A disconnected caller cannot abandon the live SQL thread or
                # release the sole merge lock while its bounded repair runs.
                while not worker.done():
                    try:
                        await asyncio.shield(worker)
                    except asyncio.CancelledError:
                        continue
                    except Exception:
                        break
                if not worker.cancelled():
                    worker.exception()
                raise
        except TimeoutError as exc:
            raise HTTPException(status_code=504, detail=str(exc)) from exc
        except Exception as exc:
            logger.error("matchup_season one-table repair failed: %s", exc, exc_info=True)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    track_event(
        "matchup_season_repaired",
        {
            "rows": result["rows"],
            "leagues": result["leagues"],
            "league_years": result["league_years"],
            "elapsed_seconds": result["elapsed_seconds"],
        },
    )
    return result


@app.post("/reaggregate-damaged-derived")
async def reaggregate_damaged_derived(request: Request):
    """Quarantine and rebuild exactly the five known damaged aggregates."""
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as exc:
        track_event("auth_failed", {"endpoint": "/reaggregate-damaged-derived"})
        raise HTTPException(status_code=401, detail="Unauthorized") from exc

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="request body must be JSON") from exc
    mode = str(body.get("mode") or "").strip()
    scoped_db_name = str(body.get("db_name") or "").strip() or None
    confirmed_targets = body.get("confirm_targets")
    if confirmed_targets != list(_DAMAGED_DERIVED_TARGETS):
        raise HTTPException(status_code=400, detail="confirm_targets must exactly match the recovery allowlist")
    if mode != "scoped_rebuild":
        raise HTTPException(status_code=400, detail="only one-league scoped_rebuild is supported")
    if not scoped_db_name or not _DB_NAME_PATTERN.fullmatch(scoped_db_name):
        raise HTTPException(status_code=400, detail="scoped_rebuild requires a valid db_name")

    database_path = db.get_data_dir() / "___leagues.duckdb"
    async with _merge_lock:
        _start_derived_recovery_progress()
        try:
            result = await asyncio.to_thread(
                _reaggregate_damaged_derived_from_sources,
                database_path,
                mode=mode,
                db_name=scoped_db_name,
            )
        except ValueError as exc:
            _fail_derived_recovery_progress(exc)
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            _fail_derived_recovery_progress(exc)
            logger.error("Five-table derived recovery failed: %s", exc, exc_info=True)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    track_event(
        "damaged_derived_reaggregated",
        {
            "mode": mode,
            "db_name": scoped_db_name,
            "leagues": result["leagues"],
            "targets": len(_DAMAGED_DERIVED_TARGETS),
        },
    )
    return result


@app.get("/reaggregate-damaged-derived/status")
async def reaggregate_damaged_derived_status():
    """Return in-memory recovery progress without acquiring a DuckDB connection."""
    return _derived_recovery_snapshot()


@app.post("/replace-db")
async def replace_db(
    request: Request,
    file: UploadFile = _FILE_PARAM,
    x_db_name: str = Header(...),
    x_content_sha256: str = Header(None),
):
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/replace-db"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if x_db_name not in ("___leagues", "___ops", "___ops_nfl"):
        raise HTTPException(status_code=400, detail="Invalid db_name")

    # Serialize reuse of the NFL staging filename, including when the caller
    # timed out but the original upload is still finishing on the server.
    lock = _ops_nfl_replace_lock if x_db_name == "___ops_nfl" else nullcontext()
    async with lock:
        return await _replace_db_file(file, x_db_name, x_content_sha256)


async def _replace_db_file(file: UploadFile, x_db_name: str, x_content_sha256: str | None) -> dict:
    logger.info("Starting DB replace: %s", x_db_name)
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    incoming_path = data_dir / f"{x_db_name}.duckdb.incoming"

    # Stream upload to disk
    written = 0
    with open(incoming_path, "wb") as f:
        while chunk := await file.read(1024 * 1024):
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                incoming_path.unlink(missing_ok=True)
                raise HTTPException(status_code=413, detail="File too large (max 5GB)")
            f.write(chunk)

    # Verify checksum if provided
    if x_content_sha256:
        try:
            verify_checksum(incoming_path, x_content_sha256)
        except SwapError as e:
            incoming_path.unlink(missing_ok=True)
            raise HTTPException(status_code=400, detail=str(e)) from e

    # Serialize write operations (replace-db and merge-league share the lock)
    async with _merge_lock:
        live_path = data_dir / f"{x_db_name}.duckdb"
        if (x_db_name == "___ops_nfl" and x_content_sha256 and live_path.is_file()
                and live_path.stat().st_size == written):
            try:
                await asyncio.to_thread(verify_checksum, live_path, x_content_sha256)
            except SwapError:
                pass  # Same length, different verified content.
            else:
                incoming_path.unlink()
                if _state["status"] in {"draining", "recovery_failed"}:
                    await _reopen_pool_after_write(f"{x_db_name} replace recovery")
                    _set_serving_or_ops_writing()
                logger.info("Skipping identical DB replace: %s", x_db_name)
                return {"status": "already_current", "db_name": x_db_name}

        # Drain: wait for in-flight queries to finish
        logger.info("Draining queries (active=%d)", db.get_active_count())
        _state["status"] = "draining"
        elapsed = 0
        while db.get_active_count() > 0 and elapsed < SOFT_DRAIN_TIMEOUT:
            await asyncio.sleep(0.5)
            elapsed += 0.5
        if db.get_active_count() > 0:
            await asyncio.sleep(HARD_DRAIN_TIMEOUT - SOFT_DRAIN_TIMEOUT)

        # Close all pooled connections
        db.close_all()

        # Swap
        try:
            result = atomic_swap(data_dir, x_db_name)
        except SwapError as e:
            await _reopen_pool_after_write("failed DB replace")
            _set_serving_or_ops_writing()
            raise HTTPException(status_code=500, detail=str(e)) from e

        # Reopen pool
        await _reopen_pool_after_write(f"{x_db_name} replace")
        _set_serving_or_ops_writing()
        logger.info("Swap complete: %s", result)
        track_event("db_replaced", {"db_name": x_db_name, "size_mb": round(written / (1024 * 1024), 1)})

    return result


@app.post("/compact-db")
async def compact_db(request: Request, x_db_name: str = Header(...)):
    """Rewrite a database file in place to reclaim free blocks.

    DuckDB frees blocks on DROP but never truncates the file, so a database that
    once held many tables keeps its peak on-disk size. This rebuilds the live
    file from scratch via COPY FROM DATABASE (which copies all schemas, tables,
    and views) into a fresh `.incoming` file, then reuses the same drain +
    atomic_swap + reopen path as /replace-db. No upload required — the compact
    copy is produced server-side from the live file.
    """
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/compact-db"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if x_db_name not in ("___leagues", "___ops", "___ops_nfl"):
        raise HTTPException(status_code=400, detail="Invalid db_name")

    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    live = data_dir / f"{x_db_name}.duckdb"
    incoming = data_dir / f"{x_db_name}.duckdb.incoming"
    incoming_wal = Path(f"{incoming}.wal")

    def _build_compact() -> dict:
        # Clear any stale incoming (e.g. interrupted prior run) so COPY FROM
        # DATABASE targets a fresh, empty file.
        incoming.unlink(missing_ok=True)
        incoming_wal.unlink(missing_ok=True)
        conn = db.connect_database(live, data_dir=data_dir)
        try:
            # The pool is closed during compaction, so this is the only open
            # connection — give it extra threads and memory so the rebuild of
            # wide tables does not crawl single-threaded or spill to temp.
            conn.execute(f"SET threads={COMPACT_THREADS}")
            conn.execute(f"SET memory_limit='{COMPACT_MEMORY_LIMIT}'")
            conn.execute(f"ATTACH '{incoming.as_posix()}' AS compact")
            _interrupting_execute(
                conn,
                f"COPY FROM DATABASE {x_db_name} TO compact",
                step=f"compact {x_db_name}",
                timeout_seconds=COMPACT_TIMEOUT_SECONDS,
            )
            _interrupting_execute(
                conn,
                "CHECKPOINT compact",
                step=f"checkpoint compact {x_db_name}",
                timeout_seconds=COMPACT_TIMEOUT_SECONDS,
            )
            conn.execute("DETACH compact")
        finally:
            conn.close()
        # atomic_swap only renames the bare .incoming file, so the compact copy
        # must be fully checkpointed with no side WAL before the swap.
        incoming_wal.unlink(missing_ok=True)
        return {
            "before_mb": round(live.stat().st_size / (1024 * 1024), 1),
            "after_mb": round(incoming.stat().st_size / (1024 * 1024), 1),
        }

    logger.info("Starting DB compact: %s", x_db_name)
    lock = _ops_nfl_replace_lock if x_db_name == "___ops_nfl" else nullcontext()
    async with lock, _merge_lock:
        _state["status"] = "draining"
        elapsed = 0
        while db.get_active_count() > 0 and elapsed < SOFT_DRAIN_TIMEOUT:
            await asyncio.sleep(0.5)
            elapsed += 0.5
        if db.get_active_count() > 0:
            await asyncio.sleep(HARD_DRAIN_TIMEOUT - SOFT_DRAIN_TIMEOUT)

        db.close_all()

        try:
            sizes = await asyncio.to_thread(_build_compact)
            result = atomic_swap(data_dir, x_db_name)
        except TimeoutError as exc:
            incoming.unlink(missing_ok=True)
            incoming_wal.unlink(missing_ok=True)
            await _reopen_pool_after_write("interrupted DB compact")
            _set_serving_or_ops_writing()
            raise HTTPException(status_code=504, detail=str(exc)) from exc
        except Exception as e:
            incoming.unlink(missing_ok=True)
            incoming_wal.unlink(missing_ok=True)
            await _reopen_pool_after_write("failed DB compact")
            _set_serving_or_ops_writing()
            raise HTTPException(status_code=500, detail=str(e)) from e

        await _reopen_pool_after_write(f"{x_db_name} compact")
        _set_serving_or_ops_writing()
        result.update(sizes)
        logger.info("Compact complete: %s", result)
        track_event("db_compacted", {"db_name": x_db_name, **sizes})

    return result


@app.post("/merge-league")
async def merge_league(
    request: Request,
    file: UploadFile = _FILE_PARAM,
    x_db_name: str = Header(..., description="League db_name (e.g. 'the_league')"),
    x_skip_delete: str | None = Header(None),
):
    """Merge a per-league .duckdb file into ___leagues.

    Accepts a league's local .duckdb file, ATTACHes it, and for each table:
    DELETE existing rows for this db_name, then INSERT new rows.
    This is the legacy whole-file operational rollback path. Current workers
    should prefer /merge-league-delta.
    """
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/merge-league"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if not _DB_NAME_PATTERN.fullmatch(x_db_name):
        raise HTTPException(status_code=400, detail="Invalid db_name")

    logger.info("Starting league merge: %s", x_db_name)
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    leagues_path = data_dir / "___leagues.duckdb"
    incoming_path = data_dir / f"league_upload_{x_db_name}_{time.time_ns()}_{random.randint(100000, 999999)}.duckdb"

    # Stream upload to disk
    written = 0
    with open(incoming_path, "wb") as f:
        while chunk := await file.read(1024 * 1024):
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                incoming_path.unlink(missing_ok=True)
                raise HTTPException(status_code=413, detail="File too large (max 5GB)")
            f.write(chunk)

    logger.info("League file received: %s (%.1f MB)", x_db_name, written / (1024 * 1024))

    # Serialize merge operations — must drain read-only pool first because
    # DuckDB won't allow mixed read-only + read-write connections on same file.
    # The dedicated ___ops connection stays up so frontend queries keep working.
    async with _merge_lock:
        _state["status"] = "draining"
        elapsed_drain = 0
        while db.get_active_count() > 0 and elapsed_drain < SOFT_DRAIN_TIMEOUT:
            await asyncio.sleep(0.5)
            elapsed_drain += 0.5
        db.close_pool()
        _state["status"] = "writing"

        t0 = time.perf_counter()
        skip_delete = str(x_skip_delete or "").strip().lower() in {"1", "true", "yes", "on"}
        try:
            result = await asyncio.to_thread(
                _merge_league_tables,
                leagues_path,
                incoming_path,
                x_db_name,
                skip_delete,
            )
        except Exception as e:
            logger.error("Merge failed for %s: %s", x_db_name, e, exc_info=True)
            track_event("league_merge_failed", {"db_name": x_db_name, "error": type(e).__name__})
            incoming_path.unlink(missing_ok=True)
            db.reopen_pool()
            _set_serving_or_ops_writing()
            raise HTTPException(status_code=500, detail=str(e)) from e

        elapsed = time.perf_counter() - t0
        incoming_path.unlink(missing_ok=True)
        db.reopen_pool()
        _set_serving_or_ops_writing()
        logger.info("Merge complete (%.1fs): %s", elapsed, result)
        track_event(
            "league_merged",
            {
                "db_name": x_db_name,
                "elapsed_seconds": round(elapsed, 2),
                "table_count": len(result.get("tables", {})),
                "size_mb": round(written / (1024 * 1024), 1),
            },
        )

    return result


@app.post("/merge-ops")
async def merge_ops(request: Request, file: UploadFile = _FILE_PARAM):
    """Replace nfl_historical reference tables in ___ops from an uploaded .duckdb bundle.

    The bundle holds the new table(s) (e.g. nfl_player_stats_all, player_nfl_season, player_bio)
    as plain tables -- no db_name tag. Each is swapped into ___ops.nfl_historical via an atomic
    CREATE OR REPLACE. Unlike /replace-db this is per-table, so all other ___ops tables (accounts/
    credentials, franchises, etc.) are preserved, and it never touches ___leagues -- the app stays
    online. This is the supported path for super-table / season-career / bio updates.
    """
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/merge-ops"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if _state["status"] == "starting":
        if not await _wait_for_startup_before_write():
            return _query_busy_response(reason="starting")
    if _state["status"] not in {"serving", "ops_snapshotting"}:
        return _query_busy_response(reason=_state["status"])

    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    incoming_path = data_dir / f"ops_upload_{time.time_ns()}_{random.randint(100000, 999999)}.duckdb"

    written = 0
    with open(incoming_path, "wb") as f:
        while chunk := await file.read(1024 * 1024):
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                incoming_path.unlink(missing_ok=True)
                raise HTTPException(status_code=413, detail="File too large (max 5GB)")
            f.write(chunk)
    logger.info("/merge-ops bundle received: %.1f MB", written / (1024 * 1024))

    t0 = time.perf_counter()
    try:
        result = await asyncio.wait_for(
            asyncio.to_thread(_merge_ops_tables, incoming_path),
            timeout=OPS_MERGE_HARD_EXIT + 30,
        )
    except Exception as e:
        logger.error("/merge-ops failed: %s", e, exc_info=True)
        track_event("ops_merge_failed", {"error": type(e).__name__})
        incoming_path.unlink(missing_ok=True)
        raise HTTPException(status_code=500, detail=str(e)) from e
    finally:
        incoming_path.unlink(missing_ok=True)

    elapsed = time.perf_counter() - t0
    logger.info("/merge-ops complete (%.1fs): %s", elapsed, result)
    track_event(
        "ops_merged",
        {
            "elapsed_seconds": round(elapsed, 2),
            "table_count": len(result.get("tables", {})),
            "size_mb": round(written / (1024 * 1024), 1),
        },
    )
    return result


@app.get("/merge-league-delta/status")
async def merge_league_delta_status(request: Request, db_name: str, bundle_id: str):
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/merge-league-delta/status"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if not _DB_NAME_PATTERN.fullmatch(db_name):
        raise HTTPException(status_code=400, detail="Invalid db_name")
    if not bundle_id:
        raise HTTPException(status_code=400, detail="Missing bundle_id")

    try:
        conn = db.acquire_connection(timeout=5.0)
    except Exception as exc:
        data_dir = Path(os.environ.get("DATA_DIR", "/data"))
        leagues_path = data_dir / "___leagues.duckdb"
        if not leagues_path.exists():
            raise HTTPException(status_code=404, detail={"status": "UNKNOWN_BUNDLE", "code": "unknown_bundle"}) from exc
        conn = db.connect_database(leagues_path, data_dir=data_dir)
        release_to_pool = False
    else:
        release_to_pool = True

    try:
        try:
            row = _delta_state_row(conn, db_name, bundle_id)
        except Exception:
            row = None
        if row is None:
            raise HTTPException(status_code=404, detail={"status": "UNKNOWN_BUNDLE", "code": "unknown_bundle"})
        if row.get("status") in {"RECEIVED", "VALIDATED", "STAGED"}:
            return Response(
                content=json.dumps(row, sort_keys=True, default=str),
                media_type="application/json",
                status_code=202,
            )
        if row.get("status") == "CONFLICT":
            return Response(
                content=json.dumps(row, sort_keys=True, default=str),
                media_type="application/json",
                status_code=409,
            )
        return row
    finally:
        if release_to_pool:
            db.release_connection(conn)
        else:
            conn.close()


@app.post("/merge-league-delta")
async def merge_league_delta(
    request: Request,
    file: UploadFile = _FILE_PARAM,
    x_db_name: str = Header(..., description="League db_name (e.g. 'the_league')"),
    x_bundle_id: str | None = Header(None),
    x_bundle_hash: str | None = Header(None),
):
    try:
        validate_admin_token(get_bearer_token(request))
    except AuthError as e:
        track_event("auth_failed", {"endpoint": "/merge-league-delta"})
        raise HTTPException(status_code=401, detail="Unauthorized") from e

    if not _DB_NAME_PATTERN.fullmatch(x_db_name):
        raise HTTPException(status_code=400, detail="Invalid db_name")

    publish_token: str | None = None
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    leagues_path = data_dir / "___leagues.duckdb"
    incoming_path = data_dir / f"league_delta_{x_db_name}_{time.time_ns()}_{random.randint(100000, 999999)}.tar.gz"
    extract_dir: Path | None = None

    written = 0
    try:
        with open(incoming_path, "wb") as f:
            while chunk := await file.read(1024 * 1024):
                written += len(chunk)
                if written > _DELTA_MAX_UPLOAD_BYTES:
                    raise HTTPException(status_code=413, detail="Delta bundle too large")
                f.write(chunk)

        validation_start = time.perf_counter()
        _update_delta_publish_slot(
            publish_token,
            "validating",
            size_mb=round(written / (1024 * 1024), 2),
        )
        try:
            manifest, extract_dir = await asyncio.to_thread(
                _validate_delta_archive,
                incoming_path,
                db_name=x_db_name,
                expected_bundle_id=x_bundle_id,
                expected_bundle_hash=x_bundle_hash,
            )
        except DeltaValidationError as exc:
            track_event("league_delta_validation_failed", {"db_name": x_db_name, "error": str(exc)[:200]})
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        logger.info(
            "Delta bundle validated for %s: %s tables, %.1f MB in %.2fs",
            x_db_name,
            len(manifest.get("tables", [])),
            written / (1024 * 1024),
            time.perf_counter() - validation_start,
        )

        publish_token = await _acquire_delta_publish_slot(x_db_name, manifest.get("bundle_id") or x_bundle_id)
        lock_wait_start = time.perf_counter()
        _update_delta_publish_slot(
            publish_token,
            "waiting_merge_lock",
            table_count=len(manifest.get("tables", [])),
            size_mb=round(written / (1024 * 1024), 2),
        )
        async with _merge_lock:
            lock_wait_seconds = time.perf_counter() - lock_wait_start
            merge_start = time.perf_counter()
            _update_delta_publish_slot(
                publish_token,
                "merging",
                lock_wait_seconds=round(lock_wait_seconds, 2),
                table_count=len(manifest.get("tables", [])),
                size_mb=round(written / (1024 * 1024), 2),
            )
            try:
                result = await asyncio.to_thread(_merge_delta_bundle, leagues_path, manifest, extract_dir)
            except DeltaConflictError as exc:
                track_event("league_delta_conflict", {"db_name": x_db_name, "bundle_id": manifest.get("bundle_id")})
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except Exception as exc:
                logger.error("Delta merge failed for %s: %s", x_db_name, exc, exc_info=True)
                track_event("league_delta_merge_failed", {"db_name": x_db_name, "error": type(exc).__name__})
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            db.refresh_metadata()
            elapsed = time.perf_counter() - merge_start
            result["merge_seconds"] = round(elapsed, 4)
            result["lock_wait_seconds"] = round(lock_wait_seconds, 4)
            result["server_total_seconds"] = round(time.perf_counter() - validation_start, 4)
            logger.info("Delta merge complete (%.2fs): %s", elapsed, result)
            track_event(
                "league_delta_merged",
                {
                    "db_name": x_db_name,
                    "bundle_id": manifest.get("bundle_id"),
                    "elapsed_seconds": round(elapsed, 2),
                    "lock_wait_seconds": round(lock_wait_seconds, 2),
                    "table_count": result.get("table_count", 0),
                    "size_mb": round(written / (1024 * 1024), 1),
                },
            )
            return result
    finally:
        _release_delta_publish_slot(publish_token)
        incoming_path.unlink(missing_ok=True)
        if extract_dir is not None:
            shutil.rmtree(extract_dir, ignore_errors=True)


def _merge_league_tables(leagues_path: Path, league_path: Path, db_name: str, skip_delete: bool = False) -> dict:
    """Merge a league's tables into ___leagues.duckdb (runs in thread).

    Only merges columns that exist in the target table. If the target table
    doesn't exist yet, creates it from the incoming schema with a db_name
    column prepended. Uses TRY_CAST to handle type mismatches across platforms.
    """
    hard_exit_timer = None
    conn = None
    attached = False

    try:
        conn = db.connect_database(leagues_path, data_dir=db.get_data_dir(), threads=WRITE_DUCKDB_THREADS)
        hard_exit_timer = _start_merge_hard_exit_timer(db_name, None, conn.interrupt)
        conn.execute(f"ATTACH '{league_path}' AS _incoming (READ_ONLY)")
        attached = True

        def qident(name: str) -> str:
            return '"' + str(name).replace('"', '""') + '"'

        def merge_state_ref() -> str:
            return f"{qident(_MERGE_STATE_SCHEMA)}.{qident(_MERGE_STATE_TABLE)}"

        def table_ref_for(table: str) -> str:
            return f"public.{qident(table)}"

        def incoming_ref_for(table: str) -> str:
            return f"_incoming.public.{qident(table)}"

        def target_exists(table: str) -> bool:
            try:
                conn.execute(f"DESCRIBE {table_ref_for(table)}")
                return True
            except Exception:
                return False

        def target_has_db_rows(table: str) -> bool:
            if not target_exists(table):
                return False
            try:
                row = conn.execute(
                    f"SELECT 1 FROM {table_ref_for(table)} WHERE db_name = ? LIMIT 1",
                    [db_name],
                ).fetchone()
                return row is not None
            except Exception as exc:
                logger.warning(
                    "Could not inspect existing rows for fast-path guard %s.%s: %s",
                    db_name,
                    table,
                    exc,
                )
                return True

        def ensure_merge_state_table() -> None:
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {qident(_MERGE_STATE_SCHEMA)}")
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {merge_state_ref()} (
                    db_name VARCHAR,
                    merge_id VARCHAR,
                    status VARCHAR,
                    started_at TIMESTAMP,
                    updated_at TIMESTAMP,
                    table_count INTEGER,
                    error VARCHAR
                )
                """
            )

        def has_prior_merge_state() -> bool:
            row = conn.execute(
                f"SELECT 1 FROM {merge_state_ref()} WHERE db_name = ? LIMIT 1",
                [db_name],
            ).fetchone()
            return row is not None

        def start_merge_state(merge_id: str, table_count: int) -> None:
            conn.execute(f"DELETE FROM {merge_state_ref()} WHERE db_name = ?", [db_name])
            conn.execute(
                f"""
                INSERT INTO {merge_state_ref()}
                    (db_name, merge_id, status, started_at, updated_at, table_count, error)
                VALUES (?, ?, 'running', current_timestamp, current_timestamp, ?, NULL)
                """,
                [db_name, merge_id, table_count],
            )

        def finish_merge_state(status: str, error: str | None = None) -> None:
            conn.execute(
                f"""
                UPDATE {merge_state_ref()}
                SET status = ?,
                    updated_at = current_timestamp,
                    error = ?
                WHERE db_name = ?
                """,
                [status, error, db_name],
            )

        def is_fast_path_sentinel(table: str, incoming_count: int) -> bool:
            lowered = table.lower()
            if any(lowered.startswith(prefix) for prefix in _FAST_PATH_EXCLUDED_PREFIXES):
                return False
            return incoming_count <= _FAST_PATH_SENTINEL_MAX_INCOMING_ROWS

        # Discover tables in the incoming file
        incoming_tables = [
            row[2]
            for row in conn.execute(
                "SELECT database, schema, name FROM (SHOW ALL TABLES) "
                "WHERE database = '_incoming' AND schema = 'public'"
            ).fetchall()
        ]
        incoming_counts = {
            table_name: conn.execute(f"SELECT COUNT(*) FROM {incoming_ref_for(table_name)}").fetchone()[0]
            for table_name in incoming_tables
        }

        ensure_merge_state_table()
        merge_id = f"{int(time.time())}-{random.randint(100000, 999999)}"
        prior_merge_state = has_prior_merge_state()
        requested_skip_delete = skip_delete
        if skip_delete and prior_merge_state:
            logger.warning(
                "Disabling skip delete for %s because a prior merge state exists; retry will replace rows",
                db_name,
            )
            skip_delete = False

        if skip_delete:
            sentinel_tables = [
                table_name
                for table_name in incoming_tables
                if is_fast_path_sentinel(table_name, incoming_counts[table_name])
            ][:_FAST_PATH_SENTINEL_MAX_TABLES]
            for table_name in sentinel_tables:
                if target_has_db_rows(table_name):
                    logger.warning(
                        "Disabling skip delete for %s because existing rows were found in %s; retry will replace rows",
                        db_name,
                        table_name,
                    )
                    skip_delete = False
                    break

        start_merge_state(merge_id, len(incoming_tables))

        merged = {}
        try:
            for table_name in incoming_tables:
                table_start = time.perf_counter()
                table_ref = table_ref_for(table_name)
                incoming_ref = incoming_ref_for(table_name)
                incoming_schema = conn.execute(f"DESCRIBE {incoming_ref}").fetchall()
                incoming_col_types = {row[0]: row[1] for row in incoming_schema}
                incoming_cols = list(incoming_col_types.keys())
                source_cols = [c for c in incoming_cols if c != "db_name"]
                incoming_count = incoming_counts[table_name]
                logger.info("Merging table %s for %s (%s incoming rows)", table_name, db_name, incoming_count)

                # Let DuckDB autocommit each statement. Explicit transactions
                # made the row insert itself quick but pushed all file work into
                # COMMIT, which repeatedly hung the live writer.
                target_table_exists = target_exists(table_name)
                if not target_table_exists:
                    if source_cols:
                        select_cols = ", ".join(qident(c) for c in source_cols)
                        _interrupting_execute(
                            conn,
                            f"CREATE TABLE {table_ref} AS "
                            f"SELECT CAST(NULL AS VARCHAR) AS db_name, {select_cols} "
                            f"FROM {incoming_ref} WHERE FALSE",
                            step=f"create {db_name}.{table_name}",
                        )
                    else:
                        _interrupting_execute(
                            conn,
                            f"CREATE TABLE {table_ref} (db_name VARCHAR)",
                            step=f"create {db_name}.{table_name}",
                        )

                # Build column type map for the target table
                target_col_types = {row[0]: row[1] for row in conn.execute(f"DESCRIBE {table_ref}").fetchall()}

                # Keep the centralized table schema moving with canonical DDL.
                # Older server code silently dropped new incoming columns because it
                # only inserted target-common fields. That broke additions like
                # Yahoo-native player stat columns: local imports had the data, but
                # the live shared table never learned the columns. Add any incoming
                # columns first, then rebuild the target type map.
                missing_cols = [c for c in source_cols if c not in target_col_types]
                if missing_cols:
                    for c in missing_cols:
                        _interrupting_execute(
                            conn,
                            f"ALTER TABLE {table_ref} ADD COLUMN {qident(c)} {incoming_col_types[c]}",
                            step=f"add column {db_name}.{table_name}.{c}",
                        )
                    target_col_types = {row[0]: row[1] for row in conn.execute(f"DESCRIBE {table_ref}").fetchall()}

                # Only insert columns that exist in target
                common_cols = [c for c in source_cols if c in target_col_types]
                insert_cols = ["db_name"] + common_cols

                # Build SELECT expressions with TRY_CAST only when the stored
                # type really differs. For same-type inserts, direct projection
                # keeps tiny first imports from paying unnecessary cast overhead
                # on every column.
                select_exprs = ["? AS db_name"]
                for c in common_cols:
                    target_type = target_col_types[c]
                    incoming_type = incoming_col_types.get(c)
                    if incoming_type and incoming_type.upper() == target_type.upper():
                        select_exprs.append(qident(c))
                    else:
                        select_exprs.append(f"TRY_CAST({qident(c)} AS {target_type}) AS {qident(c)}")

                if skip_delete:
                    logger.info("Skipping delete for first centralized import of %s.%s", db_name, table_name)
                else:
                    delete_start = time.perf_counter()
                    _interrupting_execute(
                        conn,
                        f"DELETE FROM {table_ref} WHERE db_name = ?",
                        [db_name],
                        step=f"delete {db_name}.{table_name}",
                    )
                    logger.info(
                        "Deleted old rows from %s for %s in %.2fs",
                        table_name,
                        db_name,
                        time.perf_counter() - delete_start,
                    )
                insert_start = time.perf_counter()
                _interrupting_execute(
                    conn,
                    f"INSERT INTO {table_ref} ("
                    + ", ".join(qident(c) for c in insert_cols)
                    + ") SELECT "
                    + ", ".join(select_exprs)
                    + f" FROM {incoming_ref}",
                    [db_name],
                    step=f"insert {db_name}.{table_name}",
                )
                logger.info(
                    "Inserted and committed %s rows into %s for %s in %.2fs",
                    incoming_count,
                    table_name,
                    db_name,
                    time.perf_counter() - insert_start,
                )
                logger.info(
                    "Merged table %s for %s in %.2fs",
                    table_name,
                    db_name,
                    time.perf_counter() - table_start,
                )
                merged[table_name] = incoming_count
        except Exception as exc:
            finish_merge_state("failed", f"{type(exc).__name__}: {exc}")
            raise

        _checkpoint_after_merge(
            conn,
            leagues_path,
            reason=f"legacy merge {db_name}",
            hard_exit_timer=hard_exit_timer,
        )
        finish_merge_state("complete")

    finally:
        if hard_exit_timer is not None:
            hard_exit_timer.cancel()
        if conn is not None:
            if attached:
                try:
                    conn.execute("DETACH _incoming")
                except Exception as exc:
                    logger.warning("Failed to detach incoming league DB for %s: %s", db_name, exc)
            conn.close()

    return {
        "status": "merged",
        "db_name": db_name,
        "tables": merged,
        "skip_delete_requested": requested_skip_delete,
        "skip_delete_used": skip_delete,
    }
