#!/usr/bin/env python3
"""
Robust, resumable, operationally aware uploader for large local files to S3.

Behavior overview
=================
* Files < 250 MiB, upload with a single PUT Object
* Files >= 250 MiB, upload with 50 MiB multipart chunks
* Upload progress and state persist in a human-readable YAML file (`upload_status.yaml`)
* Supports dry-run and cleanup modes
* Emits detailed progress, percentage, and ETA after each successful operation
* Uses the default boto3 credential discovery chain
"""

from __future__ import annotations

import argparse
import fnmatch
import io
import logging
import math
import os
import re
import signal
import sys
import threading
import time
from collections import deque
from concurrent.futures import (
    FIRST_COMPLETED,
    CancelledError,
    ThreadPoolExecutor,
    as_completed,
    wait,
)
from datetime import datetime, timedelta
from datetime import time as _dtime
from pathlib import Path
from typing import IO, Any

import boto3
import botocore.client
import botocore.config
import yaml

args: argparse.Namespace
CancelEvent = threading.Event
CANCEL_EVENT: CancelEvent = threading.Event()

# Constants
ONE_K = 1024
ONE_M = ONE_K * ONE_K
ONE_G = ONE_M * ONE_K
MULTIPART_PART_SIZE: int = 250 * ONE_M  # 250 MiB
SINGLE_PART_THRESHOLD: int = MULTIPART_PART_SIZE
RATE_CALCULATION_WINDOW_MINUTES: int = 5  # minutes of history for rate calc
DEFAULT_RATE_LIMIT_BYTES_PER_SEC = 8 * ONE_M
UNLIMITED_RATE_BYTES_PER_SEC = 100 * ONE_M
MIN_CHUNK_SLEEP_TIME_SECONDS = 0.05

# Checksum algorithm requested from Amazon S3
# CHECKSUM_ALGO picks the algorithm or disables integrity
# "SHA256", "CRC32C", "CRC64", … or None to turn it off completely
CHECKSUM_ALGO: str | None
CHECKSUM_ALGO = "SHA256"
CHECKSUM_ALGO = None  # Disable data integrity

# Typing helpers
StatusDict = dict[str, Any]


# ------------------------------------------------------------------------------
# Logging configuration
# ------------------------------------------------------------------------------


def configure_logging(level: str = "DEBUG", dry_run: bool = False) -> None:
    # If in dry-run mode, prefix all messages with "DRY-RUN"
    log_format = "%(asctime)s.%(msecs)03d | %(levelname)s | %(funcName)s | %(lineno)4d | %(message)s"
    if dry_run:
        log_format = f"DRY-RUN | {log_format}"

    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format=log_format,
        datefmt="%Y-%m-%d %H:%M:%S",
    )


# ------------------------------------------------------------------------------
# YAML status helpers
# ------------------------------------------------------------------------------


def show_status(status_file_path: Path) -> None:
    """
    Print the status of the upload to the console.

    Args:
        status_file_path: The path to the status file.
    """
    logging.info(f"Showing status for {status_file_path}")
    status = load_status_file(status_file_path)
    if not status:
        logging.info("No status file found or file is empty")
        return

    # header
    print(f"{'File':<50} {'Size (GiB)':>11} {'Status':>11} {'Done (GiB)':>11} %{'':>5}")

    for key, meta in sorted(status.items()):
        size = meta.get("size", 0)
        uploaded = meta.get("uploaded_bytes", 0)
        status = meta.get("status", "pending")
        pct = (uploaded / size * 100) if size else 0.0
        print(
            f"{key:<50} {size / ONE_G:11.1f} {status:>11} {uploaded / ONE_G:11.1f} {pct:6.2f}"
        )
    return


def load_status_file(path: Path) -> StatusDict:
    """
    Load the status of the upload from a file.

    Args:
        path: The path to the status file.
    """
    # Try primary file
    if path.exists():
        try:
            with path.open("r", encoding="utf-8") as f:
                loaded = yaml.safe_load(f) or {}
                return loaded
        except Exception as exc:  # noqa: BLE001
            logging.warning("Failed to read status file %s: %s", path, exc)

    # Fallback to temp file if present
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    if tmp_path.exists():
        try:
            logging.info("Attempting to recover status from %s", tmp_path)
            with tmp_path.open("r", encoding="utf-8") as f:
                loaded = yaml.safe_load(f) or {}
                return loaded
        except Exception as exc:  # noqa: BLE001
            logging.warning("Failed to read temp status file %s: %s", tmp_path, exc)

    return {}


def save_status_file(status: StatusDict, path: Path) -> None:
    """
    Save the status of the upload to a file.

    Args:
        status: The status of the upload.
        path: The path to the status file.
    """
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        yaml.safe_dump(status, f, sort_keys=False)
        f.flush()
        try:
            os.fsync(f.fileno())
        except OSError:
            # Some filesystems may not support fsync; ignore
            pass
    # Atomic replace so either old or new file is intact
    os.replace(tmp_path, path)


def init_file_entry(status: StatusDict, file_name: str, size: int) -> None:
    """
    Initialize the status of a file.

    Args:
        status: The status of the upload.
        file_name: The key of the file.
        size: The size of the file.
    """
    if file_name not in status:
        status[file_name] = {
            "size": size,
            "uploaded_bytes": 0,
            "status": "pending",
        }


def bytes_already_uploaded(
    pending_files: list[Path], status: StatusDict, root: Path
) -> int:
    """
    Return the number of bytes already uploaded for the pending files.

    Args:
        pending_files: The list of pending files.
        status: The status of the upload.
        root: The root directory of the upload.
    """
    total = 0
    for p in pending_files:
        entry = status[str(p.relative_to(root).as_posix())]
        total += entry.get("uploaded_bytes", 0)
    return total


def add_to_dict_if(dest: dict[str, str], key: str, value: str | None) -> None:
    """
    Add a key to a dictionary only if the value is truthy.
    """
    if value:
        dest[key] = value


# --------------------------------------------------------------------------
# Progress / ETA helpers
# --------------------------------------------------------------------------


class ProgressTracker:
    def __init__(self, total_bytes: int, initial_uploaded: int = 0) -> None:
        self.total_bytes = total_bytes
        self.uploaded_bytes = initial_uploaded
        self.start_time = datetime.now()

        self._history: deque[tuple[datetime, int]] = deque()
        # seed history so the first rate calculation is sane
        self._history.append((self.start_time, self.uploaded_bytes))
        self._lock = threading.Lock()

    # ----------------------------- internals ------------------------------

    def _trim_history(self, now: datetime) -> None:
        """Discard samples older than RATE_CALCULATION_WINDOW_MINUTES."""
        cutoff = now - timedelta(minutes=RATE_CALCULATION_WINDOW_MINUTES)
        while len(self._history) > 1 and self._history[0][0] < cutoff:
            self._history.popleft()

    def _current_rate(self) -> float:
        """
        Return bytes‑per‑second averaged over either
        * the full elapsed time (until the window fills), or
        * the most recent RATE_CALCULATION_WINDOW_MINUTES.
        """
        now = datetime.now()
        with self._lock:
            self._trim_history(now)
            first_ts, first_bytes = self._history[0]
            age = (now - first_ts).total_seconds()
            if age == 0:  # pathological edge
                return 0.0
            bytes_delta = self.uploaded_bytes - first_bytes
            return bytes_delta / age

    # ------------------------------ updates -------------------------------

    def update(self, delta: int) -> None:
        """Advance counters and record a history sample."""
        with self._lock:
            self.uploaded_bytes += delta
            self._history.append((datetime.now(), self.uploaded_bytes))

    # -------------------------- remaining time ----------------------------

    def time_remaining(self, completed: int, total: int) -> str:
        """Return HH:MM:SS remaining, based on rolling‑window job rate."""
        if completed == 0:
            return "--:--:--"
        rate = self._current_rate()
        remaining = (total - completed) / rate if rate else 0
        return str(timedelta(seconds=int(remaining)))

    def time_remaining_total(self) -> str:
        """Remaining time for the whole job."""
        return self.time_remaining(self.uploaded_bytes, self.total_bytes)

    # ------------------------------ ETA -----------------------------------

    def estimated_completion_time(self, completed: int, total: int) -> str:
        """Return expected finish time as 'Weekday HH:MM'."""
        if completed == 0:
            return "-- --- --:--"
        rate = self._current_rate()
        remaining = (total - completed) / rate if rate else 0
        eta_dt = datetime.now() + timedelta(seconds=int(remaining))
        return eta_dt.strftime("%A %H:%M")

    def eta_total(self) -> str:
        """ETA for the whole job."""
        return self.estimated_completion_time(self.uploaded_bytes, self.total_bytes)


# ------------------------------------------------------------------------------
# S3 upload helpers
# ------------------------------------------------------------------------------


def is_in_unlimited_span(unlimited_span: tuple[_dtime, _dtime] | None) -> bool:
    """
    Return True when *now* is inside the span [start, end),
    correctly handling spans that cross midnight (end < start).
    """
    if not unlimited_span:
        # There is no unlimited span, so we are not in it
        return False

    now = datetime.now().time()
    start, end = unlimited_span

    if start <= end:  # normal case, same day
        in_span = start <= now < end
    else:
        in_span = now >= start or now < end  # crosses midnight

    return in_span


def upload_small_file(
    s3_client: botocore.client.BaseClient,
    bucket: str,
    file_name: str,
    path: Path,
    status: StatusDict,
    progress: ProgressTracker,
    dry_run: bool,
    status_file: Path,
) -> None:
    """
    Upload a small file to S3.

    Args:
        s3_client: The S3 client.
        bucket: The bucket to upload the file to.
        key: The key of the file.
    """
    size = path.stat().st_size

    if dry_run:
        # simulate network latency: none, but walk the same state changes
        logging.debug(f"DRY-RUN simulate small upload for {file_name}")
    else:
        logging.debug(f"Uploading small file {file_name}")
        extra = {
            "ACL": "private",
            "StorageClass": args.storage_class,
        }
        add_to_dict_if(extra, "ChecksumAlgorithm", CHECKSUM_ALGO)

        s3_client.upload_file(
            Filename=str(path),
            Bucket=bucket,
            Key=file_name,
            ExtraArgs=extra,
        )
    status[file_name]["status"] = "completed"
    status[file_name]["uploaded_bytes"] = size
    progress.update(size)
    save_status_file(status, status_file)

    log_file_progress(file_name, size, size, progress, None, None, False)


def upload_large_file(
    s3_client: botocore.client.BaseClient,
    bucket: str,
    file_name: str,
    path: Path,
    status: StatusDict,
    progress: ProgressTracker,
    dry_run: bool,
    status_file: Path,
    rate_limit_bytes_per_sec: int,
    unlimited_span: tuple[_dtime, _dtime] | None = None,
    min_sleep_seconds: float = MIN_CHUNK_SLEEP_TIME_SECONDS,
    no_throttle: bool = False,
    throttle_debug: bool = False,
    concurrency: int = 1,
    cancel_event: CancelEvent | None = None,
) -> None:
    """
    Upload a large file to S3, streaming each part through a ThrottledReader
    that smooths bandwidth without changing the 250 MiB part granularity.
    """
    entry = status[file_name]
    size = entry["size"]
    part_count = math.ceil(size / MULTIPART_PART_SIZE)
    uploaded_parts = entry.get("parts", {})
    file_uploaded = entry.get("uploaded_bytes", 0)

    # Create or reuse multipart upload
    if entry.get("upload_id") is None:
        if dry_run:
            upload_id = f"dry-run-{int(datetime.now().timestamp())}"
            logging.debug(f"Create fake multipart upload {file_name} id={upload_id}")
        else:
            logging.debug(f"Initiating multipart upload for {file_name}")
            create_kwargs = {
                "Bucket": bucket,
                "Key": file_name,
                "StorageClass": args.storage_class,
            }
            add_to_dict_if(create_kwargs, "ChecksumAlgorithm", CHECKSUM_ALGO)
            upload_id = s3_client.create_multipart_upload(**create_kwargs)["UploadId"]
        entry["upload_id"] = upload_id
        entry["parts"] = {}
        save_status_file(status, status_file)

    upload_id = entry["upload_id"]
    parts_to_upload = [n for n in range(1, part_count + 1) if n not in uploaded_parts]
    status_lock = threading.Lock()

    def _upload_one(part_number: int) -> None:
        nonlocal file_uploaded
        offset = (part_number - 1) * MULTIPART_PART_SIZE
        part_size = min(MULTIPART_PART_SIZE, size - offset)
        currently_in_unlimited_span = is_in_unlimited_span(unlimited_span)
        if dry_run:
            time.sleep(0.1)
            etag = f"dry-run-etag-{part_number}"
        else:
            with path.open("rb", buffering=4 * ONE_M) as f:
                f.seek(offset)
                reader = ThrottledReader(
                    f,
                    max_bytes=part_size,
                    rate_limit_bytes_per_sec=rate_limit_bytes_per_sec,
                    in_unlimited_span=currently_in_unlimited_span,
                    min_sleep_seconds=min_sleep_seconds,
                    no_throttle=no_throttle,
                    debug_throttle=throttle_debug,
                    cancel_event=cancel_event,
                )
                resp = s3_client.upload_part(
                    Bucket=bucket,
                    Key=file_name,
                    PartNumber=part_number,
                    UploadId=upload_id,
                    Body=reader,
                    ContentLength=part_size,
                    **({"ChecksumAlgorithm": CHECKSUM_ALGO} if CHECKSUM_ALGO else {}),
                )
                etag = resp["ETag"]

        with status_lock:
            entry["parts"][part_number] = etag
            file_uploaded_local = entry.get("uploaded_bytes", 0) + part_size
            entry["uploaded_bytes"] = file_uploaded_local
            save_status_file(status, status_file)
            progress.update(part_size)

        log_file_progress(
            file_name,
            file_uploaded_local,
            size,
            progress,
            part_number,
            part_count,
            currently_in_unlimited_span,
        )

    if parts_to_upload:
        workers = max(1, int(concurrency))
        logging.info(
            "Uploading %d parts with concurrency=%d", len(parts_to_upload), workers
        )
        executor = ThreadPoolExecutor(max_workers=workers)
        try:
            futures = [executor.submit(_upload_one, n) for n in parts_to_upload]
            pending = set(futures)
            while pending:
                # Interrupt quickly on cancellation
                if cancel_event is not None and cancel_event.is_set():
                    for f in pending:
                        f.cancel()
                    try:
                        s3_client.close()
                    except Exception:  # noqa: BLE001
                        pass
                    # Do not block here, raise to unwind
                    executor.shutdown(wait=False, cancel_futures=True)
                    raise UploadCancelled("Cancelled")

                done, pending = wait(pending, timeout=0.5)
                for d in done:
                    # Propagate exceptions early
                    d.result()
        finally:
            # Ensure threads are reclaimed
            try:
                executor.shutdown(wait=True, cancel_futures=True)
            except Exception:  # noqa: BLE001
                pass

    if dry_run:
        logging.debug(f"Complete multipart upload for {file_name}")
    else:
        part_info = {
            "Parts": [
                {"PartNumber": n, "ETag": e} for n, e in sorted(entry["parts"].items())
            ]
        }
        complete_kwargs = {
            "Bucket": bucket,
            "Key": file_name,
            "UploadId": upload_id,
            "MultipartUpload": part_info,
        }
        add_to_dict_if(complete_kwargs, "ChecksumAlgorithm", CHECKSUM_ALGO)
        s3_client.complete_multipart_upload(**complete_kwargs)

    entry["status"] = "completed"
    save_status_file(status, status_file)


def log_file_progress(
    file_name: str,
    file_uploaded: int,
    file_size: int,
    progress: ProgressTracker,
    part_number: int | None,
    part_count: int | None,
    currently_in_unlimited_span: bool,
) -> None:
    """
    Log the progress of the upload, including effective bytes per second.
    """
    file_pct = file_uploaded / file_size * 100
    total_pct = progress.uploaded_bytes / progress.total_bytes * 100

    file_remaining = progress.time_remaining(file_uploaded, file_size)
    file_eta = progress.estimated_completion_time(file_uploaded, file_size)
    total_remaining = progress.time_remaining_total()
    total_eta = progress.eta_total()

    effective_rate = progress._current_rate()

    part_text = f"{part_number}/{part_count}" if part_number and part_count else ""
    logging.info(
        f'FILE "{file_name}" {part_text} {file_pct:.2f}% '
        f"{file_remaining} left, {file_eta} ETA | "
        f"JOB {total_pct:.2f}% {total_remaining} left, {total_eta} ETA | "
        f"Rate: {effective_rate / (ONE_M):.2f} MiB/s"
        + (" +" if currently_in_unlimited_span else " -")
    )


# ------------------------------------------------------------------------------
# Cleanup helper
# ------------------------------------------------------------------------------


def cleanup_multipart_uploads(
    s3_client: botocore.client.BaseClient,
    bucket: str,
    local_keys: set[str],
    dry_run: bool,
) -> None:
    """
    Abort multipart uploads for keys not present locally.

    Args:
        s3_client: The S3 client.
        bucket: The bucket to scan for stale multipart uploads.
        local_keys: The keys of the files that are present locally.
    """
    logging.info(f"Scanning bucket {bucket} for stale multipart uploads")
    paginator = s3_client.get_paginator("list_multipart_uploads")
    aborted = 0

    for page in paginator.paginate(Bucket=bucket):
        for upload in page.get("Uploads", []):
            key = upload["Key"]
            upload_id = upload["UploadId"]
            if key not in local_keys:
                logging.info(f"Aborting stale upload {key} (UploadId {upload_id})")
                if dry_run:
                    logging.info(
                        f"DRY-RUN aborting stale upload {key} (UploadId {upload_id})"
                    )
                else:
                    s3_client.abort_multipart_upload(
                        Bucket=bucket,
                        Key=key,
                        UploadId=upload_id,
                    )
                aborted += 1

    if aborted == 0:
        logging.info("No stale multipart uploads found")
    else:
        logging.info(f"Finished cleanup, {aborted} multipart uploads aborted")


# ------------------------------------------------------------------------------
# Job planner
# ------------------------------------------------------------------------------


def collect_files(
    root: Path,
    recursive: bool,
    include_pat: str,
    exclude_pats: list[str],
) -> list[Path]:
    """
    Return all files under *root* that match *include_pat* and
    do **not** match any pattern in *exclude_pats*.
    """
    iterator = (
        root.rglob(include_pat or "*") if recursive else root.glob(include_pat or "*")
    )
    files: list[Path] = []

    for path in iterator:
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        if any(fnmatch.fnmatch(rel, pat) for pat in exclude_pats):
            continue
        files.append(path)

    return sorted(files)


def prepare_job(
    directory: Path,
    status_path: Path,
    recursive: bool,
    include_pat: str,
    exclude_pats: list[str],
) -> tuple[list[Path], StatusDict]:
    """
    Build the pending‑file list, applying include/exclude filters.
    """
    logging.info(f"Gathering file list for {directory}")
    all_files = collect_files(directory, recursive, include_pat, exclude_pats)

    status = load_status_file(status_path)
    for file_path in all_files:
        file_name = str(file_path.relative_to(directory).as_posix())
        init_file_entry(status, file_name, file_path.stat().st_size)

    # Include only files matching the specifier, even if
    # there are other unfinished files in the status file
    pending_files = sorted(
        directory / key
        for key, meta in status.items()
        if meta["status"] != "completed" and key in [f.name for f in all_files]
    )
    return pending_files, status


def summarize_plan(
    pending_files: list[Path],
    status: StatusDict,
    directory: Path,
) -> tuple[int, int]:
    """
    Summarize the plan for the upload.

    Args:
        pending_files: The files that are pending upload.
        status: The status of the upload.
        directory: The directory to upload.
    """
    total_bytes = sum(
        status[str(f.relative_to(directory).as_posix())]["size"] for f in pending_files
    )
    return len(pending_files), total_bytes


# ------------------------------------------------------------------------------
# Main
# ------------------------------------------------------------------------------


def _install_signal_handlers(cancel_event: CancelEvent) -> None:
    def _on_signal(signum, frame) -> None:  # type: ignore[no-untyped-def]
        logging.warning("Signal %s received, cancelling...", signum)
        cancel_event.set()
        # Cooperative cancellation: do not raise here, let loops exit

    signals_to_handle = [signal.SIGINT, signal.SIGTERM]
    # Windows console break support
    sigbreak = getattr(signal, "SIGBREAK", None)
    if sigbreak is not None:
        signals_to_handle.append(sigbreak)

    for sig in signals_to_handle:
        try:
            signal.signal(sig, _on_signal)
        except Exception:  # noqa: BLE001
            pass


def main() -> None:
    """
    Main function.
    """
    global args
    parser = argparse.ArgumentParser(description="Upload a directory tree to S3")
    parser.add_argument("--bucket", required=False, help="Destination S3 bucket name")
    parser.add_argument("--directory", required=False, help="Local directory to upload")
    parser.add_argument(
        "--log-level",
        default="DEBUG" if "--dry-run" in sys.argv else "INFO",
        help="Logging level (DEBUG, INFO, WARNING...)",
    )
    parser.add_argument(
        "--storage-class",
        default="STANDARD",
        choices=[
            "STANDARD",
            "STANDARD_IA",
            "INTELLIGENT_TIERING",
            "GLACIER",
            "DEEP_ARCHIVE",
        ],
        help="S3 storage class for new objects",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simulate uploads and update status without touching S3",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Abort multipart uploads for keys not present locally",
    )
    parser.add_argument(
        "--recursive",
        action="store_true",
        help="Recurse into sub‑directories when gathering files",
    )
    parser.add_argument(
        "--include",
        default="*",
        metavar="GLOB",
        help="Glob pattern to include (default: '*')",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="GLOB",
        help="Glob pattern(s) to exclude; can be given multiple times",
    )
    parser.add_argument(
        "--list-files",
        action="store_true",
        help="Show the final list of files to upload, then continue",
    )
    parser.add_argument(
        "-S",
        "--show-status",
        action="store_true",
        help="List the current status of each tracked file and exit",
    )
    parser.add_argument(
        "-L",
        "--limit",
        type=float,
        metavar="MiB",
        help="Bandwidth limit in MiB/s (default: %(default)s)",
    )
    parser.add_argument(
        "-U",
        "--unlimited-span",
        metavar="HH:MM-HH:MM",
        help="Disable throttling during this time window, "
        "e.g., 07:00-22:45 or 22:45-07:00",
    )
    parser.add_argument(
        "--min-sleep",
        type=float,
        default=MIN_CHUNK_SLEEP_TIME_SECONDS,
        metavar="SECONDS",
        help="Minimum sleep per read in seconds. Set 0 to disable base sleep.",
    )
    parser.add_argument(
        "--no-throttle",
        action="store_true",
        help="Disable throttling entirely.",
    )
    parser.add_argument(
        "--throttle-debug",
        action="store_true",
        help="Emit periodic throttling internals at DEBUG level.",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=4,
        metavar="N",
        help="Number of parts to upload in parallel (multipart only).",
    )
    parser.add_argument(
        "--accelerate",
        action="store_true",
        help="Use S3 Transfer Acceleration endpoint (bucket must have it enabled).",
    )
    parser.add_argument(
        "--dualstack",
        action="store_true",
        help="Use S3 dualstack (IPv6) endpoint.",
    )
    parser.add_argument(
        "--max-pool-connections",
        type=int,
        default=64,
        metavar="N",
        help="Max HTTP connections in the botocore pool.",
    )

    # Parse arguments
    args = parser.parse_args()
    configure_logging(args.log_level, args.dry_run)
    _install_signal_handlers(CANCEL_EVENT)

    # Handle the ‑L/‑‑limit value (MiB/s) argument
    if args.no_throttle:
        rate_limit_bps = UNLIMITED_RATE_BYTES_PER_SEC
        logging.info("Throttling disabled")
    elif args.limit is None:
        # User did not pass -L/--limit
        rate_limit_bps = DEFAULT_RATE_LIMIT_BYTES_PER_SEC
        logging.warning(
            "No bandwidth limit specified, using default (pass -L/--limit to override)",
        )
    else:
        # User supplied a value
        if args.limit < 0:
            logging.error("Bandwidth limit must be non-negative")
            sys.exit(2)
        if args.limit == 0:
            # Treat 0 as an alias for no throttling
            rate_limit_bps = UNLIMITED_RATE_BYTES_PER_SEC
            args.no_throttle = True
            logging.info("Limit set to 0 MiB/s, throttling disabled")
        else:
            rate_limit_bps = int(args.limit * ONE_M)
    logging.info(
        "Throttle config: limit=%.2f MiB/s, min-sleep=%.3fs, no-throttle=%s",
        rate_limit_bps / ONE_M,
        args.min_sleep,
        args.no_throttle,
    )

    # Parse (optional) unlimited‑span
    unlimited_span: tuple[_dtime, _dtime] | None = None
    if args.unlimited_span:
        try:
            unlimited_span = _parse_time_span(args.unlimited_span)
            logging.info(
                "Unlimited bandwidth between %s and %s",
                args.unlimited_span.split("-")[0],
                args.unlimited_span.split("-")[1],
            )
        except ValueError as exc:
            logging.error("%s", exc)
            sys.exit(2)

    # Other argument sanity checks
    if not (args.show_status or args.cleanup) and not args.bucket:
        logging.error("Bucket is required")
        return
    if not args.cleanup and not args.directory:
        logging.error("Directory is required")
        return

    # Initialize the status file paths
    # Get root directory and create the status file path
    root_dir = Path(args.directory).expanduser().resolve()
    if not root_dir.is_dir():
        logging.error(
            f"Specified directory {root_dir} does not exist or is not a directory"
        )
        sys.exit(1)

    status_file_name: str = (
        "upload_status.yaml" if not args.dry_run else "upload_status_dry_run.yaml"
    )

    status_file_path = (root_dir / status_file_name).resolve()
    if args.show_status:
        # Show the status of the upload
        show_status(status_file_path)
        return

    # Initialize S3 client
    config = botocore.config.Config(
        retries={
            "mode": "adaptive",  # adaptive == exponential back‑off + client‑side rate limiting
            "max_attempts": 10,  # bump from AWS default (3 or 4)
        },
        connect_timeout=10,  # seconds
        read_timeout=60,
        max_pool_connections=args.max_pool_connections,
        s3={
            "use_accelerate_endpoint": args.accelerate,
            "use_dualstack_endpoint": args.dualstack,
        },
    )

    s3_client = boto3.client("s3", config=config)

    # Prepare the job
    pending_files, status = prepare_job(
        root_dir,
        status_file_path,
        recursive=args.recursive,
        include_pat=args.include,
        exclude_pats=args.exclude,
    )
    pending_count, pending_bytes = summarize_plan(pending_files, status, root_dir)

    if args.list_files:
        logging.info("Files to be uploaded:")
        for i, p in enumerate(pending_files):
            logging.info(f'  {i + 1}. "{p.relative_to(root_dir).as_posix()}"')
        # continue with normal processing

    if args.cleanup:
        # Cleanup multipart uploads
        cleanup_multipart_uploads(
            s3_client,
            args.bucket,
            {str(p.relative_to(root_dir).as_posix()) for p in pending_files},
            args.dry_run,
        )
        return

    if pending_count == 0 and not args.cleanup:
        logging.info("All files already uploaded, exiting")
        return

    if pending_count == 0:
        logging.info("No pending uploads, exiting")
        return

    logging.info(
        f"Starting upload, {pending_count} pending files, "
        f"{pending_bytes / ONE_G:,.2f} GiB total"
    )

    # Initialize progress tracker
    already_done = bytes_already_uploaded(pending_files, status, root_dir)
    progress = ProgressTracker(pending_bytes, initial_uploaded=already_done)

    # Upload files
    for local_path in pending_files:
        file_name = str(local_path.relative_to(root_dir).as_posix())
        file_size = local_path.stat().st_size

        try:
            if file_size < SINGLE_PART_THRESHOLD:
                upload_small_file(
                    s3_client,
                    args.bucket,
                    file_name,
                    local_path,
                    status,
                    progress,
                    args.dry_run,
                    status_file_path,
                )
            else:
                upload_large_file(
                    s3_client,
                    args.bucket,
                    file_name,
                    local_path,
                    status,
                    progress,
                    args.dry_run,
                    status_file_path,
                    rate_limit_bytes_per_sec=rate_limit_bps,
                    unlimited_span=unlimited_span,
                    min_sleep_seconds=args.min_sleep,
                    no_throttle=args.no_throttle,
                    throttle_debug=args.throttle_debug,
                    concurrency=args.concurrency,
                    cancel_event=CANCEL_EVENT,
                )
        except UploadCancelled:
            logging.warning("Cancelled by user")
            save_status_file(status, status_file_path)
            return
        except Exception:  # noqa: BLE001
            logging.exception(f"Upload failed for {file_name}, will retry on next run")
            save_status_file(status, status_file_path)
            raise

    if not args.dry_run:
        logging.info("All uploads completed successfully")
    else:
        logging.info("Completed, status file reflects simulated uploads")


class ThrottledReader:
    """
    Wrap a file‑like object, enforce a max read rate, and remain fully seekable
    so botocore can rewind the stream on retries.
    """

    def __init__(
        self,
        fp: IO[bytes],
        max_bytes: int,
        rate_limit_bytes_per_sec: int,
        in_unlimited_span: bool,
        min_sleep_seconds: float = MIN_CHUNK_SLEEP_TIME_SECONDS,
        no_throttle: bool = False,
        debug_throttle: bool = False,
        cancel_event: CancelEvent | None = None,
    ) -> None:
        self.fp = fp
        self.start_offset = fp.tell()
        self.max_bytes = max_bytes
        self.pos = 0

        self.rate_limit_bytes_per_sec = rate_limit_bytes_per_sec
        self.bytes_sent = 0
        self.when_started = time.perf_counter()
        self.in_unlimited_span: bool = in_unlimited_span
        self.min_sleep_seconds: float = max(0.0, float(min_sleep_seconds))
        self.no_throttle: bool = bool(no_throttle)
        self.debug_throttle: bool = bool(debug_throttle)
        self._last_debug_log_ts = time.perf_counter()
        self.cancel_event = cancel_event

    # ------------------------------------------------------------------ reading

    def read(self, size: int = -1) -> bytes:
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise UploadCancelled("Cancelled")
        if self.max_bytes is not None:
            size = min(size if size > 0 else self.max_bytes, self.max_bytes - self.pos)

        chunk = self.fp.read(size)
        chunk_len = len(chunk)
        if chunk_len == 0:
            return chunk

        self.pos += chunk_len

        # Throttling
        # No sleeping when throttling is disabled or within an unlimited span
        if self.no_throttle or self.in_unlimited_span:
            return chunk

        # Normal throttling path
        self.bytes_sent += chunk_len
        elapsed = time.perf_counter() - self.when_started
        expected = self.bytes_sent / self.rate_limit_bytes_per_sec
        sleep_time = max(self.min_sleep_seconds, expected - elapsed)
        if self.debug_throttle and logging.getLogger().isEnabledFor(logging.DEBUG):
            now_perf = time.perf_counter()
            if now_perf - self._last_debug_log_ts >= 1.0:
                logging.debug(
                    "throttle: chunk=%dB, elapsed=%.3fs, expected=%.3fs, sleep=%.3fs, bytes_sent=%d",
                    chunk_len,
                    elapsed,
                    expected,
                    sleep_time,
                    self.bytes_sent,
                )
                self._last_debug_log_ts = now_perf
        if sleep_time > 0:
            time.sleep(sleep_time)
        return chunk

    # ------------------------------------------------------------------ seeking

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            new_pos = offset
        elif whence == io.SEEK_CUR:
            new_pos = self.pos + offset
        elif whence == io.SEEK_END:
            if self.max_bytes is None:
                raise OSError("SEEK_END not supported without max_bytes")
            new_pos = self.max_bytes + offset
        else:
            raise ValueError("invalid whence")

        if new_pos < 0:
            raise OSError("negative seek")
        if self.max_bytes is not None:
            new_pos = min(new_pos, self.max_bytes)

        self.fp.seek(self.start_offset + new_pos, io.SEEK_SET)
        self.pos = new_pos
        self.bytes_sent = new_pos  # keep rate math consistent
        self.when_started = time.perf_counter()
        return self.pos

    def tell(self) -> int:
        return self.pos

    def seekable(self) -> bool:
        return True

    def __len__(self) -> int:  # hint for botocore
        return self.max_bytes if self.max_bytes is not None else 0


_SPAN_RE = re.compile(r"^(\d{2}):(\d{2})-(\d{2}):(\d{2})$")


def _parse_time_span(spec: str) -> tuple[_dtime, _dtime]:
    """
    Validate and convert 'HH:MM-HH:MM' into two datetime.time objects.
    Raises ValueError on bad input.
    """
    m = _SPAN_RE.match(spec)
    if not m:
        raise ValueError("Time span must be HH:MM-HH:MM (24 h clock)")
    h1, m1, h2, m2 = map(int, m.groups())
    if not all(0 <= h < 24 for h in (h1, h2)) or not all(0 <= m < 60 for m in (m1, m2)):
        raise ValueError("Hour must be 00‑23 and minute 00‑59")
    return _dtime(hour=h1, minute=m1), _dtime(hour=h2, minute=m2)


class UploadCancelled(Exception):
    pass


if __name__ == "__main__":
    try:
        # Run the main function
        main()
    except KeyboardInterrupt:
        logging.warning("Interrupted by Ctrl-C")
        sys.exit(130)  # 130 is the exit code for Ctrl-C
