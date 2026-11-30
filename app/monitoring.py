
"""Lightweight NIDH worker monitoring."""

import logging
import time

log = logging.getLogger("nidh.monitoring")

processed_batches = 0
processed_records = 0
processing_errors = 0
total_processing_seconds = 0.0
started_at = time.monotonic()


def record_success(record_count, elapsed_seconds):
    global processed_batches, processed_records, total_processing_seconds

    processed_batches += 1
    processed_records += record_count
    total_processing_seconds += elapsed_seconds

    uptime = max(time.monotonic() - started_at, 0.001)
    throughput = processed_records / uptime
    average_latency_ms = (
        total_processing_seconds / processed_batches
    ) * 1000

    log.info(
        "NIDH_METRICS batches=%d records=%d throughput=%.2f_records/s "
        "errors=%d last_batch_latency_ms=%.2f avg_batch_latency_ms=%.2f",
        processed_batches,
        processed_records,
        throughput,
        processing_errors,
        elapsed_seconds * 1000,
        average_latency_ms,
    )


def record_failure():
    global processing_errors

    processing_errors += 1
    log.error(
        "NIDH_METRICS processing_errors=%d",
        processing_errors,
    )
