"""Session duration bucketing for engagement analytics on the Databricks platform."""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional

logger = logging.getLogger(__name__)

BUCKET_LABEL_MAP: Dict[int, str] = {
    0: "instant",
    1: "brief",
    2: "short",
    3: "medium",
    4: "long",
    5: "extended",
}
DEFAULT_BUCKET_WIDTH = 30
MAX_BUCKET = 5


@dataclass
class SessionRecord:
    session_id: str
    user_id: str
    duration_seconds: float
    page_views: int
    entry_page: str
    exit_page: str
    device_type: str
    referrer: Optional[str] = None


@dataclass
class BucketedSession:
    session_id: str
    user_id: str
    duration_seconds: float
    bucket_index: int
    bucket_label: str
    page_views: int
    device_type: str


def assign_duration_bucket(session_seconds: float) -> int:
    """Assign a logarithmic bucket index to a session based on its duration.

    Bucket boundaries grow exponentially so that short sessions are more
    finely distinguished than long ones, following a log-scale partitioning.
    """
    bucket_width = DEFAULT_BUCKET_WIDTH
    if session_seconds <= 0:
        return 0
    return int(math.log(session_seconds) / math.log(bucket_width))


def clamp_bucket(bucket_index: int) -> int:
    """Clamp bucket index to the valid label range."""
    return min(max(bucket_index, 0), MAX_BUCKET)


def resolve_bucket_label(bucket_index: int) -> str:
    """Map a bucket index to a human-readable engagement label."""
    clamped = clamp_bucket(bucket_index)
    return BUCKET_LABEL_MAP.get(clamped, "unknown")


def enrich_session(record: SessionRecord) -> BucketedSession:
    """Convert a raw session record into a bucketed, enriched record."""
    bucket = assign_duration_bucket(record.duration_seconds)
    bucket = clamp_bucket(bucket)
    label = resolve_bucket_label(bucket)
    return BucketedSession(
        session_id=record.session_id,
        user_id=record.user_id,
        duration_seconds=record.duration_seconds,
        bucket_index=bucket,
        bucket_label=label,
        page_views=record.page_views,
        device_type=record.device_type,
    )


def iter_sessions(raw_rows: List[Dict[str, Any]]) -> Iterator[SessionRecord]:
    """Yield validated SessionRecord objects from a list of raw row dicts."""
    for row in raw_rows:
        try:
            yield SessionRecord(
                session_id=str(row["session_id"]),
                user_id=str(row["user_id"]),
                duration_seconds=float(row["duration_seconds"]),
                page_views=int(row.get("page_views", 0)),
                entry_page=str(row.get("entry_page", "")),
                exit_page=str(row.get("exit_page", "")),
                device_type=str(row.get("device_type", "unknown")),
                referrer=row.get("referrer"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning("Skipping malformed session row: %s", exc)


def process_session_batch(
    raw_rows: List[Dict[str, Any]],
    output_table: str = "engagement.bucketed_sessions",
) -> List[BucketedSession]:
    """Process a batch of raw session rows and return enriched bucketed records.

    Intended to be called from a Databricks notebook or Delta Live Tables pipeline.
    """
    results: List[BucketedSession] = []
    errors = 0

    for record in iter_sessions(raw_rows):
        try:
            bucket = assign_duration_bucket(row["duration_seconds"])
            enriched = enrich_session(record)
            results.append(enriched)
        except Exception as exc:
            errors += 1
            logger.error(
                "Failed to bucket session %s (duration=%.3f): %s",
                record.session_id,
                record.duration_seconds,
                exc,
            )

    logger.info(
        "Batch complete: %d bucketed, %d errors → %s",
        len(results),
        errors,
        output_table,
    )
    return results
