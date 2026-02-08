"""
Utility functions for the clustering workflow.

Provides formatting, file size helpers, and timeline utilities
used across the pipeline components.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def format_bytes(size_bytes: int) -> str:
    """Format a byte count as a human-readable string.

    Args:
        size_bytes: Size in bytes.

    Returns:
        Formatted string (e.g., "1.5 GB", "600 MB", "100 KB").
    """
    if size_bytes >= 1024 ** 3:
        return f"{size_bytes / (1024 ** 3):.1f} GB"
    if size_bytes >= 1024 ** 2:
        return f"{size_bytes / (1024 ** 2):.1f} MB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KB"
    return f"{size_bytes} B"


def parse_sort_columns(columns_str: str) -> list[str]:
    """Parse a comma-separated sort column string.

    Args:
        columns_str: Comma-separated column names (e.g., "city,ts").

    Returns:
        List of trimmed column name strings.
    """
    if not columns_str or not columns_str.strip():
        return []
    return [col.strip() for col in columns_str.split(",") if col.strip()]


def validate_table_path(path: str) -> bool:
    """Check if a table path looks valid.

    Accepts HDFS, S3, GCS, and local file paths.

    Args:
        path: Table path string.

    Returns:
        True if the path is non-empty and starts with a recognized scheme.
    """
    if not path or not path.strip():
        return False

    valid_prefixes = ("hdfs://", "s3://", "s3a://", "gs://", "file://", "/")
    return any(path.startswith(p) for p in valid_prefixes)


def generate_instant_time() -> str:
    """Generate a Hudi-style instant time (YYYYMMDDHHmmssSSS).

    Returns:
        Instant time string.
    """
    import datetime

    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y%m%d%H%M%S") + f"{now.microsecond // 1000:03d}"
