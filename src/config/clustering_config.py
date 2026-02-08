"""
Configuration for the Hudi Flink clustering workflow.

Mirrors the FlinkClusteringConfig class from the Hudi source code at:
  hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/sink/clustering/FlinkClusteringConfig.java

This configuration defines all parameters needed to run a Flink clustering job
on a Hudi table, including plan strategy, sort options, file size limits,
partition filtering, and execution controls.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Optional

import yaml

logger = logging.getLogger(__name__)


class ExecutionSequence(str, Enum):
    """Order in which pending clustering plans are executed."""

    FIFO = "FIFO"
    LIFO = "LIFO"


class PartitionFilterMode(str, Enum):
    """How partitions are filtered when generating clustering plans."""

    NONE = "NONE"
    RECENT_DAYS = "RECENT_DAYS"
    SELECTED_PARTITIONS = "SELECTED_PARTITIONS"
    DAY_ROLLING = "DAY_ROLLING"


class CleanPolicy(str, Enum):
    """Retention policy for old file versions after clustering."""

    KEEP_LATEST_COMMITS = "KEEP_LATEST_COMMITS"
    KEEP_LATEST_FILE_VERSIONS = "KEEP_LATEST_FILE_VERSIONS"
    KEEP_LATEST_BY_HOURS = "KEEP_LATEST_BY_HOURS"


@dataclass
class ClusteringConfig:
    """Complete configuration for a Hudi Flink clustering job.

    Attributes:
        path: Base path for the target Hudi table (required).
        schedule: Whether to schedule a new clustering plan before execution.
        clustering_tasks: Parallelism for clustering operators (-1 = auto).
        clustering_delta_commits: Number of delta commits to trigger clustering.
        instant_time: Specific clustering instant to execute (optional).
        seq: Execution order for pending plans (FIFO or LIFO).
        plan_strategy_class: Fully-qualified class name for the plan strategy.
        target_file_max_bytes: Target output file size in bytes.
        small_file_limit_mb: Files below this size (MB) are eligible for clustering.
        skip_from_latest_partitions: Number of recent partitions to skip.
        max_num_groups: Maximum number of clustering groups per plan.
        target_partitions: Number of partitions to list for plan generation.
        sort_columns: Comma-separated column names to sort data by.
        sort_memory_mb: Memory (MB) allocated for sort operations.
        partition_filter_mode: How to filter partitions during planning.
        cluster_begin_partition: Start partition (inclusive) for filtering.
        cluster_end_partition: End partition (inclusive) for filtering.
        partition_regex_pattern: Regex for partition name filtering.
        partition_selected: Specific partition paths to cluster.
        clean_policy: Retention policy after clustering.
        clean_retain_commits: Number of commits to retain.
        clean_retain_hours: Hours of data to retain.
        clean_retain_file_versions: File versions to retain.
        clean_async_enabled: Whether to run cleaning asynchronously.
        service_mode: Run in continuous service mode.
        min_clustering_interval_seconds: Minimum seconds between clustering runs.
        retry_count: Number of retries for single-run mode.
        retry_last_failed: Whether to retry failed clustering jobs.
        max_processing_time_ms: Max processing time before a job is considered failed.
    """

    # Required
    path: str = ""

    # Clustering control
    schedule: bool = False
    clustering_tasks: int = -1
    clustering_delta_commits: int = 1
    instant_time: Optional[str] = None
    seq: ExecutionSequence = ExecutionSequence.FIFO

    # Plan strategy
    plan_strategy_class: str = (
        "org.apache.hudi.client.clustering.plan.strategy."
        "FlinkSizeBasedClusteringPlanStrategy"
    )
    target_file_max_bytes: int = 1024 * 1024 * 1024  # 1 GB
    small_file_limit_mb: int = 600
    skip_from_latest_partitions: int = 0
    max_num_groups: int = 30
    target_partitions: int = 2

    # Sort configuration
    sort_columns: str = ""
    sort_memory_mb: int = 128

    # Partition filtering
    partition_filter_mode: PartitionFilterMode = PartitionFilterMode.NONE
    cluster_begin_partition: str = ""
    cluster_end_partition: str = ""
    partition_regex_pattern: str = ""
    partition_selected: str = ""

    # Cleaning and retention
    clean_policy: CleanPolicy = CleanPolicy.KEEP_LATEST_COMMITS
    clean_retain_commits: int = 10
    clean_retain_hours: int = 24
    clean_retain_file_versions: int = 5
    clean_async_enabled: bool = False

    # Service mode
    service_mode: bool = False
    min_clustering_interval_seconds: int = 600
    retry_count: int = 0
    retry_last_failed: bool = False
    max_processing_time_ms: int = 0

    # Archive
    archive_min_commits: int = 20
    archive_max_commits: int = 30

    def validate(self) -> None:
        """Validate that the configuration is consistent and usable.

        Raises:
            ValueError: If required fields are missing or values conflict.
        """
        if not self.path:
            raise ValueError("Table path (--path) is required")

        if self.target_file_max_bytes <= 0:
            raise ValueError("target_file_max_bytes must be positive")

        if self.small_file_limit_mb <= 0:
            raise ValueError("small_file_limit_mb must be positive")

        if self.max_num_groups <= 0:
            raise ValueError("max_num_groups must be positive")

        if self.sort_memory_mb <= 0:
            raise ValueError("sort_memory_mb must be positive")

        if self.archive_min_commits >= self.archive_max_commits:
            raise ValueError(
                f"archive_min_commits ({self.archive_min_commits}) must be "
                f"less than archive_max_commits ({self.archive_max_commits})"
            )

        logger.info("Configuration validated for table: %s", self.path)

    @property
    def sort_enabled(self) -> bool:
        """Whether clustering will sort data by specific columns."""
        return bool(self.sort_columns.strip())

    @property
    def small_file_limit_bytes(self) -> int:
        """Small file limit converted to bytes."""
        return self.small_file_limit_mb * 1024 * 1024

    @classmethod
    def from_yaml(cls, yaml_path: str) -> ClusteringConfig:
        """Load configuration from a YAML file.

        Args:
            yaml_path: Path to the YAML configuration file.

        Returns:
            Populated ClusteringConfig instance.
        """
        path = Path(yaml_path)
        if not path.exists():
            raise FileNotFoundError(f"Configuration file not found: {yaml_path}")

        with open(path) as f:
            raw = yaml.safe_load(f) or {}

        # Convert enum string values
        if "seq" in raw:
            raw["seq"] = ExecutionSequence(raw["seq"])
        if "partition_filter_mode" in raw:
            raw["partition_filter_mode"] = PartitionFilterMode(
                raw["partition_filter_mode"]
            )
        if "clean_policy" in raw:
            raw["clean_policy"] = CleanPolicy(raw["clean_policy"])

        config = cls(**raw)
        config.validate()
        return config

    def to_flink_args(self) -> list[str]:
        """Convert configuration to Flink CLI arguments.

        Returns a list of command-line arguments suitable for passing to
        HoodieFlinkClusteringJob.main().

        Returns:
            List of CLI argument strings.
        """
        args = ["--path", self.path]

        if self.schedule:
            args.append("--schedule")
        if self.clustering_tasks != -1:
            args.extend(["--clustering-tasks", str(self.clustering_tasks)])
        if self.clustering_delta_commits != 1:
            args.extend(
                ["--clustering-delta-commits", str(self.clustering_delta_commits)]
            )
        if self.instant_time:
            args.extend(["--instant-time", self.instant_time])
        if self.seq != ExecutionSequence.FIFO:
            args.extend(["--seq", self.seq.value])
        if self.sort_columns:
            args.extend(["--sort-columns", self.sort_columns])
        if self.sort_memory_mb != 128:
            args.extend(["--sort-memory", str(self.sort_memory_mb)])
        if self.max_num_groups != 30:
            args.extend(["--max-num-groups", str(self.max_num_groups)])
        if self.service_mode:
            args.append("--service")
        if self.plan_strategy_class != (
            "org.apache.hudi.client.clustering.plan.strategy."
            "FlinkSizeBasedClusteringPlanStrategy"
        ):
            args.extend(["--plan-strategy-class", self.plan_strategy_class])

        return args

    def summary(self) -> str:
        """Return a human-readable summary of the configuration."""
        lines = [
            f"Clustering Configuration",
            f"  Table path:            {self.path}",
            f"  Schedule new plan:     {self.schedule}",
            f"  Parallelism:           {'auto' if self.clustering_tasks == -1 else self.clustering_tasks}",
            f"  Execution order:       {self.seq.value}",
            f"  Sort columns:          {self.sort_columns or '(none)'}",
            f"  Sort memory:           {self.sort_memory_mb} MB",
            f"  Target file size:      {self.target_file_max_bytes / (1024**3):.1f} GB",
            f"  Small file limit:      {self.small_file_limit_mb} MB",
            f"  Max groups per plan:   {self.max_num_groups}",
            f"  Service mode:          {self.service_mode}",
        ]
        return "\n".join(lines)
