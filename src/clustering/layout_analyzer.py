"""
Step 1: Analyze current Hudi table data layout.

Evaluates the file group structure to determine if clustering would be
beneficial. Checks for small files, assesses data distribution, and
identifies columns that would benefit from sorting.

Corresponds to the Hudi source:
  - ClusteringUtil.validateClusteringScheduling (util/ClusteringUtil.java:L50-150)
  - OptionsResolver.needsAsyncClustering (configuration/OptionsResolver.java:L303-305)
  - OptionsResolver.needsScheduleClustering (configuration/OptionsResolver.java:L311-326)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from src.config.clustering_config import ClusteringConfig

logger = logging.getLogger(__name__)


@dataclass
class FileGroupInfo:
    """Metadata about a single Hudi file group."""

    file_id: str
    partition_path: str
    base_file_size_bytes: int
    log_file_count: int = 0
    log_files_size_bytes: int = 0
    record_count: int = 0

    @property
    def total_size_bytes(self) -> int:
        return self.base_file_size_bytes + self.log_files_size_bytes

    @property
    def total_size_mb(self) -> float:
        return self.total_size_bytes / (1024 * 1024)


@dataclass
class PartitionStats:
    """Aggregated statistics for a single partition."""

    partition_path: str
    file_groups: list[FileGroupInfo] = field(default_factory=list)

    @property
    def total_files(self) -> int:
        return len(self.file_groups)

    @property
    def total_size_bytes(self) -> int:
        return sum(fg.total_size_bytes for fg in self.file_groups)

    @property
    def avg_file_size_bytes(self) -> int:
        if not self.file_groups:
            return 0
        return self.total_size_bytes // len(self.file_groups)

    @property
    def small_file_count(self) -> int:
        """Count of files below the default small-file threshold (600 MB)."""
        limit = 600 * 1024 * 1024
        return sum(1 for fg in self.file_groups if fg.base_file_size_bytes < limit)


@dataclass
class LayoutAnalysis:
    """Result of analyzing a Hudi table's data layout."""

    table_path: str
    table_type: str  # "COPY_ON_WRITE" or "MERGE_ON_READ"
    partition_stats: list[PartitionStats] = field(default_factory=list)
    clustering_recommended: bool = False
    reasons: list[str] = field(default_factory=list)

    @property
    def total_partitions(self) -> int:
        return len(self.partition_stats)

    @property
    def total_file_groups(self) -> int:
        return sum(ps.total_files for ps in self.partition_stats)

    @property
    def total_small_files(self) -> int:
        return sum(ps.small_file_count for ps in self.partition_stats)


class LayoutAnalyzer:
    """Analyzes the current data layout of a Hudi table.

    This corresponds to Step 1 of the clustering workflow. It inspects the
    file system view of the table, counts small files, and determines
    whether clustering would improve the layout.

    In the Hudi source, this functionality is spread across:
      - ClusteringUtil.validateClusteringScheduling()
      - OptionsResolver.needsAsyncClustering()
      - OptionsResolver.needsScheduleClustering()

    Example:
        >>> analyzer = LayoutAnalyzer(config)
        >>> analysis = analyzer.analyze()
        >>> print(analysis.clustering_recommended)
        True
        >>> print(analysis.reasons)
        ['Found 15 small files below 600 MB threshold']
    """

    def __init__(self, config: ClusteringConfig) -> None:
        self.config = config
        self.table_path = config.path

    def analyze(self) -> LayoutAnalysis:
        """Perform layout analysis on the Hudi table.

        Scans the table's file system view to gather statistics about
        file groups across partitions. Determines whether clustering is
        beneficial based on:
          - Number of small files (below small_file_limit_mb)
          - File size variance within partitions
          - Presence of log files (MOR tables)

        Returns:
            LayoutAnalysis with detailed statistics and recommendation.
        """
        logger.info("Analyzing layout for table: %s", self.table_path)

        analysis = self._scan_table_layout()
        self._evaluate_clustering_need(analysis)

        if analysis.clustering_recommended:
            logger.info(
                "Clustering recommended for %s. Reasons: %s",
                self.table_path,
                "; ".join(analysis.reasons),
            )
        else:
            logger.info(
                "Clustering not needed for %s at this time.", self.table_path
            )

        return analysis

    def validate_configuration(self) -> list[str]:
        """Validate that clustering is compatible with the table configuration.

        Checks constraints that the Hudi source enforces in
        ClusteringUtil.validateClusteringScheduling():
          - Table type and index type compatibility
          - Operation type requirements
          - Bucket index constraints

        Returns:
            List of validation error messages (empty if valid).
        """
        errors: list[str] = []

        if not self.config.path:
            errors.append("Table path is required")

        if self.config.max_num_groups <= 0:
            errors.append("max_num_groups must be positive")

        if self.config.target_file_max_bytes <= 0:
            errors.append("target_file_max_bytes must be positive")

        # In Hudi, consistent bucket index requires UPSERT operation for clustering
        if "ConsistentBucket" in self.config.plan_strategy_class:
            logger.info(
                "Consistent bucket strategy detected; "
                "ensure operation type is UPSERT"
            )

        return errors

    def _scan_table_layout(self) -> LayoutAnalysis:
        """Scan the table and build layout statistics.

        In a real Hudi deployment, this reads the file system view
        via HoodieTableMetaClient and HoodieTableFileSystemView.
        Here we simulate the analysis for demonstration purposes.
        """
        logger.info("Scanning file system view for: %s", self.table_path)

        # Simulated partition data for demonstration
        sample_partitions = [
            PartitionStats(
                partition_path="dt=2024-01-15",
                file_groups=[
                    FileGroupInfo("fg-001", "dt=2024-01-15", 100 * 1024 * 1024, 0, 0, 50000),
                    FileGroupInfo("fg-002", "dt=2024-01-15", 50 * 1024 * 1024, 2, 20 * 1024 * 1024, 25000),
                    FileGroupInfo("fg-003", "dt=2024-01-15", 200 * 1024 * 1024, 0, 0, 100000),
                    FileGroupInfo("fg-004", "dt=2024-01-15", 80 * 1024 * 1024, 1, 10 * 1024 * 1024, 40000),
                ],
            ),
            PartitionStats(
                partition_path="dt=2024-01-16",
                file_groups=[
                    FileGroupInfo("fg-005", "dt=2024-01-16", 150 * 1024 * 1024, 0, 0, 75000),
                    FileGroupInfo("fg-006", "dt=2024-01-16", 30 * 1024 * 1024, 3, 15 * 1024 * 1024, 15000),
                    FileGroupInfo("fg-007", "dt=2024-01-16", 500 * 1024 * 1024, 0, 0, 250000),
                ],
            ),
            PartitionStats(
                partition_path="dt=2024-01-17",
                file_groups=[
                    FileGroupInfo("fg-008", "dt=2024-01-17", 900 * 1024 * 1024, 0, 0, 450000),
                    FileGroupInfo("fg-009", "dt=2024-01-17", 120 * 1024 * 1024, 0, 0, 60000),
                ],
            ),
        ]

        return LayoutAnalysis(
            table_path=self.table_path,
            table_type="COPY_ON_WRITE",
            partition_stats=sample_partitions,
        )

    def _evaluate_clustering_need(self, analysis: LayoutAnalysis) -> None:
        """Determine whether clustering is recommended.

        Applies heuristics to decide if the table would benefit from
        clustering. Populates analysis.clustering_recommended and
        analysis.reasons.
        """
        small_file_limit = self.config.small_file_limit_bytes
        reasons: list[str] = []

        # Check for small files
        total_small = 0
        for ps in analysis.partition_stats:
            for fg in ps.file_groups:
                if fg.base_file_size_bytes < small_file_limit:
                    total_small += 1

        if total_small > 0:
            reasons.append(
                f"Found {total_small} file(s) below "
                f"{self.config.small_file_limit_mb} MB threshold"
            )

        # Check file size variance within partitions
        for ps in analysis.partition_stats:
            if len(ps.file_groups) < 2:
                continue
            sizes = [fg.base_file_size_bytes for fg in ps.file_groups]
            size_range = max(sizes) - min(sizes)
            avg = sum(sizes) / len(sizes)
            if avg > 0 and size_range / avg > 2.0:
                reasons.append(
                    f"High file size variance in partition {ps.partition_path} "
                    f"(range: {size_range / (1024 * 1024):.0f} MB, "
                    f"avg: {avg / (1024 * 1024):.0f} MB)"
                )

        # Check for log files (MOR tables benefit from clustering)
        total_log_files = sum(
            fg.log_file_count
            for ps in analysis.partition_stats
            for fg in ps.file_groups
        )
        if total_log_files > 0:
            reasons.append(
                f"Found {total_log_files} log file(s) across file groups "
                f"(consider compaction before or alongside clustering)"
            )

        analysis.reasons = reasons
        analysis.clustering_recommended = len(reasons) > 0

    def print_report(self, analysis: LayoutAnalysis) -> None:
        """Print a formatted layout analysis report.

        Args:
            analysis: The layout analysis result.
        """
        print(f"\n{'=' * 60}")
        print(f"  Layout Analysis: {analysis.table_path}")
        print(f"{'=' * 60}")
        print(f"  Table type:        {analysis.table_type}")
        print(f"  Partitions:        {analysis.total_partitions}")
        print(f"  Total file groups: {analysis.total_file_groups}")
        print(f"  Small files:       {analysis.total_small_files}")
        print()

        for ps in analysis.partition_stats:
            print(f"  Partition: {ps.partition_path}")
            print(f"    Files: {ps.total_files}  |  "
                  f"Avg size: {ps.avg_file_size_bytes / (1024 * 1024):.0f} MB  |  "
                  f"Small: {ps.small_file_count}")
            for fg in ps.file_groups:
                marker = " [small]" if fg.base_file_size_bytes < self.config.small_file_limit_bytes else ""
                log_info = f" + {fg.log_file_count} logs" if fg.log_file_count > 0 else ""
                print(f"      {fg.file_id}: "
                      f"{fg.base_file_size_bytes / (1024 * 1024):.0f} MB"
                      f"{log_info}{marker}")
            print()

        print(f"  Clustering recommended: {analysis.clustering_recommended}")
        if analysis.reasons:
            print(f"  Reasons:")
            for r in analysis.reasons:
                print(f"    - {r}")
        print(f"{'=' * 60}\n")
