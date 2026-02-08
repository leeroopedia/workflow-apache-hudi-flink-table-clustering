"""
Step 3: Configure clustering execution strategy.

Defines how data is reorganized within file groups. Supports:
  - Linear sort: orders data by specified columns
  - Z-order: space-filling curve for multi-dimensional range queries
  - Hilbert: alternative space-filling curve with better locality
  - Consistent hashing: dynamic bucket resizing for bucket-indexed tables

Corresponds to the Hudi source:
  - FlinkSizeBasedClusteringPlanStrategy
      (client/clustering/plan/strategy/FlinkSizeBasedClusteringPlanStrategy.java:L49-78)
  - FlinkConsistentBucketClusteringPlanStrategy
      (client/clustering/plan/strategy/FlinkConsistentBucketClusteringPlanStrategy.java:L36-56)
  - SortOperatorGen.createSortOperator
      (sink/bulk/sort/SortOperatorGen.java:L34-59)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from src.config.clustering_config import ClusteringConfig

logger = logging.getLogger(__name__)


class SortOrder(str, Enum):
    """Data ordering strategy during clustering."""

    LINEAR = "LINEAR"
    ZORDER = "ZORDER"
    HILBERT = "HILBERT"
    NONE = "NONE"


class PlanStrategyType(str, Enum):
    """Which plan strategy to use for selecting file groups."""

    SIZE_BASED = "FlinkSizeBasedClusteringPlanStrategy"
    CONSISTENT_BUCKET = "FlinkConsistentBucketClusteringPlanStrategy"


@dataclass
class SortSpec:
    """Specification for how data should be sorted during clustering.

    Attributes:
        columns: Column names to sort by.
        order: The sort algorithm to use.
        memory_mb: Memory allocated for sort operations.
    """

    columns: list[str] = field(default_factory=list)
    order: SortOrder = SortOrder.LINEAR
    memory_mb: int = 128

    @property
    def enabled(self) -> bool:
        return bool(self.columns)


@dataclass
class StrategyConfig:
    """Complete strategy configuration for clustering execution.

    Attributes:
        plan_strategy_type: Which strategy to use for plan generation.
        sort_spec: Sorting specification (if any).
        target_file_max_bytes: Target output file size.
        small_file_limit_bytes: Files below this are clustering candidates.
        max_num_groups: Maximum groups in one plan.
        skip_latest_partitions: Recent partitions to skip.
    """

    plan_strategy_type: PlanStrategyType = PlanStrategyType.SIZE_BASED
    sort_spec: SortSpec = field(default_factory=SortSpec)
    target_file_max_bytes: int = 1024 * 1024 * 1024
    small_file_limit_bytes: int = 600 * 1024 * 1024
    max_num_groups: int = 30
    skip_latest_partitions: int = 0


class ClusteringStrategy:
    """Configures the clustering execution strategy.

    This corresponds to Step 3 of the clustering workflow. It determines
    how data within selected file groups will be reorganized during
    the clustering execution.

    In the Hudi source, strategy configuration involves:
      - Selecting a plan strategy class (size-based vs consistent bucket)
      - Configuring sort columns and sort type (linear, Z-order, Hilbert)
      - Setting file size targets and group limits
      - The SortOperatorGen creates Flink sort operators at runtime

    Example:
        >>> strategy = ClusteringStrategy(config)
        >>> strategy_config = strategy.configure()
        >>> print(strategy_config.sort_spec.columns)
        ['city', 'ts']
    """

    def __init__(self, config: ClusteringConfig) -> None:
        self.config = config

    def configure(self) -> StrategyConfig:
        """Build the strategy configuration from the clustering config.

        Returns:
            StrategyConfig with all execution parameters resolved.
        """
        logger.info("Configuring clustering strategy")

        plan_strategy_type = self._resolve_plan_strategy()
        sort_spec = self._resolve_sort_spec()

        strategy_config = StrategyConfig(
            plan_strategy_type=plan_strategy_type,
            sort_spec=sort_spec,
            target_file_max_bytes=self.config.target_file_max_bytes,
            small_file_limit_bytes=self.config.small_file_limit_bytes,
            max_num_groups=self.config.max_num_groups,
            skip_latest_partitions=self.config.skip_from_latest_partitions,
        )

        logger.info("Strategy configured: %s", self._describe(strategy_config))
        return strategy_config

    def _resolve_plan_strategy(self) -> PlanStrategyType:
        """Determine the plan strategy type from config.

        Mirrors OptionsResolver.getDefaultPlanStrategyClassName().
        """
        class_name = self.config.plan_strategy_class
        if "ConsistentBucket" in class_name:
            logger.info("Using consistent bucket clustering plan strategy")
            return PlanStrategyType.CONSISTENT_BUCKET
        logger.info("Using size-based clustering plan strategy")
        return PlanStrategyType.SIZE_BASED

    def _resolve_sort_spec(self) -> SortSpec:
        """Build the sort specification from config.

        In Hudi, sort columns are passed as strategy_params["sort_columns"]
        and the SortOperatorGen creates the Flink sort operator with
        code-generated comparators.
        """
        if not self.config.sort_columns:
            logger.info("No sort columns configured; clustering will not sort data")
            return SortSpec(order=SortOrder.NONE)

        columns = [c.strip() for c in self.config.sort_columns.split(",") if c.strip()]
        logger.info("Sort columns: %s", columns)

        # Determine sort order based on number of columns
        if len(columns) == 1:
            order = SortOrder.LINEAR
        else:
            # For multi-column sorts, Z-order is the default in Hudi
            order = SortOrder.LINEAR  # Could be ZORDER for multi-dimensional queries
            logger.info(
                "Using %s sort for %d columns. "
                "Consider Z-order for multi-dimensional range queries.",
                order.value,
                len(columns),
            )

        return SortSpec(
            columns=columns,
            order=order,
            memory_mb=self.config.sort_memory_mb,
        )

    @staticmethod
    def _describe(sc: StrategyConfig) -> str:
        """Human-readable description of the strategy."""
        parts = [f"strategy={sc.plan_strategy_type.value}"]
        if sc.sort_spec.enabled:
            parts.append(f"sort={sc.sort_spec.order.value}({','.join(sc.sort_spec.columns)})")
            parts.append(f"sort_memory={sc.sort_spec.memory_mb}MB")
        parts.append(f"target_size={sc.target_file_max_bytes / (1024**3):.1f}GB")
        parts.append(f"small_limit={sc.small_file_limit_bytes / (1024**2):.0f}MB")
        parts.append(f"max_groups={sc.max_num_groups}")
        return ", ".join(parts)

    def print_strategy(self, sc: StrategyConfig) -> None:
        """Print a formatted strategy summary."""
        print(f"\n{'=' * 60}")
        print(f"  Clustering Strategy Configuration")
        print(f"{'=' * 60}")
        print(f"  Plan strategy:     {sc.plan_strategy_type.value}")
        print(f"  Target file size:  {sc.target_file_max_bytes / (1024**3):.1f} GB")
        print(f"  Small file limit:  {sc.small_file_limit_bytes / (1024**2):.0f} MB")
        print(f"  Max groups/plan:   {sc.max_num_groups}")
        print(f"  Skip partitions:   {sc.skip_latest_partitions}")
        print()
        if sc.sort_spec.enabled:
            print(f"  Sort enabled:      Yes")
            print(f"  Sort order:        {sc.sort_spec.order.value}")
            print(f"  Sort columns:      {', '.join(sc.sort_spec.columns)}")
            print(f"  Sort memory:       {sc.sort_spec.memory_mb} MB")
        else:
            print(f"  Sort enabled:      No")
        print(f"{'=' * 60}\n")

    @staticmethod
    def recommend_sort_order(
        column_count: int, query_pattern: str = "range"
    ) -> SortOrder:
        """Suggest the best sort order based on usage patterns.

        Args:
            column_count: Number of sort columns.
            query_pattern: Primary query pattern ("range", "point", "mixed").

        Returns:
            Recommended SortOrder enum value.
        """
        if column_count == 0:
            return SortOrder.NONE
        if column_count == 1:
            return SortOrder.LINEAR
        if query_pattern == "range":
            return SortOrder.ZORDER
        if query_pattern == "mixed":
            return SortOrder.HILBERT
        return SortOrder.LINEAR
