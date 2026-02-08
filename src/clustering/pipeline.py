"""
End-to-end clustering pipeline orchestrator.

Ties together all five steps of the clustering workflow into a single
coordinated pipeline. This mirrors the complete flow in
HoodieFlinkClusteringJob.AsyncClusteringService.cluster().
"""

from __future__ import annotations

import logging

from src.clustering.committer import ClusteringCommitter, CommitResult
from src.clustering.executor import ClusteringExecutor
from src.clustering.layout_analyzer import LayoutAnalyzer, LayoutAnalysis
from src.clustering.planner import ClusteringPlan, ClusteringPlanner
from src.clustering.strategy import ClusteringStrategy, StrategyConfig
from src.config.clustering_config import ClusteringConfig

logger = logging.getLogger(__name__)


class ClusteringPipeline:
    """Orchestrates the full 5-step clustering workflow.

    This corresponds to the complete flow in HoodieFlinkClusteringJob:
      1. Analyze current data layout (ClusteringUtil)
      2. Generate clustering plan (ClusteringPlanOperator)
      3. Configure strategy (FlinkSizeBasedClusteringPlanStrategy)
      4. Execute clustering (ClusteringOperator)
      5. Commit and validate (ClusteringCommitSink)

    In production Hudi, this runs as a Flink streaming DAG. Here we
    execute the steps sequentially for clarity and demonstration.

    Example:
        >>> from src.config.clustering_config import ClusteringConfig
        >>> config = ClusteringConfig(
        ...     path="hdfs:///user/hudi/my_table",
        ...     sort_columns="city,ts",
        ...     schedule=True,
        ... )
        >>> pipeline = ClusteringPipeline(config)
        >>> result = pipeline.run(verbose=True)
    """

    def __init__(self, config: ClusteringConfig) -> None:
        config.validate()
        self.config = config
        self.analyzer = LayoutAnalyzer(config)
        self.planner = ClusteringPlanner(config)
        self.strategy = ClusteringStrategy(config)
        self.committer = ClusteringCommitter(config)

    def run(self, verbose: bool = False) -> CommitResult:
        """Execute the complete clustering workflow.

        Args:
            verbose: If True, print detailed reports at each step.

        Returns:
            CommitResult from the final commit step.
        """
        logger.info("Starting clustering pipeline for: %s", self.config.path)

        # Step 1: Analyze current layout
        logger.info("Step 1/5: Analyzing current data layout")
        analysis = self.analyzer.analyze()
        if verbose:
            self.analyzer.print_report(analysis)

        if not analysis.clustering_recommended:
            logger.info("Clustering not recommended. Exiting.")
            from src.clustering.committer import CommitResult
            return CommitResult(
                success=True,
                error_message="Clustering not needed at this time",
            )

        # Step 2: Generate clustering plan
        logger.info("Step 2/5: Generating clustering plan")
        plan = self.planner.generate_plan(analysis)
        if verbose:
            self.planner.print_plan(plan)

        if not plan.groups:
            logger.info("No clustering groups generated. Exiting.")
            return CommitResult(
                success=True,
                error_message="No eligible files for clustering",
            )

        # Step 3: Configure strategy
        logger.info("Step 3/5: Configuring clustering strategy")
        strategy_config = self.strategy.configure()
        if verbose:
            self.strategy.print_strategy(strategy_config)

        # Step 4: Execute clustering
        logger.info("Step 4/5: Executing clustering job")
        executor = ClusteringExecutor(self.config, strategy_config)
        events = executor.execute(plan)
        if verbose:
            executor.print_execution_summary(events)

        # Step 5: Commit and validate
        logger.info("Step 5/5: Committing and validating results")
        result = self.committer.commit(plan, events)
        if verbose:
            self.committer.print_commit_result(result)

        if result.success:
            logger.info("Clustering pipeline completed successfully.")
        else:
            logger.error("Clustering pipeline failed: %s", result.error_message)

        return result
