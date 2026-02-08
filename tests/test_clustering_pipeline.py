"""
Tests for the Hudi Flink Table Clustering pipeline.

Mirrors test patterns from the Hudi source:
  - ITTestHoodieFlinkClustering.java (integration tests)
  - TestClusteringUtil.java (unit tests)
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.clustering.committer import ClusteringCommitter
from src.clustering.executor import ClusteringExecutor, WriteStatus, ClusteringCommitEvent
from src.clustering.layout_analyzer import (
    FileGroupInfo,
    LayoutAnalyzer,
    LayoutAnalysis,
    PartitionStats,
)
from src.clustering.pipeline import ClusteringPipeline
from src.clustering.planner import ClusteringPlanner
from src.clustering.strategy import ClusteringStrategy, SortOrder
from src.config.clustering_config import ClusteringConfig, ExecutionSequence


@pytest.fixture
def base_config() -> ClusteringConfig:
    """Basic clustering configuration for tests."""
    return ClusteringConfig(
        path="/tmp/test_hudi_table",
        schedule=True,
        sort_columns="city,ts",
        sort_memory_mb=64,
        small_file_limit_mb=600,
        target_file_max_bytes=1024 * 1024 * 1024,
        max_num_groups=10,
    )


class TestClusteringConfig:
    """Tests for ClusteringConfig."""

    def test_default_values(self) -> None:
        config = ClusteringConfig(path="/tmp/test")
        assert config.clustering_tasks == -1
        assert config.seq == ExecutionSequence.FIFO
        assert config.target_file_max_bytes == 1024 * 1024 * 1024
        assert config.small_file_limit_mb == 600

    def test_validate_missing_path(self) -> None:
        config = ClusteringConfig()
        with pytest.raises(ValueError, match="Table path"):
            config.validate()

    def test_validate_archive_bounds(self) -> None:
        config = ClusteringConfig(
            path="/tmp/test",
            archive_min_commits=30,
            archive_max_commits=20,
        )
        with pytest.raises(ValueError, match="archive_min_commits"):
            config.validate()

    def test_sort_enabled(self) -> None:
        config = ClusteringConfig(path="/tmp/test", sort_columns="city,ts")
        assert config.sort_enabled is True

    def test_sort_disabled(self) -> None:
        config = ClusteringConfig(path="/tmp/test", sort_columns="")
        assert config.sort_enabled is False

    def test_small_file_limit_bytes(self) -> None:
        config = ClusteringConfig(path="/tmp/test", small_file_limit_mb=600)
        assert config.small_file_limit_bytes == 600 * 1024 * 1024

    def test_to_flink_args(self) -> None:
        config = ClusteringConfig(
            path="/tmp/test",
            schedule=True,
            sort_columns="city",
        )
        args = config.to_flink_args()
        assert "--path" in args
        assert "--schedule" in args
        assert "--sort-columns" in args


class TestLayoutAnalyzer:
    """Tests for layout analysis (Step 1)."""

    def test_analyze_finds_small_files(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()
        assert analysis.total_small_files > 0
        assert analysis.clustering_recommended is True

    def test_analyze_reports_partitions(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()
        assert analysis.total_partitions > 0
        assert analysis.total_file_groups > 0

    def test_validate_configuration(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        errors = analyzer.validate_configuration()
        assert len(errors) == 0

    def test_validate_empty_path(self) -> None:
        config = ClusteringConfig(path="")
        analyzer = LayoutAnalyzer(config)
        errors = analyzer.validate_configuration()
        assert any("path" in e.lower() for e in errors)


class TestClusteringPlanner:
    """Tests for clustering plan generation (Step 2)."""

    def test_generate_plan_with_eligible_files(
        self, base_config: ClusteringConfig
    ) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()

        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)

        assert plan.total_groups > 0
        assert plan.total_operations > 0
        assert plan.instant_time

    def test_plan_respects_max_groups(self, base_config: ClusteringConfig) -> None:
        base_config.max_num_groups = 1
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()

        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)

        assert plan.total_groups <= 1

    def test_emit_plan_events(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()

        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)
        events = planner.emit_plan_events(plan)

        assert len(events) == plan.total_groups
        for i, event in enumerate(events):
            assert event.index == i
            assert event.instant_time == plan.instant_time

    def test_sort_columns_in_strategy_params(
        self, base_config: ClusteringConfig
    ) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()

        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)

        assert "sort_columns" in plan.strategy_params
        assert plan.strategy_params["sort_columns"] == "city,ts"


class TestClusteringStrategy:
    """Tests for strategy configuration (Step 3)."""

    def test_configure_with_sort(self, base_config: ClusteringConfig) -> None:
        strategy = ClusteringStrategy(base_config)
        sc = strategy.configure()
        assert sc.sort_spec.enabled is True
        assert sc.sort_spec.columns == ["city", "ts"]

    def test_configure_without_sort(self) -> None:
        config = ClusteringConfig(path="/tmp/test", sort_columns="")
        strategy = ClusteringStrategy(config)
        sc = strategy.configure()
        assert sc.sort_spec.enabled is False

    def test_recommend_linear_for_single_column(self) -> None:
        order = ClusteringStrategy.recommend_sort_order(1, "range")
        assert order == SortOrder.LINEAR

    def test_recommend_zorder_for_multi_column(self) -> None:
        order = ClusteringStrategy.recommend_sort_order(3, "range")
        assert order == SortOrder.ZORDER

    def test_recommend_none_for_zero_columns(self) -> None:
        order = ClusteringStrategy.recommend_sort_order(0)
        assert order == SortOrder.NONE


class TestClusteringExecutor:
    """Tests for clustering execution (Step 4)."""

    def test_execute_produces_events(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()
        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)
        strategy = ClusteringStrategy(base_config)
        sc = strategy.configure()

        executor = ClusteringExecutor(base_config, sc)
        events = executor.execute(plan)

        assert len(events) == plan.total_groups
        for event in events:
            assert not event.failed
            assert event.write_statuses is not None
            assert len(event.write_statuses) > 0

    def test_write_status_has_records(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()
        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)
        strategy = ClusteringStrategy(base_config)
        sc = strategy.configure()

        executor = ClusteringExecutor(base_config, sc)
        events = executor.execute(plan)

        for event in events:
            for ws in event.write_statuses:
                assert ws.total_records > 0
                assert ws.file_size_bytes > 0
                assert ws.total_error_records == 0


class TestClusteringCommitter:
    """Tests for clustering commit (Step 5)."""

    def test_commit_succeeds(self, base_config: ClusteringConfig) -> None:
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()
        planner = ClusteringPlanner(base_config)
        plan = planner.generate_plan(analysis)
        strategy = ClusteringStrategy(base_config)
        sc = strategy.configure()
        executor = ClusteringExecutor(base_config, sc)
        events = executor.execute(plan)

        committer = ClusteringCommitter(base_config)
        result = committer.commit(plan, events)

        assert result.success is True
        assert result.metadata is not None
        assert result.metadata.total_files_created > 0
        assert result.metadata.total_records_written > 0

    def test_commit_rolls_back_on_failure(
        self, base_config: ClusteringConfig
    ) -> None:
        planner = ClusteringPlanner(base_config)
        analyzer = LayoutAnalyzer(base_config)
        analysis = analyzer.analyze()
        plan = planner.generate_plan(analysis)

        # Simulate failed events
        failed_events = [
            ClusteringCommitEvent(
                instant=plan.instant_time,
                file_ids="fg-001",
                write_statuses=None,
                task_id=0,
            )
        ]

        committer = ClusteringCommitter(base_config)
        result = committer.commit(plan, failed_events)

        assert result.success is False
        assert result.rolled_back is True


class TestClusteringPipeline:
    """End-to-end pipeline tests."""

    def test_full_pipeline(self, base_config: ClusteringConfig) -> None:
        pipeline = ClusteringPipeline(base_config)
        result = pipeline.run(verbose=False)
        assert result.success is True

    def test_pipeline_with_sort(self, base_config: ClusteringConfig) -> None:
        base_config.sort_columns = "city,ts"
        pipeline = ClusteringPipeline(base_config)
        result = pipeline.run(verbose=False)
        assert result.success is True

    def test_pipeline_without_sort(self) -> None:
        config = ClusteringConfig(path="/tmp/test", sort_columns="")
        pipeline = ClusteringPipeline(config)
        result = pipeline.run(verbose=False)
        assert result.success is True
