#!/usr/bin/env python3
"""
Run the Hudi Flink Table Clustering workflow.

Executes the complete 5-step clustering pipeline:
  1. Analyze current data layout
  2. Generate clustering plan
  3. Configure clustering strategy
  4. Execute clustering job
  5. Commit and validate results

Usage:
    python scripts/run_clustering.py --config config/defaults.yaml
    python scripts/run_clustering.py --path hdfs:///user/hudi/my_table
    python scripts/run_clustering.py --path /tmp/hudi_table --sort-columns city,ts --schedule
    python scripts/run_clustering.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.clustering.pipeline import ClusteringPipeline
from src.config.clustering_config import ClusteringConfig, ExecutionSequence

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        "--config",
        type=str,
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--path",
        type=str,
        help="Base path for the Hudi table (overrides config file)",
    )
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="Schedule a new clustering plan before execution",
    )
    parser.add_argument(
        "--sort-columns",
        type=str,
        default="",
        help="Comma-separated columns to sort by (e.g., 'city,ts')",
    )
    parser.add_argument(
        "--sort-memory",
        type=int,
        default=128,
        help="Sort memory in MB (default: 128)",
    )
    parser.add_argument(
        "--clustering-tasks",
        type=int,
        default=-1,
        help="Parallelism for clustering operators (-1 = auto)",
    )
    parser.add_argument(
        "--max-num-groups",
        type=int,
        default=30,
        help="Maximum clustering groups per plan (default: 30)",
    )
    parser.add_argument(
        "--target-file-max-bytes",
        type=int,
        default=1024 * 1024 * 1024,
        help="Target output file size in bytes (default: 1 GB)",
    )
    parser.add_argument(
        "--small-file-limit",
        type=int,
        default=600,
        help="Small file threshold in MB (default: 600)",
    )
    parser.add_argument(
        "--seq",
        type=str,
        choices=["FIFO", "LIFO"],
        default="FIFO",
        help="Execution order for pending plans (default: FIFO)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print detailed reports at each step",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Analyze and plan only; do not execute clustering",
    )

    return parser.parse_args()


def build_config(args: argparse.Namespace) -> ClusteringConfig:
    """Build ClusteringConfig from CLI arguments and optional YAML file."""
    if args.config:
        config = ClusteringConfig.from_yaml(args.config)
    else:
        config = ClusteringConfig()

    # CLI overrides
    if args.path:
        config.path = args.path
    if args.schedule:
        config.schedule = True
    if args.sort_columns:
        config.sort_columns = args.sort_columns
    if args.sort_memory != 128:
        config.sort_memory_mb = args.sort_memory
    if args.clustering_tasks != -1:
        config.clustering_tasks = args.clustering_tasks
    if args.max_num_groups != 30:
        config.max_num_groups = args.max_num_groups
    if args.target_file_max_bytes != 1024 * 1024 * 1024:
        config.target_file_max_bytes = args.target_file_max_bytes
    if args.small_file_limit != 600:
        config.small_file_limit_mb = args.small_file_limit
    config.seq = ExecutionSequence(args.seq)

    return config


def main() -> None:
    args = parse_args()

    # Default path for demo if nothing else is specified
    if not args.config and not args.path:
        args.path = "hdfs://namenode:8020/user/hudi/demo_table"
        logger.info("No path specified; using demo path: %s", args.path)

    config = build_config(args)
    config.validate()

    logger.info("Clustering workflow starting")
    logger.info("\n%s", config.summary())

    if args.dry_run:
        logger.info("Dry-run mode: analyzing layout and generating plan only")
        from src.clustering.layout_analyzer import LayoutAnalyzer
        from src.clustering.planner import ClusteringPlanner
        from src.clustering.strategy import ClusteringStrategy

        analyzer = LayoutAnalyzer(config)
        analysis = analyzer.analyze()
        analyzer.print_report(analysis)

        if analysis.clustering_recommended:
            planner = ClusteringPlanner(config)
            plan = planner.generate_plan(analysis)
            planner.print_plan(plan)

            strategy = ClusteringStrategy(config)
            strategy_config = strategy.configure()
            strategy.print_strategy(strategy_config)
        return

    pipeline = ClusteringPipeline(config)
    result = pipeline.run(verbose=args.verbose or True)

    if result.success:
        logger.info("Clustering workflow completed successfully.")
    else:
        logger.error("Clustering workflow failed: %s", result.error_message)
        sys.exit(1)


if __name__ == "__main__":
    main()
