#!/usr/bin/env python3
"""
Analyze the data layout of a Hudi table.

Performs Step 1 of the clustering workflow: inspects the file group
structure and determines if clustering would be beneficial.

Usage:
    python scripts/analyze_layout.py --path hdfs:///user/hudi/my_table
    python scripts/analyze_layout.py --config config/defaults.yaml
    python scripts/analyze_layout.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.clustering.layout_analyzer import LayoutAnalyzer
from src.config.clustering_config import ClusteringConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--path",
        type=str,
        help="Base path for the Hudi table",
    )
    parser.add_argument(
        "--config",
        type=str,
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--small-file-limit",
        type=int,
        default=600,
        help="Small file threshold in MB (default: 600)",
    )
    args = parser.parse_args()

    if args.config:
        config = ClusteringConfig.from_yaml(args.config)
    else:
        config = ClusteringConfig(
            path=args.path or "hdfs://namenode:8020/user/hudi/demo_table"
        )

    if args.small_file_limit != 600:
        config.small_file_limit_mb = args.small_file_limit

    config.validate()

    analyzer = LayoutAnalyzer(config)

    # Validate configuration
    errors = analyzer.validate_configuration()
    if errors:
        for err in errors:
            logger.error("Configuration error: %s", err)
        sys.exit(1)

    # Run analysis
    analysis = analyzer.analyze()
    analyzer.print_report(analysis)

    if analysis.clustering_recommended:
        print("Next step: Generate a clustering plan with:")
        print(f"  python scripts/run_clustering.py --path {config.path} --schedule")


if __name__ == "__main__":
    main()
