# Apache Hudi Flink Table Clustering

> Optimize Hudi table data layout using Flink-based clustering to improve query performance through better data locality and reduced small files.

## Overview

### What is this?

This repository demonstrates the end-to-end workflow for clustering Apache Hudi tables using Apache Flink. Clustering reorganizes data files within a Hudi table by rewriting file groups so that data is better sorted, small files are merged into larger ones, and records are colocated by query-relevant columns. The result is faster query performance and more efficient storage.

### Why use this?

Over time, Hudi tables accumulate small files from frequent writes, leading to degraded read performance. File sizes become uneven, and data within files is not ordered by the columns your queries filter on. Without clustering, queries scan more data than necessary and pay higher I/O overhead from many small files.

Clustering solves this by:
- Merging small files into target-sized files (default 1 GB)
- Sorting data by specified columns for better data skipping
- Atomically replacing old file groups with optimized ones

### When to use this?

- After bulk loads that produce many small files
- When query performance degrades due to suboptimal data layout
- When access patterns change and data should be reorganized around new sort columns
- Periodically as a table maintenance operation (can run as a continuous Flink service)

**Example use cases:**
- Sort ride-hailing trip data by `city` and `timestamp` for efficient range queries
- Merge hundreds of small Parquet files after a streaming ingestion backfill
- Resize consistent-hash buckets when data volume changes significantly

---

## Quick Start

### Prerequisites

- Python 3.10+
- pip

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-hudi-flink-table-clustering.git
cd workflow-apache-hudi-flink-table-clustering
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full clustering pipeline with verbose output
python scripts/run_clustering.py --path hdfs:///user/hudi/my_table --schedule --verbose

# Analyze layout only (dry run)
python scripts/run_clustering.py --path hdfs:///user/hudi/my_table --dry-run

# Cluster with sorting by specific columns
python scripts/run_clustering.py --path hdfs:///user/hudi/my_table --sort-columns city,ts --schedule

# Use a YAML configuration file
python scripts/run_clustering.py --config src/config/defaults.yaml --verbose

# Analyze table layout independently
python scripts/analyze_layout.py --path hdfs:///user/hudi/my_table
```

---

## Project Structure

```
workflow-apache-hudi-flink-table-clustering/
├── README.md
├── requirements.txt
├── .gitignore
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── __init__.py
│   │   ├── clustering_config.py   # Configuration (mirrors FlinkClusteringConfig.java)
│   │   └── defaults.yaml          # Default configuration values
│   ├── clustering/
│   │   ├── __init__.py
│   │   ├── layout_analyzer.py     # Step 1: Analyze current data layout
│   │   ├── planner.py             # Step 2: Generate clustering plan
│   │   ├── strategy.py            # Step 3: Configure sort/partition strategy
│   │   ├── executor.py            # Step 4: Execute clustering job
│   │   ├── committer.py           # Step 5: Commit and validate results
│   │   └── pipeline.py            # End-to-end pipeline orchestrator
│   └── utils/
│       ├── __init__.py
│       └── helpers.py             # Shared utility functions
├── scripts/
│   ├── run_clustering.py          # Main entry point for the full workflow
│   └── analyze_layout.py          # Standalone layout analysis tool
└── tests/
    ├── __init__.py
    └── test_clustering_pipeline.py  # Unit and integration tests
```

**Why this structure?** The repository follows a data pipeline pattern with each workflow step as a separate module. This mirrors how the Hudi source code organizes clustering: plan generation, strategy configuration, execution, and commit are distinct operator classes that form a Flink DAG. Separating them makes each step independently testable and easier to understand.

---

## Configuration

Configuration can be provided via YAML file, CLI arguments, or both (CLI overrides YAML).

### YAML Configuration

```yaml
# src/config/defaults.yaml
path: "hdfs://namenode:8020/user/hudi/my_table"
schedule: true
sort_columns: "city,ts"
sort_memory_mb: 128
target_file_max_bytes: 1073741824  # 1 GB
small_file_limit_mb: 600
max_num_groups: 30
seq: "FIFO"
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `path` | Base path for the Hudi table (HDFS, S3, local) | *required* |
| `schedule` | Schedule a new clustering plan before execution | `false` |
| `sort_columns` | Comma-separated columns to sort by | `""` (no sort) |
| `sort_memory_mb` | Memory for sort operations | `128` |
| `target_file_max_bytes` | Target output file size | `1073741824` (1 GB) |
| `small_file_limit_mb` | Files below this are clustering candidates | `600` |
| `max_num_groups` | Max clustering groups per plan | `30` |
| `clustering_tasks` | Parallelism (-1 = auto) | `-1` |
| `seq` | Plan execution order: FIFO or LIFO | `FIFO` |
| `service_mode` | Run as a continuous service | `false` |
| `min_clustering_interval_seconds` | Min interval between runs in service mode | `600` |
| `plan_strategy_class` | Plan strategy (size-based or consistent-bucket) | `FlinkSizeBasedClusteringPlanStrategy` |

---

## Detailed Usage

### Step-by-Step Guide

The workflow executes five steps, each corresponding to a module in `src/clustering/`:

**Step 1: Analyze Current Layout** (`layout_analyzer.py`)
Scans the Hudi table's file system view to count small files, measure size variance, and determine if clustering is beneficial. Corresponds to `ClusteringUtil.validateClusteringScheduling()` and `OptionsResolver.needsAsyncClustering()` in the Hudi source.

**Step 2: Generate Clustering Plan** (`planner.py`)
Selects eligible file groups (smaller than `small_file_limit_mb`) and groups them into clustering groups. The plan is recorded on the Hudi timeline. Corresponds to `ClusteringPlanOperator` and `ClusteringPlanStrategy` in the Hudi source.

**Step 3: Configure Strategy** (`strategy.py`)
Resolves the execution strategy: which plan strategy class to use, how to sort data (linear, Z-order, Hilbert), and file size targets. Corresponds to `FlinkSizeBasedClusteringPlanStrategy` and `SortOperatorGen` in the Hudi source.

**Step 4: Execute Clustering** (`executor.py`)
Reads file groups, optionally sorts records, and writes new optimized files. Each group is processed independently. Corresponds to `ClusteringOperator.doClustering()` in the Hudi source, which uses `HoodieFileGroupReader` for reading and `BulkInsertWriterHelper` for writing.

**Step 5: Commit and Validate** (`committer.py`)
Atomically commits the clustering result as a `REPLACE_COMMIT` on the Hudi timeline, swapping old file groups for new ones. Validates write results and optionally runs inline cleaning. Corresponds to `ClusteringCommitSink` in the Hudi source.

### Sort Strategy Selection

| Strategy | Best for | Columns |
|----------|----------|---------|
| LINEAR | Single-column range queries | 1 |
| ZORDER | Multi-dimensional range queries | 2-4 |
| HILBERT | Mixed point and range queries | 2-4 |
| NONE | No sorting needed | 0 |

### Flink DAG Architecture

In production Hudi, the clustering pipeline runs as a Flink streaming DAG:

```
ClusteringPlanSourceFunction  (emits plan events)
  → rebalance()               (distributes across tasks)
  → ClusteringOperator         (reads, sorts, writes; parallelism=N)
  → ClusteringCommitSink       (commits results; parallelism=1)
```

This repository simulates this pipeline sequentially in Python for educational purposes.

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

The project uses type hints throughout. Run type checking with:

```bash
pip install mypy
mypy src/
```

---

## References

- [Apache Hudi Clustering Documentation](https://hudi.apache.org/docs/clustering)
- [Apache Hudi GitHub Repository](https://github.com/apache/hudi)
- [Hudi Table Services Overview](https://hudi.apache.org/docs/hoodie_cleaner)
- Key source files in the Hudi repository:
  - `hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/sink/clustering/HoodieFlinkClusteringJob.java`
  - `hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/sink/clustering/ClusteringOperator.java`
  - `hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/sink/clustering/ClusteringCommitSink.java`
  - `hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/util/ClusteringUtil.java`

---

## License

This project is for educational purposes, demonstrating the Apache Hudi Flink clustering workflow. Apache Hudi is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
