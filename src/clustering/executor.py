"""
Step 4: Execute the Flink clustering job.

Reads selected file groups, applies the sorting or partitioning strategy,
and writes new optimized file groups. Each clustering group is processed
independently and in parallel across the Flink cluster.

Corresponds to the Hudi source:
  - ClusteringOperator (sink/clustering/ClusteringOperator.java:L189-267)
  - HoodieFlinkClusteringJob (sink/clustering/HoodieFlinkClusteringJob.java:L81-414)
  - BulkInsertWriterHelper for writing new files
  - BinaryExternalSorter for sort operations
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from typing import Optional

from src.clustering.planner import ClusteringGroup, ClusteringOperation, ClusteringPlan, ClusteringPlanEvent
from src.clustering.strategy import SortSpec, StrategyConfig
from src.config.clustering_config import ClusteringConfig

logger = logging.getLogger(__name__)


@dataclass
class WriteStatus:
    """Status of a single file write operation during clustering.

    Mirrors org.apache.hudi.client.WriteStatus in the Hudi source.

    Attributes:
        file_id: Identifier of the written file.
        partition_path: Partition the file belongs to.
        total_records: Number of records written.
        total_error_records: Number of records that failed to write.
        file_size_bytes: Size of the output file.
    """

    file_id: str
    partition_path: str
    total_records: int = 0
    total_error_records: int = 0
    file_size_bytes: int = 0

    @property
    def success(self) -> bool:
        return self.total_error_records == 0


@dataclass
class ClusteringCommitEvent:
    """Result event from clustering execution for a single group.

    Mirrors ClusteringCommitEvent in the Hudi source. Emitted by each
    clustering operator task after processing a group.

    Attributes:
        instant: Clustering instant time.
        file_ids: Comma-separated input file IDs that were clustered.
        write_statuses: Write results (None if failed).
        task_id: Parallel task identifier.
    """

    instant: str
    file_ids: str
    write_statuses: Optional[list[WriteStatus]] = None
    task_id: int = 0

    @property
    def failed(self) -> bool:
        return self.write_statuses is None


class ClusteringExecutor:
    """Executes the Flink clustering pipeline.

    This corresponds to Step 4 of the clustering workflow. It orchestrates
    the Flink DAG that reads, optionally sorts, and rewrites file groups.

    In the Hudi source, the execution pipeline is:
      ClusteringPlanSourceFunction  (emits plan events)
        -> rebalance()              (distributes across tasks)
        -> ClusteringOperator       (reads, sorts, writes; parallelism=N)
        -> ClusteringCommitSink     (commits results; parallelism=1)

    The ClusteringOperator:
      1. Reads records from file groups (base + log files via HoodieFileGroupReader)
      2. Optionally sorts using BinaryExternalSorter
      3. Writes new files via BulkInsertWriterHelper
      4. Emits ClusteringCommitEvent with write statuses

    Example:
        >>> executor = ClusteringExecutor(config, strategy_config)
        >>> events = executor.execute(plan)
        >>> for event in events:
        ...     print(f"Group {event.file_ids}: {'OK' if not event.failed else 'FAILED'}")
    """

    def __init__(self, config: ClusteringConfig, strategy: StrategyConfig) -> None:
        self.config = config
        self.strategy = strategy

    def execute(self, plan: ClusteringPlan) -> list[ClusteringCommitEvent]:
        """Execute the clustering plan.

        Processes each clustering group, reading input files, optionally
        sorting, and writing new optimized files.

        Args:
            plan: The clustering plan from Step 2.

        Returns:
            List of ClusteringCommitEvent objects (one per group).
        """
        if not plan.groups:
            logger.info("Empty clustering plan; nothing to execute.")
            return []

        parallelism = self._resolve_parallelism(plan)
        logger.info(
            "Executing clustering plan %s: %d groups, parallelism=%d",
            plan.instant_time,
            plan.total_groups,
            parallelism,
        )

        events: list[ClusteringCommitEvent] = []
        for idx, group in enumerate(plan.groups):
            task_id = idx % parallelism
            logger.info(
                "Processing group %d/%d (task=%d, files=%d)",
                idx + 1,
                plan.total_groups,
                task_id,
                group.file_count,
            )

            event = self._execute_group(
                instant=plan.instant_time,
                group=group,
                strategy_params=plan.strategy_params,
                task_id=task_id,
            )
            events.append(event)

        succeeded = sum(1 for e in events if not e.failed)
        failed = sum(1 for e in events if e.failed)
        logger.info(
            "Clustering execution complete: %d succeeded, %d failed",
            succeeded,
            failed,
        )

        return events

    def _execute_group(
        self,
        instant: str,
        group: ClusteringGroup,
        strategy_params: dict[str, str],
        task_id: int,
    ) -> ClusteringCommitEvent:
        """Execute clustering for a single group.

        Mirrors ClusteringOperator.doClustering() in the Hudi source.
        Steps:
          1. Read records from file groups
          2. Optionally sort records
          3. Write new files via bulk insert
          4. Return commit event with write statuses

        Args:
            instant: Clustering instant time.
            group: The clustering group to process.
            strategy_params: Strategy parameters (e.g., sort columns).
            task_id: Parallel task identifier.

        Returns:
            ClusteringCommitEvent with write results.
        """
        file_ids = ",".join(op.file_id for op in group.operations)

        try:
            # Step 1: Read records from input files
            records = self._read_file_group(group)
            logger.info(
                "Read %d records from %d file(s)",
                len(records),
                group.file_count,
            )

            # Step 2: Sort if configured
            sort_columns = strategy_params.get("sort_columns", "")
            if sort_columns and self.strategy.sort_spec.enabled:
                records = self._sort_records(
                    records, self.strategy.sort_spec
                )
                logger.info(
                    "Sorted %d records by columns: %s",
                    len(records),
                    sort_columns,
                )

            # Step 3: Write new files
            write_statuses = self._write_new_files(
                instant, group, records
            )
            logger.info(
                "Wrote %d new file(s) for group %s",
                len(write_statuses),
                group.group_id,
            )

            return ClusteringCommitEvent(
                instant=instant,
                file_ids=file_ids,
                write_statuses=write_statuses,
                task_id=task_id,
            )

        except Exception as e:
            logger.error(
                "Clustering failed for group %s: %s",
                group.group_id,
                e,
            )
            return ClusteringCommitEvent(
                instant=instant,
                file_ids=file_ids,
                write_statuses=None,
                task_id=task_id,
            )

    def _read_file_group(
        self, group: ClusteringGroup
    ) -> list[dict]:
        """Read records from the file group's input files.

        In Hudi, this uses two paths:
          - readRecordsForGroupWithLogs(): HoodieFileGroupReader merges base + logs
          - readRecordsForGroupBaseFiles(): reads only Parquet base files

        Here we simulate reading with sample data for demonstration.
        """
        records: list[dict] = []
        for op in group.operations:
            has_logs = bool(op.delta_file_paths)
            if has_logs:
                logger.debug(
                    "Reading %s with %d log files (using HoodieFileGroupReader)",
                    op.file_id,
                    len(op.delta_file_paths),
                )
            else:
                logger.debug(
                    "Reading %s base file only (using HoodieRowDataParquetReader)",
                    op.file_id,
                )

            # Simulated records
            batch_size = 1000
            for i in range(batch_size):
                records.append(
                    {
                        "_hoodie_record_key": f"{op.file_id}-{i}",
                        "_hoodie_partition_path": op.partition_path,
                        "city": ["NYC", "SF", "LA", "CHI", "SEA"][i % 5],
                        "ts": 1700000000 + i * 60,
                        "amount": round(10.0 + (i % 100) * 1.5, 2),
                    }
                )

        return records

    def _sort_records(
        self, records: list[dict], sort_spec: SortSpec
    ) -> list[dict]:
        """Sort records according to the sort specification.

        In Hudi, this uses Flink's BinaryExternalSorter with code-generated
        comparators from SortOperatorGen. The sorter uses managed memory
        and can spill to disk for large datasets.

        Here we use Python's built-in sort for demonstration.
        """
        if not sort_spec.enabled:
            return records

        def sort_key(record: dict) -> tuple:
            return tuple(record.get(col, "") for col in sort_spec.columns)

        return sorted(records, key=sort_key)

    def _write_new_files(
        self,
        instant: str,
        group: ClusteringGroup,
        records: list[dict],
    ) -> list[WriteStatus]:
        """Write records to new optimized file groups.

        In Hudi, this uses BulkInsertWriterHelper which creates new
        Parquet files up to the target file size.

        Here we simulate the write and return WriteStatus objects.
        """
        target_records_per_file = max(1, len(records) // group.num_output_file_groups)
        write_statuses: list[WriteStatus] = []
        partition = group.operations[0].partition_path if group.operations else ""

        for i in range(group.num_output_file_groups):
            start = i * target_records_per_file
            end = (
                len(records)
                if i == group.num_output_file_groups - 1
                else (i + 1) * target_records_per_file
            )
            chunk = records[start:end]

            new_file_id = f"fg-{uuid.uuid4().hex[:8]}"
            estimated_size = len(chunk) * 500  # ~500 bytes per record estimate

            ws = WriteStatus(
                file_id=new_file_id,
                partition_path=partition,
                total_records=len(chunk),
                total_error_records=0,
                file_size_bytes=estimated_size,
            )
            write_statuses.append(ws)
            logger.debug(
                "Wrote file %s: %d records, %d bytes",
                new_file_id,
                ws.total_records,
                ws.file_size_bytes,
            )

        return write_statuses

    def _resolve_parallelism(self, plan: ClusteringPlan) -> int:
        """Determine execution parallelism.

        In Hudi, this is min(clustering_tasks, plan.inputGroups.size()).
        If clustering_tasks is -1, it defaults to the number of groups.
        """
        if self.config.clustering_tasks <= 0:
            return plan.total_groups
        return min(self.config.clustering_tasks, plan.total_groups)

    def print_execution_summary(
        self, events: list[ClusteringCommitEvent]
    ) -> None:
        """Print a formatted execution summary."""
        print(f"\n{'=' * 60}")
        print(f"  Clustering Execution Summary")
        print(f"{'=' * 60}")
        total_records = 0
        total_bytes = 0
        total_files = 0

        for event in events:
            status = "FAILED" if event.failed else "OK"
            print(f"  Task {event.task_id} [{status}]: files={event.file_ids}")
            if event.write_statuses:
                for ws in event.write_statuses:
                    total_records += ws.total_records
                    total_bytes += ws.file_size_bytes
                    total_files += 1
                    print(
                        f"    -> {ws.file_id}: "
                        f"{ws.total_records} records, "
                        f"{ws.file_size_bytes / (1024 * 1024):.1f} MB"
                    )

        print()
        print(f"  Total output files:   {total_files}")
        print(f"  Total records:        {total_records:,}")
        print(f"  Total output size:    {total_bytes / (1024 * 1024):.1f} MB")
        print(f"{'=' * 60}\n")
