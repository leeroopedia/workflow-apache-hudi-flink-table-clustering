"""
Step 5: Commit and validate clustering results.

Performs the atomic commit that replaces old file groups with new ones
on the Hudi timeline. Validates write results and optionally runs
inline cleaning to remove old files.

Corresponds to the Hudi source:
  - ClusteringCommitSink (sink/clustering/ClusteringCommitSink.java:L111-246)
  - ClusteringUtil.rollbackClustering (util/ClusteringUtil.java)
  - writeClient.completeTableService(TableServiceType.CLUSTER, ...)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Optional

from src.clustering.executor import ClusteringCommitEvent, WriteStatus
from src.clustering.planner import ClusteringPlan
from src.config.clustering_config import ClusteringConfig

logger = logging.getLogger(__name__)


@dataclass
class CommitMetadata:
    """Metadata for a completed clustering commit.

    Mirrors HoodieCommitMetadata in the Hudi source.

    Attributes:
        instant_time: The committed clustering instant.
        operation_type: Always "CLUSTER" for clustering commits.
        partition_to_replaced_file_ids: Old files replaced per partition.
        partition_to_new_file_ids: New files created per partition.
        total_records_written: Total records in new files.
        total_bytes_written: Total size of new files.
        total_files_updated: Number of old files replaced.
        total_files_created: Number of new files created.
    """

    instant_time: str
    operation_type: str = "CLUSTER"
    partition_to_replaced_file_ids: dict[str, list[str]] = field(default_factory=dict)
    partition_to_new_file_ids: dict[str, list[str]] = field(default_factory=dict)
    total_records_written: int = 0
    total_bytes_written: int = 0
    total_files_updated: int = 0
    total_files_created: int = 0


@dataclass
class CommitResult:
    """Result of a clustering commit attempt.

    Attributes:
        success: Whether the commit succeeded.
        metadata: Commit metadata (if successful).
        error_message: Error description (if failed).
        rolled_back: Whether the clustering was rolled back.
    """

    success: bool
    metadata: Optional[CommitMetadata] = None
    error_message: Optional[str] = None
    rolled_back: bool = False


class ClusteringCommitter:
    """Commits clustering results to the Hudi timeline.

    This corresponds to Step 5 of the clustering workflow. It aggregates
    write statuses from all clustering tasks, validates them, and
    performs the atomic commit that replaces old file groups.

    In the Hudi source, ClusteringCommitSink:
      1. Receives ClusteringCommitEvent from all parallel clustering tasks
      2. Buffers events by instant time + file IDs
      3. When all events are received, validates write results
      4. Calls writeClient.completeTableService(CLUSTER, ...) for atomic commit
      5. Optionally runs inline cleanup (cleaning old file versions)
      6. On failure, rolls back via ClusteringUtil.rollbackClustering()

    The commit creates a REPLACE_COMMIT action on the timeline with a
    partitionToReplaceFileIds mapping that atomically swaps old files
    for new ones.

    Example:
        >>> committer = ClusteringCommitter(config)
        >>> result = committer.commit(plan, events)
        >>> if result.success:
        ...     print(f"Committed {result.metadata.total_files_created} new files")
    """

    def __init__(self, config: ClusteringConfig) -> None:
        self.config = config
        # Buffer for events (in Hudi: Map<String, Map<String, ClusteringCommitEvent>>)
        self._commit_buffer: dict[str, list[ClusteringCommitEvent]] = {}

    def commit(
        self,
        plan: ClusteringPlan,
        events: list[ClusteringCommitEvent],
    ) -> CommitResult:
        """Commit the clustering results.

        Validates all events, builds commit metadata, and performs
        the atomic commit on the Hudi timeline.

        Args:
            plan: The clustering plan that was executed.
            events: Commit events from all clustering tasks.

        Returns:
            CommitResult indicating success or failure.
        """
        instant = plan.instant_time
        logger.info(
            "Committing clustering instant %s (%d events for %d groups)",
            instant,
            len(events),
            plan.total_groups,
        )

        # Check if all events are received
        if len(events) != plan.total_groups:
            msg = (
                f"Expected {plan.total_groups} events but received {len(events)}. "
                f"Some clustering tasks may not have completed."
            )
            logger.warning(msg)

        # Check for failures
        failed_events = [e for e in events if e.failed]
        if failed_events:
            logger.error(
                "%d clustering group(s) failed. Rolling back instant %s.",
                len(failed_events),
                instant,
            )
            self._rollback(instant)
            return CommitResult(
                success=False,
                error_message=f"{len(failed_events)} group(s) failed",
                rolled_back=True,
            )

        # Validate write results
        validation_error = self._validate_write_results(plan, events)
        if validation_error:
            logger.error("Validation failed: %s. Rolling back.", validation_error)
            self._rollback(instant)
            return CommitResult(
                success=False,
                error_message=validation_error,
                rolled_back=True,
            )

        # Build commit metadata
        metadata = self._build_commit_metadata(instant, plan, events)

        # Perform the atomic commit
        self._do_commit(metadata)

        # Optional: inline cleaning
        if not self.config.clean_async_enabled:
            self._run_inline_clean(metadata)

        logger.info(
            "Clustering instant %s committed successfully: "
            "%d files replaced -> %d new files, %d records",
            instant,
            metadata.total_files_updated,
            metadata.total_files_created,
            metadata.total_records_written,
        )

        return CommitResult(success=True, metadata=metadata)

    def _validate_write_results(
        self, plan: ClusteringPlan, events: list[ClusteringCommitEvent]
    ) -> Optional[str]:
        """Validate that all clustering groups produced valid output.

        Mirrors ClusteringCommitSink.validateWriteResult() in Hudi.
        Checks that:
          - At least one WriteStatus was produced per group
          - No error records exist (unless IGNORE_FAILED is set)

        Returns:
            Error message string, or None if valid.
        """
        for event in events:
            if not event.write_statuses:
                return (
                    f"No write statuses for group with files: {event.file_ids}"
                )

            total_errors = sum(ws.total_error_records for ws in event.write_statuses)
            if total_errors > 0:
                return (
                    f"Found {total_errors} error records in group {event.file_ids}"
                )

        return None

    def _build_commit_metadata(
        self,
        instant: str,
        plan: ClusteringPlan,
        events: list[ClusteringCommitEvent],
    ) -> CommitMetadata:
        """Build HoodieCommitMetadata from clustering results.

        Constructs the metadata that will be written to the Hudi timeline,
        including the mapping of old files to new files per partition.
        """
        metadata = CommitMetadata(instant_time=instant)

        # Collect old file IDs from the plan (files being replaced)
        for group in plan.groups:
            for op in group.operations:
                metadata.partition_to_replaced_file_ids.setdefault(
                    op.partition_path, []
                ).append(op.file_id)
                metadata.total_files_updated += 1

        # Collect new file IDs from write statuses
        for event in events:
            if event.write_statuses:
                for ws in event.write_statuses:
                    metadata.partition_to_new_file_ids.setdefault(
                        ws.partition_path, []
                    ).append(ws.file_id)
                    metadata.total_records_written += ws.total_records
                    metadata.total_bytes_written += ws.file_size_bytes
                    metadata.total_files_created += 1

        return metadata

    def _do_commit(self, metadata: CommitMetadata) -> None:
        """Perform the atomic commit on the Hudi timeline.

        In Hudi, this calls:
          writeClient.completeTableService(
              TableServiceType.CLUSTER,
              commitMetadata,
              table,
              instantTime
          )

        The commit action type is REPLACE_COMMIT, which atomically
        swaps old file groups for new ones. Concurrent readers continue
        to see old files until the commit is visible.
        """
        logger.info(
            "Performing REPLACE_COMMIT for instant %s", metadata.instant_time
        )

        for partition, old_ids in metadata.partition_to_replaced_file_ids.items():
            new_ids = metadata.partition_to_new_file_ids.get(partition, [])
            logger.info(
                "  Partition %s: replacing %d file(s) with %d file(s)",
                partition,
                len(old_ids),
                len(new_ids),
            )

        # In production, this writes to the Hudi timeline on storage.
        logger.info(
            "Timeline transition: %s REQUESTED -> INFLIGHT -> COMPLETED",
            metadata.instant_time,
        )

    def _rollback(self, instant: str) -> None:
        """Roll back a failed clustering instant.

        Mirrors ClusteringUtil.rollbackClustering() in the Hudi source.
        Transitions the instant back to REQUESTED state and cleans up
        any partially written files.
        """
        logger.warning("Rolling back clustering instant: %s", instant)
        # In production:
        #   ClusteringUtil.rollbackClustering(table, writeClient, instant)
        #   This deletes inflight files and resets the timeline instant.
        logger.info("Rollback complete for instant %s", instant)

    def _run_inline_clean(self, metadata: CommitMetadata) -> None:
        """Run inline cleaning to remove old file versions.

        When clean_async_enabled is False, cleaning runs synchronously
        after the clustering commit. This removes old file groups that
        were replaced, subject to the retention policy.
        """
        logger.info("Running inline clean (policy=%s)", self.config.clean_policy.value)
        total_replaced = sum(
            len(ids) for ids in metadata.partition_to_replaced_file_ids.values()
        )
        logger.info(
            "Marked %d old file(s) for cleaning (retain_commits=%d)",
            total_replaced,
            self.config.clean_retain_commits,
        )

    def print_commit_result(self, result: CommitResult) -> None:
        """Print a formatted commit result."""
        print(f"\n{'=' * 60}")
        print(f"  Clustering Commit Result")
        print(f"{'=' * 60}")

        if result.success and result.metadata:
            md = result.metadata
            print(f"  Status:              SUCCESS")
            print(f"  Instant:             {md.instant_time}")
            print(f"  Operation:           {md.operation_type} (REPLACE_COMMIT)")
            print(f"  Files replaced:      {md.total_files_updated}")
            print(f"  Files created:       {md.total_files_created}")
            print(f"  Records written:     {md.total_records_written:,}")
            print(f"  Bytes written:       {md.total_bytes_written / (1024 * 1024):.1f} MB")
            print()
            for partition in md.partition_to_replaced_file_ids:
                old = md.partition_to_replaced_file_ids[partition]
                new = md.partition_to_new_file_ids.get(partition, [])
                print(f"  {partition}:")
                print(f"    Replaced: {old}")
                print(f"    Created:  {new}")
        else:
            print(f"  Status:              FAILED")
            print(f"  Error:               {result.error_message}")
            print(f"  Rolled back:         {result.rolled_back}")

        print(f"{'=' * 60}\n")
