"""Load-aware chunk placement, read balancing, and recovery planning scheduler."""

from __future__ import annotations

from dataclasses import dataclass

from src.master.metadata_db import NodeRecord, UnderReplicatedChunk


@dataclass(frozen=True)
class ReplicationTask:
    chunk_id: str
    file_id: str
    chunk_index: int
    checksum: str
    source_node: NodeRecord
    target_node: NodeRecord


class PlacementScheduler:
    """Schedules chunk placement and recovery replicas evenly across dynamic ONLINE nodes."""

    def select_target_nodes(
        self,
        online_nodes: list[NodeRecord],
        replication_factor: int,
        chunk_index: int,
        pending_counts: dict[str, int] | None = None,
        stored_counts: dict[str, int] | None = None,
    ) -> list[NodeRecord]:
        """Select up to `replication_factor` distinct ONLINE nodes for one chunk.

        Uses load-aware sorting (fewest total/pending chunks, largest free space,
        lowest CPU) with cyclic tie-breaking by `chunk_index` so multi-chunk files
        spread cleanly across all nodes in the cluster.
        """
        if not online_nodes or replication_factor <= 0:
            return []

        pending = pending_counts if pending_counts is not None else {}
        stored = stored_counts if stored_counts is not None else {}
        target_count = min(replication_factor, len(online_nodes))

        # Rotate base order deterministically so equal-load nodes take turns across chunks
        n_nodes = len(online_nodes)
        offset = chunk_index % n_nodes
        rotated_pos = {
            node.node_id: (idx - offset) % n_nodes
            for idx, node in enumerate(sorted(online_nodes, key=lambda n: n.node_id))
        }

        ranked = sorted(
            online_nodes,
            key=lambda node: (
                stored.get(node.node_id, node.chunk_count) + pending.get(node.node_id, 0),
                round(node.cpu_percent, 1),
                -node.disk_free_bytes,
                rotated_pos[node.node_id],
            ),
        )
        selected = ranked[:target_count]
        for node in selected:
            pending[node.node_id] = pending.get(node.node_id, 0) + 1
        return selected

    def select_read_order(
        self,
        replica_nodes: list[NodeRecord],
        chunk_index: int,
    ) -> list[NodeRecord]:
        """Order candidate ONLINE replica nodes to balance parallel download load."""
        if not replica_nodes:
            return []
        ranked = sorted(
            replica_nodes,
            key=lambda node: (round(node.cpu_percent, 1), node.chunk_count, node.node_id),
        )
        shift = chunk_index % len(ranked)
        return ranked[shift:] + ranked[:shift]

    def build_recovery_plan(
        self,
        under_replicated: list[UnderReplicatedChunk],
        online_nodes: list[NodeRecord],
        stored_counts: dict[str, int],
        max_tasks: int = 32,
    ) -> list[ReplicationTask]:
        """Generate peer-to-peer replication tasks to restore target replication factor."""
        if not under_replicated or len(online_nodes) < 2 or max_tasks <= 0:
            return []

        node_by_id = {n.node_id: n for n in online_nodes}
        pending_target_adds: dict[str, int] = {}
        tasks: list[ReplicationTask] = []

        for item in under_replicated:
            if len(tasks) >= max_tasks:
                break

            healthy_sources = [
                node_by_id[nid]
                for nid in item.healthy_online_node_ids
                if nid in node_by_id
            ]
            if not healthy_sources:
                continue

            effective_rf = min(item.replication_factor, len(online_nodes))
            needed = effective_rf - len(healthy_sources)
            if needed <= 0:
                continue

            existing_set = set(item.healthy_online_node_ids)
            candidate_targets = [n for n in online_nodes if n.node_id not in existing_set]
            if not candidate_targets:
                continue

            # Sort sources by lowest CPU & chunk load
            sources_sorted = sorted(
                healthy_sources,
                key=lambda n: (round(n.cpu_percent, 1), stored_counts.get(n.node_id, n.chunk_count), n.node_id),
            )
            # Sort targets by lowest projected chunk count & highest free disk
            targets_sorted = sorted(
                candidate_targets,
                key=lambda n: (
                    stored_counts.get(n.node_id, n.chunk_count) + pending_target_adds.get(n.node_id, 0),
                    round(n.cpu_percent, 1),
                    -n.disk_free_bytes,
                    n.node_id,
                ),
            )

            for idx in range(min(needed, len(targets_sorted))):
                if len(tasks) >= max_tasks:
                    break
                target = targets_sorted[idx]
                source = sources_sorted[idx % len(sources_sorted)]
                tasks.append(
                    ReplicationTask(
                        chunk_id=item.chunk_id,
                        file_id=item.file_id,
                        chunk_index=item.chunk_index,
                        checksum=item.checksum,
                        source_node=source,
                        target_node=target,
                    )
                )
                pending_target_adds[target.node_id] = pending_target_adds.get(target.node_id, 0) + 1

        return tasks
