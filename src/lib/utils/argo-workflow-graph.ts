import type {
  ArgoWorkflowGraph,
  ArgoWorkflowGraphEdge,
  ArgoWorkflowGraphNode,
} from "@/lib/types";

export interface CompactedWorkflowGraph {
  nodes: ArgoWorkflowGraphNode[];
  edges: ArgoWorkflowGraphEdge[];
}

const STRUCTURAL_COMPACT_TYPES = new Set(["StepGroup"]);

/**
 * Optionally collapses structural StepGroup wrapper nodes (`[0]`, `[1]`) and
 * single-attempt Retry wrappers by wiring predecessors directly to successors,
 * keeping Pods, DAGs, Steps, Suspend, Skipped, Planned, and multi-attempt Retries visible.
 */
export function compactWorkflowGraph(
  graph: Pick<ArgoWorkflowGraph, "nodes" | "edges">,
  compact: boolean
): CompactedWorkflowGraph {
  if (!compact) {
    return { nodes: graph.nodes, edges: graph.edges };
  }

  const incoming = new Map<string, Set<string>>();
  const outgoing = new Map<string, Set<string>>();
  const nodeById = new Map<string, ArgoWorkflowGraphNode>();

  for (const node of graph.nodes) {
    nodeById.set(node.id, node);
    incoming.set(node.id, new Set());
    outgoing.set(node.id, new Set());
  }

  for (const edge of graph.edges) {
    outgoing.get(edge.source)?.add(edge.target);
    incoming.get(edge.target)?.add(edge.source);
  }

  const effectivelyCollapsed = new Set<string>();
  for (const node of graph.nodes) {
    const ins = incoming.get(node.id)?.size ?? 0;
    const outs = outgoing.get(node.id)?.size ?? 0;
    if (ins === 0 || outs === 0) continue;

    if (STRUCTURAL_COMPACT_TYPES.has(node.node_type)) {
      effectivelyCollapsed.add(node.id);
      continue;
    }

    // Single-attempt Retry wrappers duplicate the underlying Pod step (e.g. `download` -> `download(0)`).
    if (node.node_type === "Retry") {
      const childIds = [...(outgoing.get(node.id) ?? [])];
      const podChildren = childIds.filter((cid) => nodeById.get(cid)?.node_type === "Pod");
      if (podChildren.length === 1 && childIds.length === 1) {
        effectivelyCollapsed.add(node.id);
      }
    }
  }

  const keptNodes = graph.nodes.filter((n) => !effectivelyCollapsed.has(n.id));
  const keptIds = new Set(keptNodes.map((n) => n.id));

  const resolveTargets = (startId: string): string[] => {
    const result: string[] = [];
    const queue = [startId];
    const visited = new Set<string>();

    while (queue.length > 0) {
      const current = queue.shift()!;
      if (visited.has(current)) continue;
      visited.add(current);

      if (!effectivelyCollapsed.has(current)) {
        if (keptIds.has(current)) result.push(current);
        continue;
      }
      for (const next of outgoing.get(current) ?? []) {
        queue.push(next);
      }
    }
    return result;
  };

  const edges: ArgoWorkflowGraphEdge[] = [];
  const seen = new Set<string>();

  for (const node of keptNodes) {
    for (const rawTarget of outgoing.get(node.id) ?? []) {
      for (const target of resolveTargets(rawTarget)) {
        if (target === node.id) continue;
        const key = `${node.id}->${target}`;
        if (!seen.has(key)) {
          seen.add(key);
          edges.push({ id: key, source: node.id, target });
        }
      }
    }
  }

  return { nodes: keptNodes, edges };
}

/** Normalize raw Argo phase string to a lowercase key shared across styling helpers. */
export function normalizeWorkflowNodePhase(phase: string): string {
  const lower = phase.trim().toLowerCase();
  switch (lower) {
    case "succeeded":
    case "running":
    case "pending":
    case "planned":
    case "failed":
    case "error":
    case "skipped":
    case "omitted":
      return lower;
    default:
      return "unknown";
  }
}
