import {
  compactWorkflowGraph,
  normalizeWorkflowNodePhase,
} from "../argo-workflow-graph";
import type { ArgoWorkflowGraphNode } from "@/lib/types";

function makeNode(
  id: string,
  nodeType: string,
  phase = "Succeeded"
): ArgoWorkflowGraphNode {
  return {
    id,
    name: id,
    display_name: id,
    node_type: nodeType,
    template_name: null,
    phase,
    started_at: null,
    finished_at: null,
    duration_secs: 5,
    message: null,
    pod_name: nodeType === "Pod" ? `${id}-pod` : null,
    pod_status_reason: null,
    containers: [],
    host_node_name: null,
    boundary_id: null,
    children: [],
    outbound_nodes: [],
    inputs: [],
    outputs: [],
  };
}

describe("compactWorkflowGraph", () => {
  const sample = {
    nodes: [
      makeNode("wf", "Steps"),
      makeNode("sg-0", "StepGroup"),
      makeNode("pod-a", "Pod", "Running"),
      makeNode("sg-1", "StepGroup"),
      makeNode("pod-b", "Pod", "Pending"),
    ],
    edges: [
      { id: "wf->sg-0", source: "wf", target: "sg-0" },
      { id: "sg-0->pod-a", source: "sg-0", target: "pod-a" },
      { id: "pod-a->sg-1", source: "pod-a", target: "sg-1" },
      { id: "sg-1->pod-b", source: "sg-1", target: "pod-b" },
    ],
  };

  it("keeps all StepGroup and Retry nodes when compact is false", () => {
    const res = compactWorkflowGraph(sample, false);
    expect(res.nodes.map((n) => n.id)).toEqual([
      "wf",
      "sg-0",
      "pod-a",
      "sg-1",
      "pod-b",
    ]);
    expect(res.edges).toHaveLength(4);
  });

  it("collapses structural StepGroup pass-through nodes and rewires edges cleanly", () => {
    const res = compactWorkflowGraph(sample, true);
    expect(res.nodes.map((n) => n.id)).toEqual(["wf", "pod-a", "pod-b"]);
    expect(res.edges).toEqual([
      { id: "wf->pod-a", source: "wf", target: "pod-a" },
      { id: "pod-a->pod-b", source: "pod-a", target: "pod-b" },
    ]);
  });

  it("collapses single-attempt Retry wrappers while preserving multi-attempt Retries", () => {
    const withRetries = {
      nodes: [
        makeNode("wf", "DAG"),
        makeNode("retry-1", "Retry"),
        makeNode("pod-1", "Pod"),
        makeNode("retry-2", "Retry", "Failed"),
        makeNode("pod-2a", "Pod", "Failed"),
        makeNode("pod-2b", "Pod", "Running"),
      ],
      edges: [
        { id: "wf->retry-1", source: "wf", target: "retry-1" },
        { id: "retry-1->pod-1", source: "retry-1", target: "pod-1" },
        { id: "pod-1->retry-2", source: "pod-1", target: "retry-2" },
        { id: "retry-2->pod-2a", source: "retry-2", target: "pod-2a" },
        { id: "retry-2->pod-2b", source: "retry-2", target: "pod-2b" },
      ],
    };

    const res = compactWorkflowGraph(withRetries, true);
    expect(res.nodes.map((n) => n.id)).toEqual([
      "wf",
      "pod-1",
      "retry-2",
      "pod-2a",
      "pod-2b",
    ]);
    expect(res.edges).toContainEqual({
      id: "wf->pod-1",
      source: "wf",
      target: "pod-1",
    });
  });

  it("handles chained StepGroups and deduplicates resulting edges", () => {
    const chained = {
      nodes: [
        makeNode("wf", "DAG"),
        makeNode("sg-a", "StepGroup"),
        makeNode("sg-b", "StepGroup"),
        makeNode("pod-1", "Pod"),
      ],
      edges: [
        { id: "wf->sg-a", source: "wf", target: "sg-a" },
        { id: "sg-a->sg-b", source: "sg-a", target: "sg-b" },
        { id: "sg-b->pod-1", source: "sg-b", target: "pod-1" },
        { id: "wf->pod-1", source: "wf", target: "pod-1" },
      ],
    };

    const res = compactWorkflowGraph(chained, true);
    expect(res.nodes.map((n) => n.id)).toEqual(["wf", "pod-1"]);
    expect(res.edges).toEqual([{ id: "wf->pod-1", source: "wf", target: "pod-1" }]);
  });
});

describe("normalizeWorkflowNodePhase", () => {
  it("normalizes known phases case-insensitively and falls back to unknown", () => {
    expect(normalizeWorkflowNodePhase("Succeeded")).toBe("succeeded");
    expect(normalizeWorkflowNodePhase(" Running ")).toBe("running");
    expect(normalizeWorkflowNodePhase("Planned")).toBe("planned");
    expect(normalizeWorkflowNodePhase("Failed")).toBe("failed");
    expect(normalizeWorkflowNodePhase("Error")).toBe("error");
    expect(normalizeWorkflowNodePhase("Skipped")).toBe("skipped");
    expect(normalizeWorkflowNodePhase("Omitted")).toBe("omitted");
    expect(normalizeWorkflowNodePhase("Custom")).toBe("unknown");
  });
});
