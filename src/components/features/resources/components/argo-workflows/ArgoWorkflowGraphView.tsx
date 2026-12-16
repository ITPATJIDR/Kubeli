"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import {
  ReactFlow,
  ReactFlowProvider,
  Background,
  Controls,
  MiniMap,
  MarkerType,
  useNodesState,
  useEdgesState,
  useReactFlow,
  type Edge,
  type Node,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import {
  AlertTriangle,
  ArrowDownUp,
  ArrowLeftRight,
  Copy,
  FileText,
  Info,
  Layers,
  Loader2,
  Maximize2,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Square,
  X,
} from "lucide-react";
import { useTranslations } from "next-intl";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { ScrollArea } from "@/components/ui/scroll-area";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { cn } from "@/lib/utils";
import {
  getArgoWorkflowGraph,
  resumeArgoWorkflow,
  resubmitArgoWorkflow,
  retryArgoWorkflow,
  suspendArgoWorkflow,
  terminateArgoWorkflow,
} from "@/lib/tauri/commands";
import type { ArgoWorkflowGraph, ArgoWorkflowGraphNode } from "@/lib/types";
import {
  compactWorkflowGraph,
  normalizeWorkflowNodePhase,
} from "@/lib/utils/argo-workflow-graph";
import { calculateWorkflowDagLayout } from "@/lib/workers/layout-worker";
import { useUIStore } from "@/lib/stores/ui-store";
import { useTabsStore } from "@/lib/stores/tabs-store";
import { LogViewer } from "../../../logs/LogViewer";
import { ArgoWorkflowPhaseBadge } from "../badges/ArgoWorkflowPhaseBadge";
import { formatDuration } from "../../lib/utils";
import { WorkflowStepNode, type WorkflowStepNodeData } from "./WorkflowStepNode";

interface ArgoWorkflowGraphViewProps {
  name: string;
  namespace: string;
  onExpandDialog?: () => void;
  onCloseParent?: () => void;
  onWorkflowMutated?: () => void;
  onSelectWorkflow?: (name: string) => void;
}

type WorkflowFlowNode = Node<WorkflowStepNodeData>;

const nodeTypes = {
  workflowStep: WorkflowStepNode,
} as const;

function ArgoWorkflowGraphInner({
  name,
  namespace,
  onExpandDialog,
  onCloseParent,
  onWorkflowMutated,
  onSelectWorkflow,
}: ArgoWorkflowGraphViewProps) {
  const t = useTranslations();
  const tWorkflow = useTranslations("argoWorkflows");
  const resolvedTheme = useUIStore((s) => s.resolvedTheme);
  const openOrActivateTab = useTabsStore((s) => s.openOrActivateTab);
  const { fitView } = useReactFlow();

  const [activeName, setActiveName] = useState(name);
  useEffect(() => {
    setActiveName(name);
    setSelectedNodeId(null);
  }, [name]);

  const [graph, setGraph] = useState<ArgoWorkflowGraph | null>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [isMutating, setIsMutating] = useState(false);
  const [compact, setCompact] = useState(true);
  const [direction, setDirection] = useState<"RIGHT" | "DOWN">("RIGHT");
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [inspectorTab, setInspectorTab] = useState<"logs" | "summary">("logs");

  const [nodes, setNodes, onNodesChange] = useNodesState<WorkflowFlowNode>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);

  const fetchGraph = useCallback(
    async (silent = false) => {
      if (!silent) setIsLoading(true);
      setError(null);
      try {
        const data = await getArgoWorkflowGraph(activeName, namespace);
        setGraph(data);
      } catch (e) {
        setError(e instanceof Error ? e.message : String(e));
      } finally {
        if (!silent) setIsLoading(false);
      }
    },
    [activeName, namespace]
  );

  useEffect(() => {
    void fetchGraph(false);
  }, [fetchGraph]);

  // Fast 3s polling while workflow is active so live progress & step state stay fresh.
  useEffect(() => {
    if (!graph || (graph.phase !== "running" && graph.phase !== "pending")) {
      return;
    }
    const timer = setInterval(() => {
      void fetchGraph(true);
    }, 3000);
    return () => clearInterval(timer);
  }, [graph, fetchGraph]);

  const openPodLogsTab = useCallback(
    (podName: string) => {
      const result = openOrActivateTab(
        "pod-logs",
        `Logs: ${podName} (${namespace})`,
        { namespace, podName },
        (tab) =>
          tab.type === "pod-logs" &&
          tab.metadata?.podName === podName &&
          tab.metadata?.namespace === namespace
      );
      if (result === null) {
        toast.warning(t("tabs.limitToast"));
        return;
      }
      onCloseParent?.();
    },
    [namespace, onCloseParent, openOrActivateTab, t]
  );

  const compacted = useMemo(() => {
    if (!graph) return { nodes: [], edges: [] };
    return compactWorkflowGraph(graph, compact);
  }, [graph, compact]);

  const selectedNode: ArgoWorkflowGraphNode | null = useMemo(
    () => compacted.nodes.find((n) => n.id === selectedNodeId) ?? null,
    [compacted.nodes, selectedNodeId]
  );

  const handleInspectNode = useCallback(
    (nodeId: string, preferredTab?: "logs" | "summary") => {
      const target = compacted.nodes.find((n) => n.id === nodeId);
      setSelectedNodeId(nodeId);
      if (preferredTab) {
        setInspectorTab(preferredTab);
      } else if (target?.pod_name) {
        setInspectorTab("logs");
      } else {
        setInspectorTab("summary");
      }
    },
    [compacted.nodes]
  );

  // Topology signature avoids running ELK on pure status/duration updates.
  const topologySig = useMemo(() => {
    const nSig = compacted.nodes.map((n) => n.id).sort().join("|");
    const eSig = compacted.edges.map((e) => e.id).sort().join("|");
    return `${activeName}::${direction}::${nSig}::${eSig}`;
  }, [activeName, direction, compacted]);

  useEffect(() => {
    if (!graph || compacted.nodes.length === 0) {
      setNodes([]);
      setEdges([]);
      return;
    }

    let cancelled = false;
    const nodeById = new Map(compacted.nodes.map((n) => [n.id, n]));

    void calculateWorkflowDagLayout(
      compacted.nodes,
      compacted.edges,
      direction
    ).then((positions) => {
      if (cancelled) return;

      const flowNodes: WorkflowFlowNode[] = compacted.nodes.map((node) => ({
        id: node.id,
        type: "workflowStep",
        position: positions.get(node.id) ?? { x: 0, y: 0 },
        selected: node.id === selectedNodeId,
        data: {
          node,
          direction,
          onInspectNode: handleInspectNode,
        },
      }));

      const flowEdges: Edge[] = compacted.edges.map((edge) => {
        const targetNode = nodeById.get(edge.target);
        const phase = targetNode
          ? normalizeWorkflowNodePhase(targetNode.phase)
          : "unknown";
        const isRunning = phase === "running";
        const isFailed = phase === "failed" || phase === "error";
        const isPlanned = phase === "planned";
        const strokeColor = isFailed
          ? "#ef4444"
          : isRunning
            ? "#3b82f6"
            : isPlanned
              ? "#94a3b8"
              : "#64748b";

        return {
          id: edge.id,
          source: edge.source,
          target: edge.target,
          type: "smoothstep",
          animated: isRunning,
          style: {
            stroke: strokeColor,
            strokeWidth: isRunning || isFailed ? 2 : 1.5,
            strokeDasharray: isPlanned ? "5 4" : undefined,
          },
          markerEnd: {
            type: MarkerType.ArrowClosed,
            color: strokeColor,
            width: 16,
            height: 16,
          },
        };
      });

      setNodes(flowNodes);
      setEdges(flowEdges);
      requestAnimationFrame(() => {
        void fitView({ padding: 0.16, duration: 200 });
      });
    });

    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [topologySig]);

  // Update node payloads/selection cleanly without re-running ELK or resetting camera zoom.
  useEffect(() => {
    const nodeById = new Map(compacted.nodes.map((n) => [n.id, n]));
    setNodes((prev) =>
      prev.map((flowNode) => {
        const latest = nodeById.get(flowNode.id);
        return {
          ...flowNode,
          selected: flowNode.id === selectedNodeId,
          data: latest
            ? { node: latest, direction, onInspectNode: handleInspectNode }
            : flowNode.data,
        };
      })
    );
  }, [compacted.nodes, direction, handleInspectNode, selectedNodeId, setNodes]);

  const runAction = async (
    fn: () => Promise<unknown>,
    successMsg: string,
    failMsg: string,
    switchToReturnedName = false
  ) => {
    setIsMutating(true);
    try {
      const res = await fn();
      const newName = typeof res === "string" && res ? res : undefined;
      toast.success(successMsg, {
        description: newName || activeName,
      });
      onWorkflowMutated?.();
      if (switchToReturnedName && newName) {
        setSelectedNodeId(null);
        setActiveName(newName);
        onSelectWorkflow?.(newName);
      } else {
        await fetchGraph(true);
      }
    } catch (e) {
      toast.error(failMsg, { description: String(e) });
    } finally {
      setIsMutating(false);
    }
  };

  const canRetry = graph?.phase === "failed" || graph?.phase === "error";
  const isActive = graph?.phase === "running" || graph?.phase === "pending";

  const preferredContainer = useMemo(() => {
    if (!selectedNode) return undefined;
    const names = selectedNode.containers.map((c) => c.name);
    if (names.includes("main")) return "main";
    const failingInit = selectedNode.containers.find(
      (c) => c.is_init && (c.state === "Failed" || c.state === "Waiting")
    );
    return failingInit?.name ?? selectedNode.containers[0]?.name;
  }, [selectedNode]);

  return (
    <div className="flex flex-col h-full w-full min-h-[380px] bg-background">
      {/* Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-2 px-4 py-2.5 border-b bg-muted/30">
        <div className="flex items-center gap-2.5 min-w-0">
          <span className="font-semibold text-sm truncate" title={activeName}>
            {activeName}
          </span>
          {graph && <ArgoWorkflowPhaseBadge phase={graph.phase} />}
          {graph?.progress && (
            <Badge variant="secondary" className="font-mono text-xs">
              {graph.progress}
            </Badge>
          )}
          {graph?.duration_secs !== null && graph?.duration_secs !== undefined && (
            <span className="text-xs font-mono text-muted-foreground">
              {formatDuration(graph.duration_secs)}
            </span>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          {canRetry && (
            <Button
              size="sm"
              variant="outline"
              disabled={isMutating}
              onClick={() =>
                runAction(
                  () => retryArgoWorkflow(activeName, namespace),
                  tWorkflow("retrySuccess"),
                  tWorkflow("retryFailed")
                )
              }
            >
              <RotateCcw className="size-3.5 mr-1" />
              {tWorkflow("retry")}
            </Button>
          )}
          <Button
            size="sm"
            variant="outline"
            disabled={isMutating}
            onClick={() =>
              runAction(
                () => resubmitArgoWorkflow(activeName, namespace),
                tWorkflow("resubmitSuccess"),
                tWorkflow("resubmitFailed"),
                true
              )
            }
          >
            <Copy className="size-3.5 mr-1" />
            {tWorkflow("resubmit")}
          </Button>
          {isActive && (
            <>
              <Button
                size="sm"
                variant="outline"
                disabled={isMutating}
                onClick={() =>
                  runAction(
                    () => suspendArgoWorkflow(activeName, namespace),
                    tWorkflow("suspendSuccess"),
                    tWorkflow("suspendFailed")
                  )
                }
              >
                <Pause className="size-3.5 mr-1" />
                {tWorkflow("suspend")}
              </Button>
              <Button
                size="sm"
                variant="outline"
                disabled={isMutating}
                onClick={() =>
                  runAction(
                    () => resumeArgoWorkflow(activeName, namespace),
                    tWorkflow("resumeSuccess"),
                    tWorkflow("resumeFailed")
                  )
                }
              >
                <Play className="size-3.5 mr-1" />
                {tWorkflow("resume")}
              </Button>
              <Button
                size="sm"
                variant="destructive"
                disabled={isMutating}
                onClick={() =>
                  runAction(
                    () => terminateArgoWorkflow(activeName, namespace),
                    tWorkflow("terminateSuccess"),
                    tWorkflow("terminateFailed")
                  )
                }
              >
                <Square className="size-3.5 mr-1" />
                {tWorkflow("terminate")}
              </Button>
            </>
          )}

          <div className="h-4 w-px bg-border mx-1" />

          <Button
            size="sm"
            variant={compact ? "secondary" : "ghost"}
            onClick={() => setCompact((v) => !v)}
            title={tWorkflow("toggleCompact")}
          >
            <Layers className="size-3.5 mr-1" />
            {tWorkflow("compact")}
          </Button>
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setDirection((d) => (d === "RIGHT" ? "DOWN" : "RIGHT"))}
            title={tWorkflow("toggleDirection")}
          >
            {direction === "RIGHT" ? (
              <ArrowLeftRight className="size-3.5" />
            ) : (
              <ArrowDownUp className="size-3.5" />
            )}
          </Button>
          <Button
            size="sm"
            variant="ghost"
            onClick={() => fetchGraph(false)}
            disabled={isLoading}
            title={t("common.refresh")}
          >
            <RefreshCw className={cn("size-3.5", isLoading && "animate-spin")} />
          </Button>
          {onExpandDialog && (
            <Button
              size="sm"
              variant="ghost"
              onClick={onExpandDialog}
              title={tWorkflow("openFullGraph")}
            >
              <Maximize2 className="size-3.5" />
            </Button>
          )}
        </div>
      </div>

      {/* Workflow-level error banner when root failed before step pods ran */}
      {graph?.message && (
        <Alert variant="destructive" className="rounded-none border-x-0 border-t-0 py-2 px-4">
          <AlertTriangle className="size-4" />
          <AlertDescription className="text-xs font-mono break-all">
            {graph.message}
          </AlertDescription>
        </Alert>
      )}

      {/* Body: Left DAG canvas + Optional Right Inspector/Logs Drawer */}
      <div className="relative flex flex-1 min-h-0 overflow-hidden">
        <div className="relative flex-1 min-w-0 min-h-0">
          {error && (
            <Alert variant="destructive" className="m-3">
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          )}

          {isLoading && !graph ? (
            <div className="flex items-center justify-center h-full text-muted-foreground gap-2 text-sm">
              <Loader2 className="size-4 animate-spin" />
              {tWorkflow("loadingGraph")}
            </div>
          ) : graph && graph.nodes.length === 0 ? (
            <div className="flex items-center justify-center h-full text-muted-foreground text-sm">
              {tWorkflow("noGraphNodes")}
            </div>
          ) : (
            <ReactFlow
              nodes={nodes}
              edges={edges}
              nodeTypes={nodeTypes}
              colorMode={resolvedTheme === "light" ? "light" : "dark"}
              onNodesChange={onNodesChange}
              onEdgesChange={onEdgesChange}
              onNodeClick={(_e, node) => handleInspectNode(node.id)}
              onPaneClick={() => setSelectedNodeId(null)}
              fitView
              minZoom={0.2}
              maxZoom={1.8}
              proOptions={{ hideAttribution: true }}
            >
              <Background gap={16} size={1} />
              <Controls showInteractive={false} />
              {nodes.length > 8 && (
                <MiniMap
                  zoomable
                  pannable
                  className="!bg-card !border !border-border rounded-md"
                />
              )}
            </ReactFlow>
          )}
        </div>

        {/* Right-side Node Inspector + Inline Pod Logs (Argo Web UI style) */}
        {selectedNode && (
          <div className="w-[460px] max-w-[50%] border-l bg-card flex flex-col min-h-0 shrink-0">
            <div className="flex items-center justify-between gap-2 px-3 py-2.5 border-b bg-muted/20 shrink-0">
              <div className="min-w-0">
                <div className="flex items-center gap-2">
                  <span className="font-semibold text-sm truncate">
                    {selectedNode.display_name}
                  </span>
                  <Badge variant="outline" className="text-[11px] shrink-0">
                    {selectedNode.node_type}
                  </Badge>
                  <Badge variant="secondary" className="text-[11px] shrink-0">
                    {selectedNode.phase}
                  </Badge>
                </div>
                <div className="text-[11px] text-muted-foreground font-mono truncate">
                  {selectedNode.name}
                </div>
              </div>
              <Button
                size="icon"
                variant="ghost"
                className="size-7 shrink-0"
                onClick={() => setSelectedNodeId(null)}
                aria-label={t("common.close")}
              >
                <X className="size-4" />
              </Button>
            </div>

            {(selectedNode.pod_status_reason || selectedNode.message) && (
              <div className="px-3 py-2 border-b bg-red-500/10 text-red-600 dark:text-red-400 text-xs font-mono break-all shrink-0">
                {selectedNode.pod_status_reason && (
                  <span className="font-semibold mr-1.5">
                    [{selectedNode.pod_status_reason}]
                  </span>
                )}
                {selectedNode.message}
              </div>
            )}

            <Tabs
              value={inspectorTab}
              onValueChange={(v) => setInspectorTab(v as "logs" | "summary")}
              className="flex-1 flex flex-col min-h-0"
            >
              <TabsList className="w-full justify-start rounded-none border-b bg-transparent px-3 shrink-0">
                <TabsTrigger value="logs" className="gap-1.5 text-xs">
                  <FileText className="size-3.5" />
                  {tWorkflow("stepLogs")}
                </TabsTrigger>
                <TabsTrigger value="summary" className="gap-1.5 text-xs">
                  <Info className="size-3.5" />
                  {tWorkflow("stepSummary")}
                </TabsTrigger>
              </TabsList>

              <TabsContent value="logs" className="flex-1 min-h-0 m-0 flex flex-col">
                {selectedNode.pod_name ? (
                  <LogViewer
                    key={`${activeName}-${selectedNode.pod_name}`}
                    namespace={namespace}
                    podName={selectedNode.pod_name}
                    initialContainer={preferredContainer}
                    logTabId={`wf-${activeName}-${selectedNode.pod_name}`}
                    onOpenInTab={() => openPodLogsTab(selectedNode.pod_name!)}
                  />
                ) : (
                  <div className="flex-1 flex flex-col items-center justify-center p-6 text-center text-muted-foreground text-xs gap-2">
                    <FileText className="size-6 opacity-50" />
                    <span>
                      {selectedNode.phase === "Planned"
                        ? tWorkflow("plannedStepNoPod")
                        : tWorkflow("noPodForStep")}
                    </span>
                  </div>
                )}
              </TabsContent>

              <TabsContent value="summary" className="flex-1 min-h-0 m-0">
                <ScrollArea className="h-full">
                  <div className="p-3 space-y-4 text-xs">
                    <div className="grid grid-cols-2 gap-2 rounded-md border p-2.5 bg-muted/20">
                      <div>
                        <div className="text-muted-foreground">{tWorkflow("template")}</div>
                        <div className="font-mono font-medium truncate">
                          {selectedNode.template_name || "-"}
                        </div>
                      </div>
                      <div>
                        <div className="text-muted-foreground">{tWorkflow("duration")}</div>
                        <div className="font-mono font-medium">
                          {selectedNode.duration_secs !== null &&
                          selectedNode.duration_secs !== undefined
                            ? formatDuration(selectedNode.duration_secs)
                            : "-"}
                        </div>
                      </div>
                      <div className="col-span-2">
                        <div className="text-muted-foreground">{tWorkflow("podName")}</div>
                        <div className="font-mono truncate">
                          {selectedNode.pod_name || "-"}
                        </div>
                      </div>
                      {selectedNode.host_node_name && (
                        <div className="col-span-2">
                          <div className="text-muted-foreground">{tWorkflow("hostNode")}</div>
                          <div className="font-mono truncate">
                            {selectedNode.host_node_name}
                          </div>
                        </div>
                      )}
                    </div>

                    {selectedNode.containers.length > 0 && (
                      <div className="space-y-1.5">
                        <div className="font-semibold text-muted-foreground uppercase tracking-wider text-[10px]">
                          {tWorkflow("containers")}
                        </div>
                        <div className="space-y-1.5">
                          {selectedNode.containers.map((c) => (
                            <div
                              key={`${c.is_init ? "init" : "app"}-${c.name}`}
                              className="rounded border p-2 space-y-1"
                            >
                              <div className="flex items-center justify-between gap-2">
                                <span className="font-mono font-medium">
                                  {c.name}
                                  {c.is_init && (
                                    <span className="ml-1.5 text-[10px] text-muted-foreground">
                                      (init)
                                    </span>
                                  )}
                                </span>
                                <Badge variant="outline" className="text-[10px]">
                                  {c.reason || c.state}
                                  {c.exit_code !== null && c.exit_code !== undefined
                                    ? ` (${c.exit_code})`
                                    : ""}
                                </Badge>
                              </div>
                              {c.message && (
                                <div className="text-[11px] text-red-500 font-mono break-all">
                                  {c.message}
                                </div>
                              )}
                            </div>
                          ))}
                        </div>
                      </div>
                    )}

                    {selectedNode.inputs.length > 0 && (
                      <div className="space-y-1.5">
                        <div className="font-semibold text-muted-foreground uppercase tracking-wider text-[10px]">
                          {tWorkflow("inputs")}
                        </div>
                        <div className="rounded border divide-y font-mono">
                          {selectedNode.inputs.map((p) => (
                            <div key={p.name} className="px-2 py-1.5 flex justify-between gap-2">
                              <span className="text-muted-foreground shrink-0">{p.name}</span>
                              <span className="truncate text-right" title={p.value}>
                                {p.value || '""'}
                              </span>
                            </div>
                          ))}
                        </div>
                      </div>
                    )}

                    {selectedNode.outputs.length > 0 && (
                      <div className="space-y-1.5">
                        <div className="font-semibold text-muted-foreground uppercase tracking-wider text-[10px]">
                          {tWorkflow("outputs")}
                        </div>
                        <div className="rounded border divide-y font-mono">
                          {selectedNode.outputs.map((p) => (
                            <div key={p.name} className="px-2 py-1.5 flex justify-between gap-2">
                              <span className="text-muted-foreground shrink-0">{p.name}</span>
                              <span className="truncate text-right" title={p.value}>
                                {p.value || '""'}
                              </span>
                            </div>
                          ))}
                        </div>
                      </div>
                    )}
                  </div>
                </ScrollArea>
              </TabsContent>
            </Tabs>
          </div>
        )}
      </div>
    </div>
  );
}

export function ArgoWorkflowGraphView(props: ArgoWorkflowGraphViewProps) {
  return (
    <ReactFlowProvider>
      <ArgoWorkflowGraphInner {...props} />
    </ReactFlowProvider>
  );
}
