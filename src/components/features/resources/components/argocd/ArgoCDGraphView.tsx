"use client";

import { memo, useCallback, useEffect, useState } from "react";
import {
  ReactFlow,
  ReactFlowProvider,
  Background,
  Controls,
  Handle,
  Position,
  useNodesState,
  useEdgesState,
  MarkerType,
  type Node,
  type Edge,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import {
  Box,
  CheckCircle2,
  AlertTriangle,
  XCircle,
  Clock,
  RefreshCw,
  Zap,
  GitBranch,
  Layers,
  Network,
  Globe,
  FileCode2,
  Maximize2,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";
import { useUIStore } from "@/lib/stores/ui-store";
import { calculateWorkflowDagLayout } from "@/lib/workers/layout-worker";
import {
  getArgoCDApplicationGraph,
  refreshArgoCDApplication,
  syncArgoCDApplication,
} from "@/lib/tauri/commands";
import type { ArgoCDGraph, ArgoCDGraphNode } from "@/lib/types";
import { useResourceDetail } from "../../../dashboard/context";
import { toast } from "sonner";
import { useTranslations } from "next-intl";

type ArgoNodeData = Record<string, unknown> & {
  graphNode: ArgoCDGraphNode;
};

type ArgoFlowNode = Node<ArgoNodeData>;

function getHealthDotClass(health?: string | null): string {
  switch ((health ?? "").toLowerCase()) {
    case "healthy":
      return "bg-green-500";
    case "progressing":
      return "bg-blue-500 animate-pulse";
    case "degraded":
    case "missing":
      return "bg-red-500";
    case "suspended":
      return "bg-yellow-500";
    default:
      return "bg-muted-foreground";
  }
}

function getSyncBadgeClass(sync?: string | null): string {
  switch ((sync ?? "").toLowerCase()) {
    case "synced":
      return "border-emerald-500/40 text-emerald-500 bg-emerald-500/10";
    case "outofsync":
      return "border-amber-500/40 text-amber-500 bg-amber-500/10";
    default:
      return "border-border text-muted-foreground bg-muted/40";
  }
}

function getKindIcon(kind: string) {
  switch (kind.toLowerCase()) {
    case "application":
      return <GitBranch className="size-3.5 text-indigo-400" />;
    case "deployment":
    case "statefulset":
    case "daemonset":
      return <Layers className="size-3.5 text-blue-400" />;
    case "service":
      return <Network className="size-3.5 text-emerald-400" />;
    case "ingress":
      return <Globe className="size-3.5 text-cyan-400" />;
    case "configmap":
    case "secret":
      return <FileCode2 className="size-3.5 text-amber-400" />;
    default:
      return <Box className="size-3.5 text-muted-foreground" />;
  }
}

const ArgoCDResourceNode = memo(function ArgoCDResourceNode({
  data,
}: {
  data: ArgoNodeData;
}) {
  const { graphNode } = data;
  const healthDot = getHealthDotClass(graphNode.health_status);
  const syncClass = getSyncBadgeClass(graphNode.sync_status);

  return (
    <>
      <Handle
        type="target"
        position={Position.Left}
        className="!bg-muted-foreground/50 !border-0 !w-2 !h-2 opacity-0"
      />
      <div
        className={cn(
          "w-[240px] rounded-lg border bg-card shadow-sm overflow-hidden cursor-pointer transition-colors hover:border-primary/60",
          graphNode.is_root && "border-indigo-500/60 ring-1 ring-indigo-500/20",
          graphNode.requires_pruning && "border-dashed border-amber-500/70"
        )}
      >
        <div className="flex items-center gap-1.5 px-2.5 py-1.5 bg-muted/50 border-b">
          <span className={cn("size-2 rounded-full shrink-0", healthDot)} />
          {getKindIcon(graphNode.kind)}
          <span className="text-[11px] font-medium text-muted-foreground uppercase tracking-wider truncate">
            {graphNode.kind}
          </span>
          {graphNode.sync_status && (
            <span
              className={cn(
                "ml-auto rounded px-1.5 py-0.5 text-[10px] font-medium border",
                syncClass
              )}
            >
              {graphNode.sync_status}
            </span>
          )}
        </div>
        <div className="px-2.5 py-2 space-y-0.5">
          <p className="text-xs font-medium truncate" title={graphNode.name}>
            {graphNode.name}
          </p>
          <p className="text-[11px] text-muted-foreground truncate">
            {graphNode.namespace || "cluster-scoped"}
            {graphNode.health_status ? ` · ${graphNode.health_status}` : ""}
          </p>
        </div>
      </div>
      <Handle
        type="source"
        position={Position.Right}
        className="!bg-muted-foreground/50 !border-0 !w-2 !h-2 opacity-0"
      />
    </>
  );
});

const nodeTypes = {
  argoResource: ArgoCDResourceNode,
} as const;

const INSPECTABLE_KINDS = new Set([
  "deployment",
  "service",
  "pod",
  "ingress",
  "configmap",
  "secret",
  "replicaset",
  "statefulset",
  "daemonset",
  "job",
  "cronjob",
  "serviceaccount",
]);

interface ArgoCDGraphViewProps {
  name: string;
  namespace: string;
  onExpandDialog?: () => void;
  onCloseParent?: () => void;
  onMutated?: () => void;
}

function ArgoCDGraphInner({
  name,
  namespace,
  onExpandDialog,
  onCloseParent,
  onMutated,
}: ArgoCDGraphViewProps) {
  const tArgo = useTranslations("argocd");
  const resolvedTheme = useUIStore((s) => s.resolvedTheme);
  const { openResourceDetail } = useResourceDetail();
  const [graph, setGraph] = useState<ArgoCDGraph | null>(null);
  const [nodes, setNodes, onNodesChange] = useNodesState<ArgoFlowNode>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selectedMessage, setSelectedMessage] = useState<string | null>(null);

  const loadGraph = useCallback(async () => {
    setIsLoading(true);
    setError(null);
    try {
      const data = await getArgoCDApplicationGraph(name, namespace);
      setGraph(data);

      const positions = await calculateWorkflowDagLayout(
        data.nodes.map((n) => ({ id: n.id })),
        data.edges.map((e) => ({ id: e.id, source: e.source, target: e.target })),
        "RIGHT"
      );

      const flowNodes: ArgoFlowNode[] = data.nodes.map((gn) => ({
        id: gn.id,
        type: "argoResource",
        position: positions.get(gn.id) ?? { x: 0, y: 0 },
        data: { graphNode: gn },
      }));

      const flowEdges: Edge[] = data.edges.map((ge) => ({
        id: ge.id,
        source: ge.source,
        target: ge.target,
        type: "smoothstep",
        label: ge.label ?? undefined,
        labelStyle: { fontSize: 10, fill: "#94a3b8" },
        markerEnd: {
          type: MarkerType.ArrowClosed,
          width: 14,
          height: 14,
          color: "#64748b",
        },
        style: { stroke: "#64748b", strokeWidth: 1.5, opacity: 0.7 },
      }));

      setNodes(flowNodes);
      setEdges(flowEdges);
    } catch (e) {
      setError(String(e));
    } finally {
      setIsLoading(false);
    }
  }, [name, namespace, setNodes, setEdges]);

  useEffect(() => {
    void loadGraph();
  }, [loadGraph]);

  const handleNodeClick = useCallback(
    (_: React.MouseEvent, node: ArgoFlowNode) => {
      const gn = node.data.graphNode;
      if (gn.health_message) {
        setSelectedMessage(`${gn.kind}/${gn.name}: ${gn.health_message}`);
      } else {
        setSelectedMessage(null);
      }
      const kindLower = gn.kind.toLowerCase();
      if (!gn.is_root && INSPECTABLE_KINDS.has(kindLower) && gn.namespace) {
        onCloseParent?.();
        openResourceDetail(kindLower, gn.name, gn.namespace);
      }
    },
    [onCloseParent, openResourceDetail]
  );

  const handleRefresh = async () => {
    try {
      await refreshArgoCDApplication(name, namespace);
      toast.success(tArgo("refreshTriggered"), { description: name });
      onMutated?.();
      await loadGraph();
    } catch (e) {
      toast.error(tArgo("refreshFailed"), { description: String(e) });
    }
  };

  const handleSync = async () => {
    try {
      await syncArgoCDApplication(name, namespace);
      toast.success(tArgo("syncTriggered"), { description: name });
      onMutated?.();
      await loadGraph();
    } catch (e) {
      toast.error(tArgo("syncFailed"), { description: String(e) });
    }
  };

  const healthIcon = () => {
    switch ((graph?.health_status ?? "").toLowerCase()) {
      case "healthy":
        return <CheckCircle2 className="size-3.5 text-green-500" />;
      case "progressing":
        return <Clock className="size-3.5 text-blue-500 animate-pulse" />;
      case "degraded":
      case "missing":
        return <XCircle className="size-3.5 text-red-500" />;
      default:
        return <AlertTriangle className="size-3.5 text-amber-500" />;
    }
  };

  return (
    <div className="h-full flex flex-col">
      {/* Toolbar */}
      <div className="flex items-center justify-between gap-3 px-4 py-2 border-b bg-muted/20 text-xs">
        <div className="flex items-center gap-2">
          {graph && (
            <>
              <Badge variant="outline" className={getSyncBadgeClass(graph.sync_status)}>
                {graph.sync_status}
              </Badge>
              <Badge variant="outline" className="gap-1">
                {healthIcon()}
                {graph.health_status}
              </Badge>
              {graph.revision && (
                <span className="font-mono text-muted-foreground">
                  rev: {graph.revision}
                </span>
              )}
              <span className="text-muted-foreground">
                ({graph.nodes.length} resources)
              </span>
            </>
          )}
        </div>
        <div className="flex items-center gap-1.5">
          <Button variant="outline" size="sm" onClick={handleRefresh} disabled={isLoading}>
            <RefreshCw className={cn("size-3.5 mr-1", isLoading && "animate-spin")} />
            {tArgo("refresh")}
          </Button>
          <Button variant="default" size="sm" onClick={handleSync} disabled={isLoading}>
            <Zap className="size-3.5 mr-1" />
            {tArgo("sync")}
          </Button>
          {onExpandDialog && (
            <Button variant="ghost" size="icon" className="size-7" onClick={onExpandDialog}>
              <Maximize2 className="size-3.5" />
            </Button>
          )}
        </div>
      </div>

      {/* Canvas */}
      <div className="flex-1 min-h-0 relative">
        {error ? (
          <div className="flex h-full items-center justify-center p-6 text-sm text-destructive">
            {error}
          </div>
        ) : (
          <ReactFlow
            nodes={nodes}
            edges={edges}
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onNodeClick={handleNodeClick}
            nodeTypes={nodeTypes}
            colorMode={resolvedTheme === "light" ? "light" : "dark"}
            fitView
            fitViewOptions={{ padding: 0.2 }}
            minZoom={0.2}
            maxZoom={1.5}
          >
            <Background gap={16} size={1} />
            <Controls showInteractive={false} />
          </ReactFlow>
        )}
      </div>

      {selectedMessage && (
        <div className="px-4 py-2 border-t bg-muted/30 text-xs text-muted-foreground truncate">
          {selectedMessage}
        </div>
      )}
    </div>
  );
}

export function ArgoCDGraphView(props: ArgoCDGraphViewProps) {
  return (
    <ReactFlowProvider>
      <ArgoCDGraphInner {...props} />
    </ReactFlowProvider>
  );
}
