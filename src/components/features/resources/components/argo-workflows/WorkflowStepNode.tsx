"use client";

import { memo } from "react";
import { Handle, Position, type NodeProps } from "@xyflow/react";
import {
  AlertTriangle,
  Box,
  CheckCircle2,
  CircleDashed,
  Clock,
  FileText,
  GitFork,
  Layers,
  Loader2,
  PauseCircle,
  RotateCw,
  SkipForward,
  XCircle,
} from "lucide-react";
import { cn } from "@/lib/utils";
import type { ArgoWorkflowGraphNode } from "@/lib/types";
import { normalizeWorkflowNodePhase } from "@/lib/utils/argo-workflow-graph";
import { formatDuration } from "../../lib/utils";

export interface WorkflowStepNodeData extends Record<string, unknown> {
  node: ArgoWorkflowGraphNode;
  direction: "RIGHT" | "DOWN";
  selected?: boolean;
  onInspectNode?: (nodeId: string, tab?: "logs" | "summary") => void;
}

const PHASE_STYLES: Record<
  string,
  { border: string; accent: string; badge: string; iconColor: string }
> = {
  succeeded: {
    border: "border-emerald-500/45 bg-card",
    accent: "bg-emerald-500",
    badge: "bg-emerald-500/15 text-emerald-600 dark:text-emerald-400",
    iconColor: "text-emerald-500",
  },
  running: {
    border: "border-blue-500/60 bg-card shadow-sm shadow-blue-500/15",
    accent: "bg-blue-500",
    badge: "bg-blue-500/15 text-blue-600 dark:text-blue-400",
    iconColor: "text-blue-500",
  },
  pending: {
    border: "border-amber-500/50 bg-card",
    accent: "bg-amber-500",
    badge: "bg-amber-500/15 text-amber-600 dark:text-amber-400",
    iconColor: "text-amber-500",
  },
  planned: {
    border: "border-dashed border-muted-foreground/40 bg-muted/20 opacity-85",
    accent: "bg-muted-foreground/30",
    badge: "bg-muted text-muted-foreground",
    iconColor: "text-muted-foreground",
  },
  failed: {
    border: "border-red-500/60 bg-card shadow-sm shadow-red-500/10",
    accent: "bg-red-500",
    badge: "bg-red-500/15 text-red-600 dark:text-red-400",
    iconColor: "text-red-500",
  },
  error: {
    border: "border-red-500/60 bg-card shadow-sm shadow-red-500/10",
    accent: "bg-red-500",
    badge: "bg-red-500/15 text-red-600 dark:text-red-400",
    iconColor: "text-red-500",
  },
  skipped: {
    border: "border-border bg-muted/45 opacity-80",
    accent: "bg-muted-foreground/45",
    badge: "bg-muted text-muted-foreground",
    iconColor: "text-muted-foreground",
  },
  omitted: {
    border: "border-border bg-muted/45 opacity-80",
    accent: "bg-muted-foreground/45",
    badge: "bg-muted text-muted-foreground",
    iconColor: "text-muted-foreground",
  },
  unknown: {
    border: "border-border bg-card",
    accent: "bg-muted-foreground/60",
    badge: "bg-muted text-muted-foreground",
    iconColor: "text-muted-foreground",
  },
};

function PhaseIcon({ phase, nodeType }: { phase: string; nodeType: string }) {
  const key = normalizeWorkflowNodePhase(phase);
  const style = PHASE_STYLES[key] ?? PHASE_STYLES.unknown;

  if (nodeType === "Suspend" && key === "running") {
    return <PauseCircle className="size-4 shrink-0 text-amber-500" />;
  }

  switch (key) {
    case "succeeded":
      return <CheckCircle2 className={cn("size-4 shrink-0", style.iconColor)} />;
    case "running":
      return <Loader2 className={cn("size-4 shrink-0 animate-spin", style.iconColor)} />;
    case "pending":
      return <Clock className={cn("size-4 shrink-0", style.iconColor)} />;
    case "planned":
      return <CircleDashed className={cn("size-4 shrink-0", style.iconColor)} />;
    case "failed":
    case "error":
      return <XCircle className={cn("size-4 shrink-0", style.iconColor)} />;
    case "skipped":
    case "omitted":
      return <SkipForward className={cn("size-4 shrink-0", style.iconColor)} />;
    default:
      return <Clock className={cn("size-4 shrink-0", style.iconColor)} />;
  }
}

function NodeTypeIcon({ nodeType }: { nodeType: string }) {
  switch (nodeType) {
    case "DAG":
      return <GitFork className="size-3 text-muted-foreground shrink-0" />;
    case "Steps":
    case "StepGroup":
    case "TaskGroup":
      return <Layers className="size-3 text-muted-foreground shrink-0" />;
    case "Retry":
      return <RotateCw className="size-3 text-muted-foreground shrink-0" />;
    case "Suspend":
      return <PauseCircle className="size-3 text-muted-foreground shrink-0" />;
    default:
      return <Box className="size-3 text-muted-foreground shrink-0" />;
  }
}

export const WorkflowStepNode = memo(function WorkflowStepNode({
  data,
  selected,
}: NodeProps) {
  const { node, direction, onInspectNode } = data as WorkflowStepNodeData;
  const phaseKey = normalizeWorkflowNodePhase(node.phase);
  const style = PHASE_STYLES[phaseKey] ?? PHASE_STYLES.unknown;
  const targetPos = direction === "DOWN" ? Position.Top : Position.Left;
  const sourcePos = direction === "DOWN" ? Position.Bottom : Position.Right;

  const isProblem = phaseKey === "failed" || phaseKey === "error" || !!node.pod_status_reason;
  const statusHint = node.pod_status_reason || (isProblem ? node.message : null);

  return (
    <div
      className={cn(
        "relative w-[240px] h-[86px] rounded-lg border px-3 py-2 flex flex-col justify-between transition-shadow",
        style.border,
        selected && "ring-2 ring-primary ring-offset-1 ring-offset-background"
      )}
    >
      <Handle
        type="target"
        position={targetPos}
        className="!size-2 !bg-border !border-background"
      />

      <div className={cn("absolute left-0 top-2 bottom-2 w-1 rounded-r", style.accent)} />

      {/* Top row: phase icon + display name + quick logs trigger */}
      <div className="flex items-center justify-between gap-2 pl-1.5">
        <div className="flex items-center gap-1.5 min-w-0">
          <PhaseIcon phase={node.phase} nodeType={node.node_type} />
          <span
            className="text-xs font-semibold truncate text-foreground"
            title={node.name}
          >
            {node.display_name}
          </span>
        </div>
        {node.pod_name && onInspectNode && (
          <button
            type="button"
            onClick={(e) => {
              e.stopPropagation();
              onInspectNode(node.id, "logs");
            }}
            className="p-1 rounded hover:bg-muted text-muted-foreground hover:text-foreground shrink-0"
            title={`Logs: ${node.pod_name}`}
            aria-label={`Logs: ${node.pod_name}`}
          >
            <FileText className="size-3.5" />
          </button>
        )}
      </div>

      {/* Middle hint line when stuck / erroring (e.g. ImagePullBackOff, exit code) */}
      <div className="pl-1.5 min-h-[14px] flex items-center">
        {statusHint ? (
          <div
            className={cn(
              "flex items-center gap-1 text-[10px] truncate font-mono",
              phaseKey === "failed" || phaseKey === "error"
                ? "text-red-500"
                : "text-amber-500"
            )}
            title={statusHint}
          >
            <AlertTriangle className="size-3 shrink-0" />
            <span className="truncate">{statusHint}</span>
          </div>
        ) : (
          <div className="flex items-center gap-1 min-w-0 text-[11px] text-muted-foreground">
            <NodeTypeIcon nodeType={node.node_type} />
            <span className="truncate">
              {node.template_name || node.node_type}
            </span>
          </div>
        )}
      </div>

      {/* Bottom row: node type/template + duration + phase badge */}
      <div className="flex items-center justify-between gap-2 pl-1.5 text-[11px]">
        <span className="text-[10px] text-muted-foreground truncate">
          {statusHint ? node.template_name || node.node_type : node.node_type}
        </span>

        <div className="flex items-center gap-1.5 shrink-0">
          {node.duration_secs !== null && node.duration_secs !== undefined && (
            <span className="font-mono text-muted-foreground">
              {formatDuration(node.duration_secs)}
            </span>
          )}
          <span className={cn("px-1.5 py-0.2 rounded font-medium", style.badge)}>
            {node.phase}
          </span>
        </div>
      </div>

      <Handle
        type="source"
        position={sourcePos}
        className="!size-2 !bg-border !border-background"
      />
    </div>
  );
});
