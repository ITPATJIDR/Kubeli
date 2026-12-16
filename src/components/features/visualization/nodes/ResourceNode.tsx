"use client";

import React, { memo } from "react";
import { Handle, Position } from "@xyflow/react";
import { useTranslations } from "next-intl";
import { Box, Cloud, ExternalLink, Globe, Layers, Network, PlusCircle } from "lucide-react";
import { cn } from "@/lib/utils";
import { getNamespaceColor } from "@/lib/utils/colors";
import type { GraphNodeStatus, GraphNodeType } from "@/lib/types";

export interface ResourceNodeData {
  name: string;
  nodeType: GraphNodeType;
  namespace: string;
  status: GraphNodeStatus;
  readyStatus?: string | null;
  replicas?: string | null;
  subtitle?: string | null;
  estimatedMonthlyCost?: number | null;
  cloudProvider?: string | null;
  cloudServiceKind?: string | null;
  isHighlighted?: boolean;
  isSelected?: boolean;
  isTraced?: boolean;
  isDimmed?: boolean;
}

interface ResourceNodeProps {
  data: ResourceNodeData;
}

const nodeIcons: Record<GraphNodeType, React.ReactNode> = {
  namespace: <Layers className="size-3.5" />,
  ingress: <Globe className="size-3.5 text-blue-500" />,
  gateway: <Globe className="size-3.5 text-indigo-500" />,
  service: <Network className="size-3.5 text-emerald-500" />,
  deployment: <Box className="size-3.5" />,
  pod: <Box className="size-3.5" />,
  external: <ExternalLink className="size-3.5 text-amber-500" />,
  cloud_service: <Cloud className="size-3.5 text-sky-500" />,
};

const nodeLabels: Record<GraphNodeType, string> = {
  namespace: "NS",
  ingress: "Ingress",
  gateway: "Gateway",
  service: "Service",
  deployment: "Deploy",
  pod: "Pod",
  external: "Cross-NS",
  cloud_service: "Cloud",
};

const statusColors: Record<GraphNodeStatus, string> = {
  healthy: "bg-green-500",
  warning: "bg-yellow-500",
  error: "bg-red-500",
  unknown: "bg-gray-400",
};

function ResourceNodeComponent({ data }: ResourceNodeProps) {
  const t = useTranslations("diagram");
  const {
    name,
    nodeType,
    namespace,
    status,
    readyStatus,
    replicas,
    subtitle,
    estimatedMonthlyCost,
    cloudProvider,
    cloudServiceKind,
    isHighlighted,
    isSelected,
    isTraced,
    isDimmed,
  } = data;

  const isExternal = nodeType === "external";
  const isCloudService = nodeType === "cloud_service";
  const icon = nodeIcons[nodeType] || <Box className="size-3.5" />;
  const label = isCloudService
    ? [cloudProvider?.toUpperCase(), cloudServiceKind].filter(Boolean).join(" · ") || "Cloud"
    : nodeLabels[nodeType] || nodeType;
  const statusColor = statusColors[status];
  const namespaceColor = getNamespaceColor(namespace);
  const displayName = name.length > 24 ? `${name.slice(0, 22)}...` : name;

  return (
    <>
      <Handle
        type="target"
        position={Position.Left}
        className="!bg-muted-foreground/50 !border-0 !w-2 !h-2 opacity-0"
      />

      <div
        className={cn(
          "w-[205px] rounded-lg bg-card shadow-sm overflow-hidden flex transition-all duration-150",
          isExternal
            ? "border-2 border-dashed border-amber-500/60 hover:border-amber-500 hover:bg-accent/40 cursor-pointer"
            : isCloudService
              ? "border-2 border-dashed border-sky-500/60 hover:border-sky-500"
              : "border",
          isDimmed && "opacity-25",
          isTraced && !isSelected && "ring-2 ring-primary/60 ring-offset-1",
          isHighlighted && "ring-2 ring-primary ring-offset-2",
          isSelected && "ring-2 ring-blue-500 ring-offset-2"
        )}
      >
        {/* Namespace color stripe on left */}
        <div
          className={cn(
            "w-1.5 shrink-0",
            isCloudService ? "bg-sky-500" : namespaceColor.dot
          )}
        />

        <div className="flex-1 min-w-0">
          {/* Header with type label */}
          <div className="flex items-center gap-1.5 px-2.5 py-1.5 bg-muted/50 border-b">
            {!isExternal && !isCloudService && (
              <span className={cn("size-2 rounded-full shrink-0", statusColor)} />
            )}
            <span className="text-muted-foreground">{icon}</span>
            <span className="text-xs font-medium text-muted-foreground uppercase tracking-wider truncate">
              {isExternal ? namespace : label}
            </span>
            {isExternal ? (
              <PlusCircle className="size-3.5 text-amber-500 ml-auto shrink-0" />
            ) : estimatedMonthlyCost != null && estimatedMonthlyCost > 0 ? (
              <span className="text-[11px] font-medium text-emerald-600 dark:text-emerald-400 ml-auto tabular-nums">
                ~${estimatedMonthlyCost.toFixed(2)}/mo
              </span>
            ) : (
              (readyStatus || replicas) && (
                <span className="text-xs text-muted-foreground ml-auto tabular-nums">
                  {readyStatus || replicas}
                </span>
              )
            )}
          </div>

          {/* Name & optional subtitle / action hint */}
          <div className="px-2.5 py-2 space-y-0.5">
            <p className="text-xs font-medium truncate" title={name}>
              {displayName}
            </p>
            {isExternal ? (
              <p className="text-[11px] text-amber-600 dark:text-amber-400 truncate">
                {t("clickToLoadNs", { namespace })}
              </p>
            ) : (
              subtitle && (
                <p className="text-[11px] text-muted-foreground truncate" title={subtitle}>
                  {subtitle}
                </p>
              )
            )}
          </div>
        </div>
      </div>

      <Handle
        type="source"
        position={Position.Right}
        className="!bg-muted-foreground/50 !border-0 !w-2 !h-2 opacity-0"
      />
    </>
  );
}

// Memoize to prevent unnecessary re-renders
export const ResourceNode = memo(ResourceNodeComponent);
