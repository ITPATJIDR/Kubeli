"use client";

import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";
import { useTranslations } from "next-intl";
import {
  argoWorkflowPhaseConfig,
  getStatusBadgeConfig,
  resolveBadgeLabel,
} from "./badgeConfig";
import { getStatusBadgeToneClass } from "./statusBadgeStyles";
import type { ArgoWorkflowPhase } from "@/lib/types/kubernetes";

export function ArgoWorkflowPhaseBadge({
  phase,
  suspended = false,
}: {
  phase: ArgoWorkflowPhase;
  suspended?: boolean;
}) {
  const tWorkflows = useTranslations("argoWorkflows");
  const key = suspended && (phase === "running" || phase === "pending") ? "suspended" : phase;
  const config = getStatusBadgeConfig(argoWorkflowPhaseConfig, key);
  const label = config
    ? resolveBadgeLabel(config.label, { argoWorkflows: tWorkflows })
    : key;

  return (
    <Badge
      variant="outline"
      className={cn(
        "border font-medium",
        getStatusBadgeToneClass(config?.tone || "neutral")
      )}
    >
      {label}
    </Badge>
  );
}
