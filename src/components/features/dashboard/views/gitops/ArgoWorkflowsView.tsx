"use client";

import { lazy, Suspense, useState } from "react";
import { useTranslations } from "next-intl";
import {
  Copy,
  Eye,
  FileText,
  GitFork,
  Pause,
  Play,
  RotateCcw,
  Square,
  Trash2,
} from "lucide-react";
import { toast } from "sonner";
import { useArgoWorkflows } from "@/lib/hooks/useK8sResources";
import { useRefreshOnDelete } from "@/lib/hooks/useRefreshOnDelete";
import { useOpenWorkloadLogsTab } from "@/lib/hooks/useOpenWorkloadLogsTab";
import { ResourceList } from "../../../resources/ResourceList";
import {
  argoWorkflowColumns,
  type ContextMenuItemDef,
  type FilterOption,
  type SortDirection,
} from "../../../resources/columns";
import { useResourceDetail } from "../../context";
import type { ArgoWorkflowInfo } from "@/lib/types";
import {
  resumeArgoWorkflow,
  resubmitArgoWorkflow,
  retryArgoWorkflow,
  suspendArgoWorkflow,
  terminateArgoWorkflow,
} from "@/lib/tauri/commands";

const ArgoWorkflowGraphDialog = lazy(() =>
  import("../../../resources/components/argo-workflows/ArgoWorkflowGraphDialog").then(
    (m) => ({ default: m.ArgoWorkflowGraphDialog })
  )
);

export function ArgoWorkflowsView() {
  const t = useTranslations("common");
  const tWorkflows = useTranslations("argoWorkflows");
  const { data, isLoading, error, refresh } = useArgoWorkflows({
    autoRefresh: true,
    refreshInterval: 15000,
  });
  const { openResourceDetail, handleDeleteFromContext } = useResourceDetail();
  const openWorkloadLogsTab = useOpenWorkloadLogsTab();
  const [sortKey, setSortKey] = useState<string | null>("created_at");
  const [sortDirection, setSortDirection] = useState<SortDirection>("desc");
  const [graphTarget, setGraphTarget] = useState<{
    name: string;
    namespace: string;
  } | null>(null);

  useRefreshOnDelete(refresh);

  const filterOptions: FilterOption<ArgoWorkflowInfo>[] = [
    {
      key: "running",
      label: tWorkflows("running"),
      predicate: (w) => w.phase === "running" || w.phase === "pending",
    },
    {
      key: "succeeded",
      label: tWorkflows("succeeded"),
      predicate: (w) => w.phase === "succeeded",
    },
    {
      key: "failed",
      label: tWorkflows("failed"),
      predicate: (w) => w.phase === "failed" || w.phase === "error",
    },
  ];

  const getWorkflowContextMenu = (
    w: ArgoWorkflowInfo
  ): ContextMenuItemDef[] => {
    const canRetry = w.phase === "failed" || w.phase === "error";
    const isActive = w.phase === "running" || w.phase === "pending";

    return [
      {
        label: tWorkflows("viewGraph"),
        icon: <GitFork className="size-4" />,
        onClick: () =>
          setGraphTarget({ name: w.name, namespace: w.namespace }),
      },
      {
        label: t("viewDetails"),
        icon: <Eye className="size-4" />,
        onClick: () => openResourceDetail("workflow", w.name, w.namespace),
      },
      {
        label: tWorkflows("viewLogs"),
        icon: <FileText className="size-4" />,
        onClick: () => openWorkloadLogsTab("workflow", w.name, w.namespace),
      },
      { separator: true, label: "", onClick: () => {} },
      {
        label: tWorkflows("retry"),
        icon: <RotateCcw className="size-4" />,
        disabled: !canRetry,
        onClick: async () => {
          try {
            await retryArgoWorkflow(w.name, w.namespace);
            toast.success(tWorkflows("retrySuccess"), { description: w.name });
            refresh();
          } catch (e) {
            toast.error(tWorkflows("retryFailed"), { description: String(e) });
          }
        },
      },
      {
        label: tWorkflows("resubmit"),
        icon: <Copy className="size-4" />,
        onClick: async () => {
          try {
            const newName = await resubmitArgoWorkflow(w.name, w.namespace);
            toast.success(tWorkflows("resubmitSuccess"), {
              description: newName || w.name,
            });
            refresh();
            if (newName) {
              setGraphTarget({ name: newName, namespace: w.namespace });
            }
          } catch (e) {
            toast.error(tWorkflows("resubmitFailed"), {
              description: String(e),
            });
          }
        },
      },
      ...(isActive && !w.suspended
        ? [
            {
              label: tWorkflows("suspend"),
              icon: <Pause className="size-4" />,
              onClick: async () => {
                try {
                  await suspendArgoWorkflow(w.name, w.namespace);
                  toast.success(tWorkflows("suspendSuccess"), {
                    description: w.name,
                  });
                  refresh();
                } catch (e) {
                  toast.error(tWorkflows("suspendFailed"), {
                    description: String(e),
                  });
                }
              },
            },
          ]
        : []),
      ...(isActive && w.suspended
        ? [
            {
              label: tWorkflows("resume"),
              icon: <Play className="size-4" />,
              onClick: async () => {
                try {
                  await resumeArgoWorkflow(w.name, w.namespace);
                  toast.success(tWorkflows("resumeSuccess"), {
                    description: w.name,
                  });
                  refresh();
                } catch (e) {
                  toast.error(tWorkflows("resumeFailed"), {
                    description: String(e),
                  });
                }
              },
            },
          ]
        : []),
      ...(isActive
        ? [
            {
              label: tWorkflows("terminate"),
              icon: <Square className="size-4" />,
              variant: "destructive" as const,
              onClick: async () => {
                try {
                  await terminateArgoWorkflow(w.name, w.namespace);
                  toast.success(tWorkflows("terminateSuccess"), {
                    description: w.name,
                  });
                  refresh();
                } catch (e) {
                  toast.error(tWorkflows("terminateFailed"), {
                    description: String(e),
                  });
                }
              },
            },
          ]
        : []),
      { separator: true, label: "", onClick: () => {} },
      {
        label: t("copyName"),
        icon: <Copy className="size-4" />,
        onClick: () => {
          navigator.clipboard.writeText(w.name);
          toast.success(t("copiedToClipboard"), { description: w.name });
        },
      },
      {
        label: t("delete"),
        icon: <Trash2 className="size-4" />,
        onClick: () =>
          handleDeleteFromContext("workflow", w.name, w.namespace, refresh),
        variant: "destructive",
      },
    ];
  };

  return (
    <>
      <ResourceList
        title={tWorkflows("workflows")}
        data={data}
        columns={argoWorkflowColumns}
        isLoading={isLoading}
        error={error}
        onRefresh={refresh}
        onRowClick={(w) => setGraphTarget({ name: w.name, namespace: w.namespace })}
        onViewDetails={(w) => openResourceDetail("workflow", w.name, w.namespace)}
        onViewLogs={(w) => openWorkloadLogsTab("workflow", w.name, w.namespace)}
        canViewLogs={() => true}
        getRowKey={(w) => `${w.namespace}/${w.name}`}
        getRowNamespace={(w) => w.namespace}
        filterOptions={filterOptions}
        emptyMessage={tWorkflows("noWorkflows")}
        contextMenuItems={getWorkflowContextMenu}
        sortKey={sortKey}
        sortDirection={sortDirection}
        onSortChange={(key, dir) => {
          setSortKey(key);
          setSortDirection(dir);
        }}
      />

      {graphTarget && (
        <Suspense fallback={null}>
          <ArgoWorkflowGraphDialog
            open={!!graphTarget}
            onOpenChange={(open) => {
              if (!open) setGraphTarget(null);
            }}
            name={graphTarget.name}
            namespace={graphTarget.namespace}
            onWorkflowMutated={refresh}
            onSelectWorkflow={(newName) =>
              setGraphTarget((prev) =>
                prev ? { name: newName, namespace: prev.namespace } : null
              )
            }
          />
        </Suspense>
      )}
    </>
  );
}
