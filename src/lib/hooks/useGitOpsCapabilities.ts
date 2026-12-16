"use client";

import { useEffect, useState } from "react";
import { detectGitopsCapabilities } from "@/lib/tauri/commands";
import { useClusterStore } from "@/lib/stores/cluster-store";
import type { GitOpsCapabilities } from "@/lib/types";

const STORAGE_PREFIX = "kubeli:gitops-caps:";
const RETRY_DELAYS_MS = [2000, 4000, 8000];

const EMPTY_CAPABILITIES: GitOpsCapabilities = {
  flux: false,
  argocd: false,
  argo_workflows: false,
};

function readCachedCapabilities(context: string): GitOpsCapabilities | null {
  if (!context || typeof window === "undefined") return null;
  try {
    const raw = window.localStorage.getItem(`${STORAGE_PREFIX}${context}`);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<GitOpsCapabilities>;
    return {
      flux: Boolean(parsed.flux),
      argocd: Boolean(parsed.argocd),
      argo_workflows: Boolean(parsed.argo_workflows),
    };
  } catch {
    return null;
  }
}

function writeCachedCapabilities(context: string, caps: GitOpsCapabilities): void {
  if (!context || typeof window === "undefined") return;
  try {
    window.localStorage.setItem(`${STORAGE_PREFIX}${context}`, JSON.stringify(caps));
  } catch {
    // Ignore storage quota errors
  }
}

/**
 * Discovers installed GitOps operators (Flux, ArgoCD, Argo Workflows) via
 * lightweight Kubernetes API discovery instead of downloading full CRD schemas.
 * Hydrates instantly from localStorage per cluster context and retries with
 * exponential backoff on transient slow-network failures.
 */
export function useGitOpsCapabilities(): GitOpsCapabilities {
  const isConnected = useClusterStore((s) => s.isConnected);
  const context = useClusterStore((s) => s.currentCluster?.context ?? "");

  const [byContext, setByContext] = useState<Record<string, GitOpsCapabilities>>({});

  useEffect(() => {
    if (!isConnected || !context) return;

    let cancelled = false;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;

    const attempt = async (retryIndex: number) => {
      try {
        const result = await detectGitopsCapabilities();
        if (cancelled) return;
        writeCachedCapabilities(context, result);
        setByContext((prev) => ({ ...prev, [context]: result }));
      } catch {
        if (cancelled) return;
        if (retryIndex < RETRY_DELAYS_MS.length) {
          retryTimer = setTimeout(() => {
            void attempt(retryIndex + 1);
          }, RETRY_DELAYS_MS[retryIndex]);
        }
      }
    };

    void attempt(0);

    return () => {
      cancelled = true;
      if (retryTimer) clearTimeout(retryTimer);
    };
  }, [isConnected, context]);

  if (!context) return EMPTY_CAPABILITIES;
  return byContext[context] ?? readCachedCapabilities(context) ?? EMPTY_CAPABILITIES;
}
