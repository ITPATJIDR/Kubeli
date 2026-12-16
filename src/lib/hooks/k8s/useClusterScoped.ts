"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { useClusterStore } from "../../stores/cluster-store";
import { useAppActive } from "../useAppActive";
import { DEFAULT_STALE_TIME_MS, useResourceCacheStore } from "../../stores/resource-cache-store";
import { type KubeliError, toKubeliError } from "../../types/errors";
import type { UseK8sResourcesOptions, UseK8sResourcesReturn } from "./types";

/**
 * Simplified hook for cluster-scoped resources (no namespace).
 * Used for Nodes, Namespaces, ClusterRoles, PVs, etc.
 */
export function useClusterScopedResource<T>(
  displayName: string,
  listFn: () => Promise<T[]>,
  options: UseK8sResourcesOptions = {}
): UseK8sResourcesReturn<T> {
  const isConnected = useClusterStore((s) => s.isConnected);
  const clusterContext = useClusterStore((s) => s.currentCluster?.context ?? "");
  const active = useAppActive();
  const getCache = useResourceCacheStore((s) => s.getCache);
  const setCache = useResourceCacheStore((s) => s.setCache);
  const hydrateFromDisk = useResourceCacheStore((s) => s.hydrateFromDisk);
  const isStale = useResourceCacheStore((s) => s.isStale);
  const staleTimeMs = options.staleTimeMs ?? DEFAULT_STALE_TIME_MS;
  const cacheKey = `${displayName}:`;
  const wasActiveRef = useRef(active);

  const [data, setData] = useState<T[]>(() => getCache<T>(cacheKey));
  const [isLoading, setIsLoading] = useState(false);
  const [error, setError] = useState<KubeliError | null>(null);
  // Generation counter: a stale (older, slower) refresh must not overwrite
  // the state written by a newer one
  const refreshSeq = useRef(0);

  const refresh = useCallback(async () => {
    if (!isConnected) return;
    const seq = ++refreshSeq.current;
    if (getCache<T>(cacheKey).length === 0) {
      setIsLoading(true);
    }
    setError(null);
    try {
      const result = await listFn();
      // A newer refresh superseded this one - drop the stale result
      if (seq !== refreshSeq.current) return;
      setData(result);
      setCache(cacheKey, result, {
        context: clusterContext,
        resourceName: displayName,
      });
    } catch (e) {
      if (seq !== refreshSeq.current) return;
      setError(toKubeliError(e));
    } finally {
      if (seq === refreshSeq.current) {
        setIsLoading(false);
      }
    }
  }, [isConnected, listFn, cacheKey, setCache, getCache, clusterContext, displayName]);

  // Hydrate from SQLite disk cache on cold start (stale-while-revalidate),
  // then fetch fresh data if stale or resuming from idle.
  useEffect(() => {
    const resumedFromIdle = !wasActiveRef.current && active;
    wasActiveRef.current = active;
    if (!isConnected || !active) return;

    let cancelled = false;
    const hasMemory = getCache<T>(cacheKey).length > 0;

    if (!hasMemory && clusterContext) {
      const seqAtHydrate = refreshSeq.current;
      void hydrateFromDisk<T>(clusterContext, cacheKey, displayName).then((entry) => {
        if (cancelled || !entry || seqAtHydrate !== refreshSeq.current) return;
        setData(entry.data);
      });
    }

    if (resumedFromIdle || isStale(cacheKey, staleTimeMs)) {
      refresh();
    }

    return () => {
      cancelled = true;
    };
  }, [
    isConnected,
    active,
    cacheKey,
    staleTimeMs,
    isStale,
    refresh,
    getCache,
    hydrateFromDisk,
    clusterContext,
    displayName,
  ]);

  useEffect(() => {
    if (!options.autoRefresh || !isConnected || !active) return;
    const interval = setInterval(refresh, options.refreshInterval || 30000);
    return () => clearInterval(interval);
  }, [options.autoRefresh, options.refreshInterval, isConnected, active, refresh]);

  const retry = useCallback(async () => {
    setError(null);
    await refresh();
  }, [refresh]);

  return {
    data,
    isLoading,
    error,
    refresh,
    retry,
    startWatch: async () => {},
    stopWatchFn: async () => {},
    isWatching: false,
  };
}
