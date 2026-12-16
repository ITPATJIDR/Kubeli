import { create } from "zustand";
import { getCachedResources, setCachedResources } from "@/lib/tauri/commands/resources";

/** Max cached resource lists - oldest-written entries are evicted beyond this. */
export const MAX_CACHE_ENTRIES = 50;

/** Default freshness window before a cached list is re-fetched on mount. */
export const DEFAULT_STALE_TIME_MS = 30_000;

export interface PersistCacheMeta {
  context: string;
  resourceName: string;
}

function isSensitiveResourceName(name: string): boolean {
  const lower = name.trim().toLowerCase();
  return lower === "secrets" || lower === "secret";
}

interface ResourceCacheState {
  cache: Record<string, unknown[]>;
  timestamps: Record<string, number>;
  getCache: <T>(key: string) => T[];
  setCache: <T>(key: string, data: T[], persistMeta?: PersistCacheMeta) => void;
  hydrateFromDisk: <T>(
    context: string,
    key: string,
    resourceName: string
  ) => Promise<{ data: T[]; updatedAtMs: number } | null>;
  isStale: (key: string, staleTimeMs?: number) => boolean;
  clearCache: () => void;
}

export const useResourceCacheStore = create<ResourceCacheState>((set, get) => ({
  cache: {},
  timestamps: {},

  getCache: <T>(key: string): T[] => {
    return (get().cache[key] as T[] | undefined) ?? [];
  },

  setCache: <T>(key: string, data: T[], persistMeta?: PersistCacheMeta) => {
    const now = Date.now();
    set((state) => {
      // LRU via key insertion order: delete-then-set moves the key to the
      // end, so the first keys are always the least recently written.
      const next = { ...state.cache };
      const nextTimestamps = { ...state.timestamps };
      delete next[key];
      delete nextTimestamps[key];
      next[key] = data;
      nextTimestamps[key] = now;
      const keys = Object.keys(next);
      for (let i = 0; i < keys.length - MAX_CACHE_ENTRIES; i++) {
        delete next[keys[i]];
        delete nextTimestamps[keys[i]];
      }
      return { cache: next, timestamps: nextTimestamps };
    });

    if (
      persistMeta?.context &&
      !isSensitiveResourceName(persistMeta.resourceName)
    ) {
      void setCachedResources(
        persistMeta.context,
        key,
        persistMeta.resourceName,
        data
      ).catch(() => {
        // Disk persistence is best-effort; ignore in tests or restricted contexts.
      });
    }
  },

  hydrateFromDisk: async <T>(
    context: string,
    key: string,
    resourceName: string
  ): Promise<{ data: T[]; updatedAtMs: number } | null> => {
    if (!context || !key || isSensitiveResourceName(resourceName)) {
      return null;
    }
    try {
      const entry = await getCachedResources<T>(context, key);
      if (!entry || !Array.isArray(entry.data)) {
        return null;
      }
      // Only seed memory if nothing fresher has landed yet.
      if (get().timestamps[key] === undefined) {
        set((state) => {
          const next = { ...state.cache, [key]: entry.data };
          const nextTimestamps = {
            ...state.timestamps,
            [key]: entry.updated_at_ms,
          };
          return { cache: next, timestamps: nextTimestamps };
        });
      }
      return { data: entry.data, updatedAtMs: entry.updated_at_ms };
    } catch {
      return null;
    }
  },

  isStale: (key: string, staleTimeMs: number = DEFAULT_STALE_TIME_MS): boolean => {
    if (staleTimeMs <= 0) return true;
    const ts = get().timestamps[key];
    if (ts === undefined) return true;
    return Date.now() - ts >= staleTimeMs;
  },

  clearCache: () => {
    set({ cache: {}, timestamps: {} });
  },
}));
