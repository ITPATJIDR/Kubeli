import { renderHook, act } from "@testing-library/react";
import { useK8sResource } from "../useK8sResource";
import { useClusterStore } from "../../../stores/cluster-store";
import { useResourceCacheStore } from "../../../stores/resource-cache-store";
import type { ResourceHookConfig } from "../types";

type Handler = (event: { payload: unknown }) => void;
const handlers: Record<string, Handler> = {};
jest.mock("@tauri-apps/api/event", () => ({
  listen: (name: string, cb: Handler) => {
    handlers[name] = cb;
    return Promise.resolve(() => delete handlers[name]);
  },
}));

jest.mock("../../../tauri/commands", () => ({
  stopWatch: jest.fn().mockResolvedValue(undefined),
  getReflectorStatus: jest
    .fn()
    .mockResolvedValue({ active: true, synced: true, forbidden: false }),
}));

const mockSetCachedResources = jest.fn().mockResolvedValue(undefined);
jest.mock("@/lib/tauri/commands/resources", () => ({
  setCachedResources: (...args: unknown[]) => mockSetCachedResources(...args),
  getCachedResources: jest.fn().mockResolvedValue(null),
}));

interface TestPod {
  uid: string;
  name: string;
  namespace: string;
}

const config: ResourceHookConfig<TestPod> = {
  displayName: "Pods",
  listFn: jest.fn().mockResolvedValue([]),
  reflectorResource: "pods",
};

const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)); });

describe("useK8sResource reflector persistence", () => {
  beforeEach(() => {
    useResourceCacheStore.getState().clearCache();
    useClusterStore.setState({
      isConnected: true,
      selectedNamespaces: ["default"],
      currentCluster: { context: "dev" } as never,
    });
  });

  // Regression: every delta used to write the whole list to SQLite over IPC,
  // flooding disk and IPC on busy clusters. Only Synced may write to disk.
  it("writes to disk on Synced but not on each delta", async () => {
    const { result } = renderHook(() => useK8sResource(config));
    await flush();
    mockSetCachedResources.mockClear();

    const pod = { uid: "u1", name: "p1", namespace: "default" };
    act(() => handlers["reflector-pods"]({ payload: { type: "Added", data: pod } }));
    act(() => handlers["reflector-pods"]({ payload: { type: "Modified", data: pod } }));
    expect(result.current.data).toEqual([pod]);
    expect(mockSetCachedResources).not.toHaveBeenCalled();

    act(() => handlers["reflector-pods"]({ payload: { type: "Synced", data: ["u1"] } }));
    expect(mockSetCachedResources).toHaveBeenCalled();
    expect(mockSetCachedResources.mock.calls.at(-1)?.[3]).toEqual([pod]);
  });
});
