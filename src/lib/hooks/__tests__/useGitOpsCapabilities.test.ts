import { renderHook, act } from "@testing-library/react";
import { useGitOpsCapabilities } from "../useGitOpsCapabilities";
import { useClusterStore } from "@/lib/stores/cluster-store";

const mockDetect = jest.fn();
jest.mock("@/lib/tauri/commands", () => ({
  detectGitopsCapabilities: (...args: unknown[]) => mockDetect(...args),
}));

async function flushPromises() {
  await Promise.resolve();
  await Promise.resolve();
}

describe("useGitOpsCapabilities", () => {
  beforeEach(() => {
    jest.clearAllMocks();
    jest.useFakeTimers();
    window.localStorage.clear();
    useClusterStore.setState({
      isConnected: true,
      currentCluster: {
        id: "dev",
        name: "dev",
        context: "dev-ctx",
        server: "https://example",
        namespace: null,
        user: "user",
        auth_type: "exec",
        current: true,
        source_file: null,
      },
    });
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it("hydrates instantly from localStorage cache per context and updates after discovery", async () => {
    window.localStorage.setItem(
      "kubeli:gitops-caps:dev-ctx",
      JSON.stringify({ flux: false, argocd: true, argo_workflows: true })
    );
    mockDetect.mockResolvedValueOnce({
      flux: true,
      argocd: true,
      argo_workflows: true,
    });

    const { result } = renderHook(() => useGitOpsCapabilities());
    // Instant hydration before promise resolves
    expect(result.current).toEqual({
      flux: false,
      argocd: true,
      argo_workflows: true,
    });

    await act(async () => {
      await flushPromises();
    });

    expect(result.current).toEqual({
      flux: true,
      argocd: true,
      argo_workflows: true,
    });
  });

  it("retries on transient errors while keeping cached menu items visible", async () => {
    window.localStorage.setItem(
      "kubeli:gitops-caps:dev-ctx",
      JSON.stringify({ flux: false, argocd: true, argo_workflows: true })
    );
    mockDetect
      .mockRejectedValueOnce(new Error("timeout"))
      .mockResolvedValueOnce({ flux: false, argocd: true, argo_workflows: true });

    const { result } = renderHook(() => useGitOpsCapabilities());

    await act(async () => {
      await flushPromises();
    });
    expect(mockDetect).toHaveBeenCalledTimes(1);
    // Cached state preserved despite failure
    expect(result.current.argocd).toBe(true);
    expect(result.current.argo_workflows).toBe(true);

    // First retry fires after 2000ms
    await act(async () => {
      jest.advanceTimersByTime(2000);
      await flushPromises();
    });
    expect(mockDetect).toHaveBeenCalledTimes(2);
    expect(result.current).toEqual({
      flux: false,
      argocd: true,
      argo_workflows: true,
    });
  });
});
