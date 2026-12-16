import { estimateClusterCost, ratesForInstanceType } from "../cost";
import type { NodeInfo, ServiceInfo } from "@/lib/types";

function makeNode(overrides: Partial<NodeInfo> = {}): NodeInfo {
  return {
    name: "node-1",
    uid: "uid-1",
    status: "Ready",
    unschedulable: false,
    roles: ["worker"],
    version: "v1.30.0",
    os_image: "Linux",
    kernel_version: "6.1.0",
    container_runtime: "containerd://1.7",
    cpu_capacity: "4",
    memory_capacity: "16Gi",
    pod_capacity: "110",
    created_at: null,
    labels: { "node.kubernetes.io/instance-type": "m5.xlarge" },
    internal_ip: "10.0.0.1",
    external_ip: null,
    pods_scheduled: 10,
    pods_allocatable: 110,
    cpu_requests_milli: 2000,
    cpu_allocatable_milli: 4000,
    memory_requests_bytes: 4 * 1024 * 1024 * 1024,
    memory_allocatable_bytes: 16 * 1024 * 1024 * 1024,
    ...overrides,
  };
}

function makeService(service_type: string): ServiceInfo {
  return {
    name: "svc-1",
    namespace: "default",
    uid: "svc-uid-1",
    service_type,
    cluster_ip: "10.96.0.1",
    external_ip: null,
    ports: [],
    created_at: null,
    labels: {},
    selector: {},
  };
}

describe("cost estimation utility", () => {
  it("selects instance-type-aware pricing rates", () => {
    expect(ratesForInstanceType("t3.large").cpuHourlyUsd).toBe(0.036);
    expect(ratesForInstanceType("r6i.xlarge").memGibHourlyUsd).toBe(0.006);
    expect(ratesForInstanceType(undefined).cpuHourlyUsd).toBe(0.0416);
  });

  it("estimates monthly node, requested workload, and LoadBalancer costs", () => {
    const estimate = estimateClusterCost(
      [makeNode()],
      [makeService("LoadBalancer"), makeService("ClusterIP")]
    );

    expect(estimate.nodeCount).toBe(1);
    expect(estimate.loadBalancerCount).toBe(1);
    expect(estimate.loadBalancersMonthlyUsd).toBe(18.25);
    expect(estimate.nodesMonthlyUsd).toBeGreaterThan(150);
    expect(estimate.requestedWorkloadsMonthlyUsd).toBeGreaterThan(50);
    expect(estimate.totalMonthlyUsd).toBeCloseTo(
      estimate.nodesMonthlyUsd + estimate.loadBalancersMonthlyUsd,
      2
    );
  });
});
