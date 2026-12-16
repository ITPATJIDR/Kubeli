import type { NodeInfo, ServiceInfo } from "@/lib/types";

export const HOURS_PER_MONTH = 730;
export const DEFAULT_CPU_HOURLY_USD = 0.0416;
export const DEFAULT_MEM_GIB_HOURLY_USD = 0.0045;
export const DEFAULT_LOAD_BALANCER_MONTHLY_USD = 18.25;

const GIB_BYTES = 1024 * 1024 * 1024;

export interface ClusterCostEstimate {
  totalMonthlyUsd: number;
  nodesMonthlyUsd: number;
  requestedWorkloadsMonthlyUsd: number;
  loadBalancersMonthlyUsd: number;
  loadBalancerCount: number;
  nodeCount: number;
}

export function ratesForInstanceType(instanceType?: string | null): {
  cpuHourlyUsd: number;
  memGibHourlyUsd: number;
} {
  const lower = (instanceType ?? "").toLowerCase();
  if (lower.startsWith("t3") || lower.startsWith("t4g")) {
    return { cpuHourlyUsd: 0.036, memGibHourlyUsd: 0.004 };
  }
  if (lower.startsWith("c5") || lower.startsWith("c6") || lower.startsWith("c7")) {
    return { cpuHourlyUsd: 0.038, memGibHourlyUsd: 0.0035 };
  }
  if (lower.startsWith("r5") || lower.startsWith("r6") || lower.startsWith("r7")) {
    return { cpuHourlyUsd: 0.048, memGibHourlyUsd: 0.006 };
  }
  if (lower.startsWith("e2") || lower.startsWith("n2")) {
    return { cpuHourlyUsd: 0.034, memGibHourlyUsd: 0.0045 };
  }
  if (lower.startsWith("standard_d") || lower.startsWith("m5") || lower.startsWith("m6")) {
    return { cpuHourlyUsd: 0.042, memGibHourlyUsd: 0.0045 };
  }
  return {
    cpuHourlyUsd: DEFAULT_CPU_HOURLY_USD,
    memGibHourlyUsd: DEFAULT_MEM_GIB_HOURLY_USD,
  };
}

function roundCents(value: number): number {
  return Math.round(value * 100) / 100;
}

export function estimateClusterCost(
  nodes: NodeInfo[],
  services: ServiceInfo[]
): ClusterCostEstimate {
  let nodesMonthly = 0;
  let requestedMonthly = 0;

  for (const node of nodes) {
    const instanceType =
      node.labels?.["node.kubernetes.io/instance-type"] ??
      node.labels?.["beta.kubernetes.io/instance-type"];
    const { cpuHourlyUsd, memGibHourlyUsd } = ratesForInstanceType(instanceType);

    const allocVcpus = Math.max(0, node.cpu_allocatable_milli) / 1000;
    const allocMemGib = Math.max(0, node.memory_allocatable_bytes) / GIB_BYTES;
    nodesMonthly += (allocVcpus * cpuHourlyUsd + allocMemGib * memGibHourlyUsd) * HOURS_PER_MONTH;

    const reqVcpus = Math.max(0, node.cpu_requests_milli) / 1000;
    const reqMemGib = Math.max(0, node.memory_requests_bytes) / GIB_BYTES;
    requestedMonthly += (reqVcpus * cpuHourlyUsd + reqMemGib * memGibHourlyUsd) * HOURS_PER_MONTH;
  }

  const loadBalancerCount = services.filter(
    (svc) => svc.service_type === "LoadBalancer"
  ).length;
  const loadBalancersMonthly = loadBalancerCount * DEFAULT_LOAD_BALANCER_MONTHLY_USD;

  return {
    totalMonthlyUsd: roundCents(nodesMonthly + loadBalancersMonthly),
    nodesMonthlyUsd: roundCents(nodesMonthly),
    requestedWorkloadsMonthlyUsd: roundCents(requestedMonthly),
    loadBalancersMonthlyUsd: roundCents(loadBalancersMonthly),
    loadBalancerCount,
    nodeCount: nodes.length,
  };
}
