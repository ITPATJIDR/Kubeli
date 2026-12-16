import type {
  ArgoWorkflowGraph,
  ArgoWorkflowInfo,
} from "../../types";

import { invoke } from "./core";

// Argo Workflows commands
export async function listArgoWorkflows(
  namespace?: string
): Promise<ArgoWorkflowInfo[]> {
  return invoke<ArgoWorkflowInfo[]>("list_argo_workflows", { namespace });
}

export async function getArgoWorkflowGraph(
  name: string,
  namespace: string
): Promise<ArgoWorkflowGraph> {
  return invoke<ArgoWorkflowGraph>("get_argo_workflow_graph", { name, namespace });
}

export async function retryArgoWorkflow(
  name: string,
  namespace: string
): Promise<void> {
  return invoke<void>("retry_argo_workflow", { name, namespace });
}

export async function resubmitArgoWorkflow(
  name: string,
  namespace: string
): Promise<string> {
  return invoke<string>("resubmit_argo_workflow", { name, namespace });
}

export async function terminateArgoWorkflow(
  name: string,
  namespace: string
): Promise<void> {
  return invoke<void>("terminate_argo_workflow", { name, namespace });
}

export async function suspendArgoWorkflow(
  name: string,
  namespace: string
): Promise<void> {
  return invoke<void>("suspend_argo_workflow", { name, namespace });
}

export async function resumeArgoWorkflow(
  name: string,
  namespace: string
): Promise<void> {
  return invoke<void>("resume_argo_workflow", { name, namespace });
}
