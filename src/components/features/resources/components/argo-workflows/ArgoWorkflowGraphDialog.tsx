"use client";

import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { useTranslations } from "next-intl";
import { ArgoWorkflowGraphView } from "./ArgoWorkflowGraphView";

interface ArgoWorkflowGraphDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  name: string;
  namespace: string;
  onWorkflowMutated?: () => void;
  onSelectWorkflow?: (name: string) => void;
}

export function ArgoWorkflowGraphDialog({
  open,
  onOpenChange,
  name,
  namespace,
  onWorkflowMutated,
  onSelectWorkflow,
}: ArgoWorkflowGraphDialogProps) {
  const tWorkflow = useTranslations("argoWorkflows");

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-[94vw] sm:max-w-[94vw] w-[1240px] h-[86vh] p-0 gap-0 flex flex-col overflow-hidden">
        <DialogHeader className="px-4 py-3 border-b shrink-0">
          <DialogTitle className="text-base font-semibold">
            {tWorkflow("graphTitle")} — {name}
          </DialogTitle>
        </DialogHeader>
        <div className="flex-1 min-h-0">
          {open && (
            <ArgoWorkflowGraphView
              name={name}
              namespace={namespace}
              onCloseParent={() => onOpenChange(false)}
              onWorkflowMutated={onWorkflowMutated}
              onSelectWorkflow={onSelectWorkflow}
            />
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}
