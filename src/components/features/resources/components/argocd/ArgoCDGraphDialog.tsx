"use client";

import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { useTranslations } from "next-intl";
import { ArgoCDGraphView } from "./ArgoCDGraphView";

interface ArgoCDGraphDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  name: string;
  namespace: string;
  onMutated?: () => void;
}

export function ArgoCDGraphDialog({
  open,
  onOpenChange,
  name,
  namespace,
  onMutated,
}: ArgoCDGraphDialogProps) {
  const tArgo = useTranslations("argocd");

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-[94vw] sm:max-w-[94vw] w-[1240px] h-[86vh] p-0 gap-0 flex flex-col overflow-hidden">
        <DialogHeader className="px-4 py-3 border-b shrink-0">
          <DialogTitle className="text-base font-semibold">
            {tArgo("graphTitle")} — {name}
          </DialogTitle>
        </DialogHeader>
        <div className="flex-1 min-h-0">
          {open && (
            <ArgoCDGraphView
              name={name}
              namespace={namespace}
              onCloseParent={() => onOpenChange(false)}
              onMutated={onMutated}
            />
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}
