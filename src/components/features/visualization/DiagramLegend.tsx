import { useMemo } from "react";
import { useTranslations } from "next-intl";
import { useDiagramStore } from "@/lib/stores/diagram-store";

export function DiagramLegend() {
  const t = useTranslations("diagram");
  const nodes = useDiagramStore((s) => s.nodes);

  const { totalCost, cloudCount } = useMemo(() => {
    let cost = 0;
    let clouds = 0;
    for (const n of nodes) {
      if (n.node_type === "cloud_service") {
        clouds += 1;
      } else if (n.node_type === "pod" || (n.node_type === "service" && n.estimated_monthly_cost)) {
        cost += n.estimated_monthly_cost ?? 0;
      }
    }
    return { totalCost: cost, cloudCount: clouds };
  }, [nodes]);

  return (
    <div className="flex items-center gap-4 px-4 py-3 border-t text-xs text-muted-foreground">
      <div className="flex items-center gap-1">
        <span className="size-2 rounded-full bg-green-500" />
        <span>{t("healthy")}</span>
      </div>
      <div className="flex items-center gap-1">
        <span className="size-2 rounded-full bg-yellow-500" />
        <span>{t("warning")}</span>
      </div>
      <div className="flex items-center gap-1">
        <span className="size-2 rounded-full bg-red-500" />
        <span>{t("error")}</span>
      </div>
      {cloudCount > 0 && (
        <div className="flex items-center gap-1">
          <span className="size-2 rounded-full bg-sky-500" />
          <span>Cloud ({cloudCount})</span>
        </div>
      )}
      {totalCost > 0 && (
        <div className="flex items-center gap-1 font-medium text-emerald-600 dark:text-emerald-400 tabular-nums">
          <span>Est. ~${totalCost.toFixed(2)}/mo</span>
        </div>
      )}
      <div className="flex items-center gap-3 ml-auto">
        <span className="text-muted-foreground/80">
          {t("clickToTrace")}
        </span>
        <span className="text-muted-foreground font-medium">
          {t("hierarchy")}
        </span>
      </div>
    </div>
  );
}
