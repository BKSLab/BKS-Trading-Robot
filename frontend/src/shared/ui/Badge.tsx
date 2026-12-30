import type { ReactNode } from "react";
import { cn } from "@/shared/lib/cn";

type BadgeVariant = "warning" | "info" | "positive" | "negative" | "neutral";

const VARIANT_CLASSES: Record<BadgeVariant, string> = {
  warning: "border-warning/40 bg-warning/10 text-warning",
  info: "border-info/40 bg-info/10 text-info",
  positive: "border-positive/40 bg-positive/10 text-positive",
  negative: "border-negative/40 bg-negative/10 text-negative",
  neutral: "border-border bg-bg-elevated text-text-secondary",
};

interface BadgeProps {
  variant?: BadgeVariant;
  /** Краткое пояснение рядом со значением — цвет никогда не единственный носитель смысла (§3.1). */
  hint?: string;
  children: ReactNode;
  className?: string;
}

export function Badge({ variant = "neutral", hint, children, className }: BadgeProps) {
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1.5 rounded border px-2 py-0.5 text-xs font-semibold tracking-wide",
        VARIANT_CLASSES[variant],
        className,
      )}
    >
      {children}
      {hint ? <span className="font-normal opacity-80">— {hint}</span> : null}
    </span>
  );
}
