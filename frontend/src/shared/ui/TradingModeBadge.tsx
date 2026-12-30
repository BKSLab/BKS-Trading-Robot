import { Beaker, FileText, FlaskConical, WifiOff, Zap } from "lucide-react";
import type { ComponentType } from "react";
import type { TradingMode } from "@/shared/config/ui-store";
import { cn } from "@/shared/lib/cn";

interface ModeMeta {
  label: string;
  /** Пояснение рядом со значением — цвет никогда не единственный носитель смысла (§3.1). */
  hint: string;
  Icon: ComponentType<{ className?: string; "aria-hidden"?: boolean }>;
  className: string;
}

const MODE_META: Record<TradingMode, ModeMeta> = {
  research: {
    label: "RESEARCH",
    hint: "исследование без ордеров",
    Icon: FlaskConical,
    className: "border-info/40 bg-info/10 text-info",
  },
  paper: {
    label: "PAPER",
    hint: "учебная торговля",
    Icon: FileText,
    className: "border-info/40 bg-info/10 text-info",
  },
  demo: {
    label: "DEMO",
    hint: "демо-биржа",
    Icon: Beaker,
    className: "border-warning/40 bg-warning/10 text-warning",
  },
  testnet: {
    label: "TESTNET",
    hint: "тестовая биржа",
    Icon: Beaker,
    className: "border-warning/40 bg-warning/10 text-warning",
  },
  live: {
    label: "LIVE",
    hint: "реальные средства",
    Icon: Zap,
    className: "border-negative/40 bg-negative/10 text-negative",
  },
};

const DISCONNECTED_META: ModeMeta = {
  label: "Не подключено",
  hint: "режим неизвестен",
  Icon: WifiOff,
  className: "border-border bg-bg-elevated text-text-secondary",
};

interface TradingModeBadgeProps {
  /** null — backend не подключён, показываем явное «Не подключено». */
  mode: TradingMode | null;
  className?: string;
}

/**
 * Маркировка режима торговли (§10): цвет + текст + иконка.
 * LIVE и DEMO выделены намеренно ярко — это состояния повышенного внимания.
 */
export function TradingModeBadge({ mode, className }: TradingModeBadgeProps) {
  const meta = mode ? MODE_META[mode] : DISCONNECTED_META;

  return (
    <span
      className={cn(
        "inline-flex items-center gap-1.5 rounded border px-2 py-0.5 text-xs font-semibold tracking-wide",
        meta.className,
        className,
      )}
    >
      <meta.Icon aria-hidden className="size-3.5 shrink-0" />
      {meta.label}
      <span className="font-normal opacity-80">— {meta.hint}</span>
    </span>
  );
}
