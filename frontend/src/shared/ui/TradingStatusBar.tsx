import { useEffect, useState } from "react";
import type { ComponentType } from "react";
import { CirclePlay, CirclePause, CircleStop, CircleAlert, CircleHelp } from "lucide-react";
import type { ConnectionState, TradingMode, TradingStatus } from "@/shared/config/ui-store";
import { cn } from "@/shared/lib/cn";
import { ConnectionHealth } from "@/shared/ui/ConnectionHealth";
import { DensityToggle } from "@/shared/ui/DensityToggle";
import { TradingModeBadge } from "@/shared/ui/TradingModeBadge";

interface StatusMeta {
  label: string;
  Icon: ComponentType<{ className?: string; "aria-hidden"?: boolean }>;
  className: string;
}

const STATUS_META: Record<Exclude<TradingStatus, "unknown">, StatusMeta> = {
  running: { label: "Торговля активна", Icon: CirclePlay, className: "text-positive" },
  paused: { label: "Новые сделки на паузе", Icon: CirclePause, className: "text-warning" },
  stopped: { label: "Торговля остановлена", Icon: CircleStop, className: "text-text-secondary" },
  degraded: { label: "Деградация: работа ограничена", Icon: CircleAlert, className: "text-warning" },
};

const UNKNOWN_STATUS: StatusMeta = {
  label: "Не подключено",
  Icon: CircleHelp,
  className: "text-text-secondary",
};

function useUtcNow(intervalMs = 1000): Date {
  const [now, setNow] = useState(() => new Date());

  useEffect(() => {
    const intervalId = setInterval(() => setNow(new Date()), intervalMs);
    return () => clearInterval(intervalId);
  }, [intervalMs]);

  return now;
}

function formatUtcTime(date: Date): string {
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${pad(date.getUTCHours())}:${pad(date.getUTCMinutes())}:${pad(date.getUTCSeconds())}`;
}

interface TradingStatusBarProps {
  /** null — режим неизвестен (backend не подключён). */
  mode: TradingMode | null;
  tradingStatus: TradingStatus;
  restConnection: ConnectionState;
  wsConnection: ConnectionState;
  /** Время последнего обновления рыночных данных (для stale-маркировки). */
  lastMarketUpdateAt?: Date | null;
}

/**
 * Верхняя строка статуса терминала (§4.1): бренд, режим торговли,
 * статус торговли, соединения REST/WS, биржевые часы UTC, переключатель
 * плотности. Все состояния — пропсы: оболочка не выдумывает данные
 * и без backend показывает явное «Не подключено».
 */
export function TradingStatusBar({
  mode,
  tradingStatus,
  restConnection,
  wsConnection,
  lastMarketUpdateAt = null,
}: TradingStatusBarProps) {
  const now = useUtcNow();
  const status = tradingStatus === "unknown" ? UNKNOWN_STATUS : STATUS_META[tradingStatus];

  return (
    <div className="flex min-h-14 shrink-0 flex-wrap items-center gap-x-4 gap-y-2 border-b border-border bg-bg-panel px-4 py-2">
      <span className="text-base font-bold tracking-tight text-text-primary">
        BKS Trading Robot
      </span>
      <TradingModeBadge mode={mode} />
      <span
        aria-live="polite"
        className="inline-flex items-center gap-1.5 text-sm text-text-secondary"
      >
        <status.Icon aria-hidden className={cn("size-4 shrink-0", status.className)} />
        <span className={cn("font-medium", status.className)}>{status.label}</span>
      </span>
      <ConnectionHealth state={restConnection} label="REST" />
      <ConnectionHealth state={wsConnection} label="WS" lastUpdateAt={lastMarketUpdateAt} />
      <div className="ml-auto flex items-center gap-3">
        <time
          dateTime={now.toISOString()}
          aria-label="Текущее время в UTC"
          className="nums text-sm text-text-secondary"
        >
          {formatUtcTime(now)} UTC
        </time>
        <DensityToggle />
      </div>
    </div>
  );
}
