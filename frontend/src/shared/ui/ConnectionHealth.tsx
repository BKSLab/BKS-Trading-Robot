import { History, Wifi, WifiLow, WifiOff } from "lucide-react";
import type { ComponentType } from "react";
import type { ConnectionState } from "@/shared/config/ui-store";
import { cn } from "@/shared/lib/cn";

interface ConnectionMeta {
  /** Текстовая подпись состояния — смысл не передаётся только цветом (§3.1). */
  label: string;
  Icon: ComponentType<{ className?: string; "aria-hidden"?: boolean }>;
  className: string;
}

const CONNECTION_META: Record<ConnectionState, ConnectionMeta> = {
  connected: {
    label: "Подключено",
    Icon: Wifi,
    className: "text-positive",
  },
  degraded: {
    label: "Нестабильно",
    Icon: WifiLow,
    className: "text-warning",
  },
  stale: {
    label: "Данные устарели",
    Icon: History,
    className: "text-warning",
  },
  disconnected: {
    label: "Не подключено",
    Icon: WifiOff,
    className: "text-negative",
  },
};

function formatUtcTime(date: Date): string {
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${pad(date.getUTCHours())}:${pad(date.getUTCMinutes())}:${pad(date.getUTCSeconds())}`;
}

interface ConnectionHealthProps {
  state: ConnectionState;
  /** Название соединения: «REST», «WS», «Счёт». */
  label: string;
  /** Время последнего получения данных — показывается в состоянии stale. */
  lastUpdateAt?: Date | null;
  className?: string;
}

/**
 * Индикатор соединения (§10): иконка + текстовая подпись состояния.
 * Изменения состояния — редкий важный статус, поэтому aria-live="polite"
 * допустим (§8); частые тики сюда не попадают.
 */
export function ConnectionHealth({
  state,
  label,
  lastUpdateAt = null,
  className,
}: ConnectionHealthProps) {
  const meta = CONNECTION_META[state];

  return (
    <span
      aria-live="polite"
      className={cn("inline-flex items-center gap-1.5 text-sm text-text-secondary", className)}
    >
      <meta.Icon aria-hidden className={cn("size-4 shrink-0", meta.className)} />
      <span>
        {label}: <span className={cn("font-medium", meta.className)}>{meta.label}</span>
        {state === "stale" && lastUpdateAt ? (
          <span className="nums"> · {formatUtcTime(lastUpdateAt)} UTC</span>
        ) : null}
      </span>
    </span>
  );
}
