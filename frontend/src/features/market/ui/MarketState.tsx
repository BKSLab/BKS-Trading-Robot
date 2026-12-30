import { Radio, RefreshCw, Timer, Unplug } from "lucide-react";
import { ApiError } from "@/shared/api/client";
import type { MarketFeed } from "@/features/market/model/use-market-data";
import { utcDateTime } from "@/shared/lib/utc";

const MODES = {
  live: { label: "Live", description: "поток выбранной пары и таймфрейма", Icon: Radio, color: "text-positive" },
  delayed: { label: "Задержка", description: "снимок REST или неактуальный поток", Icon: Timer, color: "text-warning" },
  recovery: { label: "Восстановление", description: "ожидается согласованный снимок", Icon: RefreshCw, color: "text-warning" },
  disconnected: { label: "Не подключено", description: "данные ещё не получены", Icon: Unplug, color: "text-text-secondary" },
};
export function MarketDataMode({ mode }: { mode: keyof typeof MODES }) {
  const { label, description, Icon, color } = MODES[mode];
  return (
    <div role="status" className={`inline-flex items-center gap-2 rounded-md border border-border px-3 py-2 text-sm ${color}`}>
      <Icon className="size-4 shrink-0" aria-hidden />
      <span><strong>{label}</strong><span className="sr-only">: {description}</span></span>
    </div>
  );
}

export function MarketFeedStatus({ feed }: { feed: MarketFeed | null }) {
  if (!feed) return null;
  return (
    <p className="mt-3 text-xs leading-relaxed text-text-secondary">
      <span className={feed.isStale ? "font-semibold text-warning" : ""}>{feed.isStale ? "Неактуально" : feed.source === "WS" ? "Поток WS" : "Снимок REST"}</span>
      {" · "}{feed.environment.toUpperCase()}{" · "}
      {feed.sourceTime ? <>источник <time className="nums" dateTime={feed.sourceTime}>{utcDateTime(feed.sourceTime)}</time></> : "время источника неизвестно"}
      <span className="block">Получено <time className="nums" dateTime={feed.receivedAt}>{utcDateTime(feed.receivedAt)}</time></span>
    </p>
  );
}

export function MarketError({ error }: { error: Error | null }) {
  if (!error) return null;
  const traceId = error instanceof ApiError ? error.traceId : null;
  return (
    <p role="alert" className="my-3 text-sm text-warning">
      {error instanceof ApiError || error.message.startsWith("Ответ backend") || error.message.startsWith("Backend вернул") ? error.message : "Не удалось загрузить данные. Повторите обновление снимка."}
      {traceId ? <span className="block text-xs">Код обращения: {traceId}</span> : null}
    </p>
  );
}

export function MarketEmpty({ loading, empty }: { loading: boolean; empty: string }) {
  return (
    <p className="py-8 text-sm text-text-secondary" role={loading ? "status" : undefined}>
      {loading ? "Загрузка данных…" : empty}
    </p>
  );
}
