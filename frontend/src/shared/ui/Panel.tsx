import type { ReactNode } from "react";
import { CloudOff } from "lucide-react";
import { cn } from "@/shared/lib/cn";

interface PanelProps {
  title?: string;
  children: ReactNode;
  className?: string;
}

export function Panel({ title, children, className }: PanelProps) {
  return (
    <section
      aria-label={title}
      className={cn("rounded-lg border border-border bg-bg-panel p-4", className)}
    >
      {title ? <h2 className="mb-3 text-sm font-semibold text-text-primary">{title}</h2> : null}
      {children}
    </section>
  );
}

/**
 * Заглушка неподключённого раздела: без моков под видом живых данных —
 * только явное «Не подключено» (спецификация §6, правило разработчика).
 */
export function DisconnectedPlaceholder({ section }: { section: string }) {
  return (
    <div
      role="status"
      className="flex flex-col items-start gap-2 rounded-lg border border-dashed border-border bg-bg-panel p-6"
    >
      <span className="inline-flex items-center gap-2 text-sm font-semibold text-text-primary">
        <CloudOff aria-hidden className="size-4 text-text-secondary" />
        Не подключено
      </span>
      <p className="max-w-prose text-sm text-text-secondary">
        Раздел «{section}» получает данные через backend (REST/WS, спецификация §6).
        Соединение не установлено, поэтому живые данные не отображаются. Панель будет
        заполнена после запуска backend и реализации WS-клиента (T3.2).
      </p>
    </div>
  );
}
