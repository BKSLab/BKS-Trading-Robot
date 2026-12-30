import { DisconnectedPlaceholder } from "@/shared/ui/Panel";

interface StubPageProps {
  title: string;
}

/**
 * Заглушка страницы этапа 0: навигация работает, данных нет —
 * только явное «Не подключено» (спецификация §6, правило разработчика).
 */
export function StubPage({ title }: StubPageProps) {
  return (
    <div className="flex flex-col gap-4">
      <h1 className="text-xl font-bold tracking-tight text-text-primary">{title}</h1>
      <DisconnectedPlaceholder section={title} />
    </div>
  );
}
