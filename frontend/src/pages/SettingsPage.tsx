import { useState } from "react";
import { utcDateTime } from "@/shared/lib/utc";
import { useUiStore } from "@/shared/config/ui-store";
import { Panel } from "@/shared/ui/Panel";

export default function SettingsPage() {
  const [openedAt] = useState(() => new Date().toISOString());
  const timeZone = useUiStore((state) => state.timeZone);
  const setTimeZone = useUiStore((state) => state.setTimeZone);
  const density = useUiStore((state) => state.density);
  const setDensity = useUiStore((state) => state.setDensity);
  return (
    <div className="space-y-4">
      <h1 className="text-xl font-semibold">Настройки</h1>
      <Panel title="Внешний вид">
        <label className="flex flex-wrap items-center gap-3 text-sm">
          Плотность интерфейса
          <select
            value={density}
            onChange={(event) =>
              setDensity(event.target.value as "compact" | "comfortable")
            }
            className="rounded border border-border bg-bg-base px-3 py-2"
          >
            <option value="comfortable">Комфортная</option>
            <option value="compact">Компактная</option>
          </select>
        </label>
        <label className="mt-4 flex items-center gap-2 text-sm">
          <input
            type="checkbox"
            checked={timeZone === "local"}
            onChange={(event) =>
              setTimeZone(event.target.checked ? "local" : "UTC")
            }
          />
          Показывать локальное время рядом с UTC
        </label>
        <p className="mt-2 text-xs text-text-secondary">
          Время открытия настроек:{" "}
          <time dateTime={openedAt}>{utcDateTime(openedAt)}</time>
        </p>
        <p className="mt-3 text-sm text-text-secondary">
          Периоды запросов, CSV и ось графика используют UTC; локальное время
          устройства добавляется к текстовым временным меткам. Направление цены
          обозначается цветом, стрелкой и словами. Анимации учитывают системный
          параметр «Уменьшение движения».
        </p>
      </Panel>
      <Panel title="Доступ и секреты">
        <p className="text-sm leading-relaxed text-text-secondary">
          Вход администратора доступен в верхней панели. Пароль, cookie сессии и
          CSRF не сохраняются в localStorage. Ключи биржи и учётные данные
          настраиваются только на сервере. Проверка наличия ключей через API не
          предоставлена.
        </p>
      </Panel>
    </div>
  );
}
