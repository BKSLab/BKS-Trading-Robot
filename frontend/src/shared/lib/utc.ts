import { useUiStore } from "@/shared/config/ui-store";

function withLocal(utc: string, value: string, includeDate: boolean): string {
  if (useUiStore.getState().timeZone !== "local") return utc;
  const local = new Intl.DateTimeFormat("ru-RU", {
    ...(includeDate
      ? ({ year: "numeric", month: "2-digit", day: "2-digit" } as const)
      : {}),
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
    timeZoneName: "short",
  }).format(new Date(value));
  return `${utc} · локально ${local}`;
}
export function utcTime(value: string, milliseconds = false): string {
  return withLocal(
    `${new Date(value).toISOString().slice(11, milliseconds ? 23 : 19)} UTC`,
    value,
    false,
  );
}
export function utcDateTime(value: string): string {
  const iso = new Date(value).toISOString();
  return withLocal(`${iso.slice(0, 10)} ${iso.slice(11, 19)} UTC`, value, true);
}
