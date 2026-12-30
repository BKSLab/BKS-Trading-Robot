import { create } from "zustand";
import { createJSONStorage, persist } from "zustand/middleware";
import type { StreamStatus } from "@/shared/api/ws";

/** Режим торговли — спецификация §10 (TradingModeBadge). */
export type TradingMode = "research" | "paper" | "demo" | "testnet" | "live";

/** Состояние соединения — спецификация §10 (ConnectionHealth). */
export type ConnectionState =
  "connected" | "degraded" | "stale" | "disconnected";

/** Статус торговли — спецификация §10 (TradingStatusBar). */
export type TradingStatus =
  "running" | "paused" | "stopped" | "degraded" | "unknown";

/** Плотность интерфейса — спецификация §3.3. */
export type Density = "compact" | "comfortable";

interface UiState {
  /**
   * Текущий режим торговли. null — backend не подключён, режим неизвестен:
   * оболочка показывает явное «Не подключено», а не мок (правило §6).
   */
  tradingMode: TradingMode | null;
  /** Соединение REST (актуальность счёта, системный статус). */
  restConnection: ConnectionState;
  /** Соединение WebSocket (рыночный поток). */
  wsConnection: ConnectionState;
  /** Время источника последнего рыночного обновления; не heartbeat. */
  lastMarketUpdateAt: number | null;
  wsError: StreamStatus["error"];
  wsPhase: StreamStatus["phase"];
  setStreamStatus: (status: Readonly<StreamStatus>) => void;
  /** Статус торговли робота. */
  tradingStatus: TradingStatus;
  /** Плотность интерфейса; персистится в localStorage. */
  density: Density;
  setDensity: (density: Density) => void;
  timeZone: "UTC" | "local";
  setTimeZone: (timeZone: "UTC" | "local") => void;
}

/**
 * Небольшое UI-состояние (спецификация §2: Zustand, не дублировать
 * серверное состояние). Данные рынка находятся в TanStack Query;
 * сюда WS-клиент передаёт только статусы и подтверждённое окружение.
 * Сохраняются только предпочтения вида: остальное — производное от backend.
 */
export const useUiStore = create<UiState>()(
  persist(
    (set) => ({
      tradingMode: null,
      restConnection: "disconnected",
      wsConnection: "disconnected",
      lastMarketUpdateAt: null,
      wsError: null,
      wsPhase: "stopped",
      setStreamStatus: (status) =>
        set((current) => ({
          wsConnection: status.connection,
          tradingMode: status.environment ?? current.tradingMode,
          lastMarketUpdateAt: status.lastMarketUpdateAt,
          wsError: status.error,
          wsPhase: status.phase,
        })),
      tradingStatus: "unknown",
      density: "comfortable",
      setDensity: (density) => set({ density }),
      timeZone: "UTC",
      setTimeZone: (timeZone) => set({ timeZone }),
    }),
    {
      name: "bks-ui",
      storage: createJSONStorage(() => localStorage),
      partialize: (state) => ({
        density: state.density,
        timeZone: state.timeZone,
      }),
    },
  ),
);
