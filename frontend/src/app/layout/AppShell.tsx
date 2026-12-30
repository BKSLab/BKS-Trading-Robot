import { useEffect } from "react";
import { NavLink, Outlet } from "react-router-dom";
import {
  Activity,
  BarChart3,
  Bot,
  Landmark,
  LayoutDashboard,
  Newspaper,
  ScrollText,
  Settings,
  Sparkles,
} from "lucide-react";
import { useUiStore } from "@/shared/config/ui-store";
import { cn } from "@/shared/lib/cn";
import { SkipLink } from "@/shared/ui/SkipLink";
import { TradingStatusBar } from "@/shared/ui/TradingStatusBar";
import { SessionControl } from "@/features/auth/SessionControl";
import { useAuthStore } from "@/shared/config/auth-store";
import { PreviewBanner } from "@/app/layout/PreviewBanner";

interface NavItem {
  to: string;
  label: string;
  icon: typeof LayoutDashboard;
}

const NAV_ITEMS: NavItem[] = [
  { to: "/", label: "Обзор", icon: LayoutDashboard },
  { to: "/market", label: "Рынок", icon: BarChart3 },
  { to: "/llm", label: "LLM-анализ", icon: Sparkles },
  { to: "/decisions", label: "Решения", icon: Bot },
  { to: "/orders", label: "Ордера", icon: ScrollText },
  { to: "/portfolio", label: "Портфель", icon: Landmark },
  { to: "/news", label: "Новости", icon: Newspaper },
  { to: "/system", label: "Система", icon: Activity },
  { to: "/settings", label: "Настройки", icon: Settings },
];

function SideNav() {
  return (
    <nav
      aria-label="Основная навигация"
      className="shrink-0 border-b border-border bg-bg-panel lg:w-56 lg:border-r lg:border-b-0"
    >
      <ul className="flex gap-1 overflow-x-auto p-2 lg:flex-col">
        {NAV_ITEMS.map(({ to, label, icon: Icon }) => (
          <li key={to}>
            <NavLink
              to={to}
              end={to === "/"}
              className={({ isActive }) =>
                cn(
                  "flex items-center gap-3 whitespace-nowrap rounded-md px-3 py-2 text-sm transition-colors",
                  isActive
                    ? "bg-bg-elevated font-semibold text-text-primary"
                    : "text-text-secondary hover:bg-bg-elevated/60 hover:text-text-primary",
                )
              }
            >
              <Icon aria-hidden className="size-4 shrink-0" />
              {label}
            </NavLink>
          </li>
        ))}
      </ul>
    </nav>
  );
}

/**
 * Глобальная оболочка: верхняя строка статуса + боковая навигация (§4.1).
 * Семантика header/nav/main и skip-link — требования доступности §8.
 * Статусы берутся из ui-store; до подтверждения backend терминал
 * показывает явное «Не подключено».
 */
export function AppShell() {
  const sessionKey = useAuthStore(
    (state) => state.session?.expires_at ?? state.status,
  );
  const density = useUiStore((state) => state.density);
  const tradingMode = useUiStore((state) => state.tradingMode);
  const tradingStatus = useUiStore((state) => state.tradingStatus);
  const restConnection = useUiStore((state) => state.restConnection);
  const wsConnection = useUiStore((state) => state.wsConnection);
  const lastMarketUpdateAt = useUiStore((state) => state.lastMarketUpdateAt);

  useEffect(() => {
    document.title = "BKS Trading Robot";
  }, []);

  useEffect(() => {
    document.documentElement.dataset.density = density;
  }, [density]);

  return (
    <div className="flex min-h-screen flex-col lg:h-screen">
      <SkipLink />
      <header>
        <PreviewBanner />
        <TradingStatusBar
          mode={tradingMode}
          tradingStatus={tradingStatus}
          restConnection={restConnection}
          wsConnection={wsConnection}
          lastMarketUpdateAt={
            lastMarketUpdateAt === null ? null : new Date(lastMarketUpdateAt)
          }
        />
        <SessionControl />
      </header>
      <div className="flex min-h-0 flex-1 flex-col lg:flex-row">
        <SideNav />
        <main
          id="main-content"
          tabIndex={-1}
          className="min-w-0 flex-1 overflow-y-auto p-4"
        >
          <Outlet key={`${tradingMode}:${sessionKey}`} />
        </main>
      </div>
    </div>
  );
}
