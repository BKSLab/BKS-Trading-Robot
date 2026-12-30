import { Suspense, lazy } from "react";
import { Navigate, Route, Routes } from "react-router-dom";
import { AppShell } from "@/app/layout/AppShell";

// Страницы — отдельные чанки: стартовый бандл не тянет весь терминал (спецификация §9).
const OverviewPage = lazy(() => import("@/pages/OverviewPage"));
const MarketPage = lazy(() => import("@/pages/MarketPage"));
const DecisionsPage = lazy(() => import("@/pages/DecisionsPage"));
const LlmPage = lazy(() => import("@/pages/LlmPage"));
const OrdersPage = lazy(() => import("@/pages/OrdersPage"));
const PortfolioPage = lazy(() => import("@/pages/PortfolioPage"));
const NewsPage = lazy(() => import("@/pages/NewsPage"));
const SystemPage = lazy(() => import("@/pages/SystemPage"));
const SettingsPage = lazy(() => import("@/pages/SettingsPage"));
const NotFoundPage = lazy(() => import("@/pages/NotFoundPage"));

function PageFallback() {
  return (
    <div role="status" aria-label="Загрузка страницы" className="text-sm text-text-secondary">
      Загрузка страницы…
    </div>
  );
}

export function App() {
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route
          index
          element={
            <Suspense fallback={<PageFallback />}>
              <OverviewPage />
            </Suspense>
          }
        />
        <Route
          path="market"
          element={
            <Suspense fallback={<PageFallback />}>
              <MarketPage />
            </Suspense>
          }
        />
        <Route
          path="decisions"
          element={
            <Suspense fallback={<PageFallback />}>
              <DecisionsPage />
            </Suspense>
          }
        />
        <Route
          path="llm"
          element={
            <Suspense fallback={<PageFallback />}>
              <LlmPage />
            </Suspense>
          }
        />
        <Route
          path="orders"
          element={
            <Suspense fallback={<PageFallback />}>
              <OrdersPage />
            </Suspense>
          }
        />
        <Route
          path="portfolio"
          element={
            <Suspense fallback={<PageFallback />}>
              <PortfolioPage />
            </Suspense>
          }
        />
        <Route
          path="news"
          element={
            <Suspense fallback={<PageFallback />}>
              <NewsPage />
            </Suspense>
          }
        />
        <Route
          path="system"
          element={
            <Suspense fallback={<PageFallback />}>
              <SystemPage />
            </Suspense>
          }
        />
        <Route
          path="settings"
          element={
            <Suspense fallback={<PageFallback />}>
              <SettingsPage />
            </Suspense>
          }
        />
        <Route path="dashboard" element={<Navigate to="/" replace />} />
        <Route
          path="*"
          element={
            <Suspense fallback={<PageFallback />}>
              <NotFoundPage />
            </Suspense>
          }
        />
      </Route>
    </Routes>
  );
}
