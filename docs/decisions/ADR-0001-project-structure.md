# ADR-0001: Структура backend и выбор frontend-стека

**Статус:** принято
**Дата:** 2026-10-12

## Контекст

Мастер-план (§4) предлагает слоистую структуру `backend/app/{presentation,application,domain,infrastructure}`;
Bybit-спека (§7) — более плоскую `app/{api,core,exchange,domain,services,repositories,workers}`.
Frontend-спека (§2) допускает Vite или Next.js «при наличии обоснования».

## Решение

1. **Backend:** слоистая структура мастер-плана с именованием пакетов в стиле референсных проектов:

   ```text
   backend/
     src/
       main.py
       core/                # settings, logging, clock, security
       api/v1/              # presentation: роутеры
       schemas/             # presentation: transport DTO
       services/            # application: use cases
       domain/              # entities, risk rules, protocols (без FastAPI/SQLAlchemy/httpx)
       infrastructure/
         bybit/             # REST/WS адаптеры, мапперы
         persistence/       # SQLAlchemy models, репозитории
         news/              # fetchers (фаза 4)
         streaming/         # pub/sub, fanout в UI
       workers/             # отдельные процессы: stream, reconciliation, scheduler
       dependencies/        # DI-фабрики FastAPI
     tests/{unit,integration,contract,e2e}/
   ```

   Направление зависимостей: `api → services → domain ← infrastructure`; правила проверяются
   архитектурными тестами (T0.5).

2. **Frontend:** Vite + React 19 + TypeScript strict (не Next.js).
   Обоснование: SPA-терминал без SSR/SEO-требований; Vite-стек уже проверен в референсе
   `project-management-dashboard-vera` (api-client, TanStack Query/Zustand, multi-stage Dockerfile
   переиспользуются); Next.js добавил бы серверный слой без пользы для личного терминала.

## Последствия

- Bybit-спека §7 трактуется как набор контрактов (Protocol-интерфейсы, модели), а не как раскладка каталогов.
- Отклонение от структуры спеки §7 зафиксировано здесь; при расхождении приоритет — мастер-план §4.
