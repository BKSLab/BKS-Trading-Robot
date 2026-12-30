import { Component, type ErrorInfo, type ReactNode } from "react";
import { Panel } from "@/shared/ui/Panel";

interface ErrorBoundaryState {
  error: Error | null;
}

/** Отлов неожиданных ошибок рендера: показываем понятное состояние вместо пустого экрана. */
export class ErrorBoundary extends Component<{ children: ReactNode }, ErrorBoundaryState> {
  state: ErrorBoundaryState = { error: null };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { error };
  }

  componentDidCatch(error: Error, info: ErrorInfo): void {
    // Лог остаётся в консоли браузера; в T3.x сюда добавится отправка trace_id.
    console.error("Необработанная ошибка рендера:", error, info.componentStack);
  }

  render(): ReactNode {
    if (this.state.error) {
      return (
        <main id="main-content" className="p-4">
          <Panel title="Что-то пошло не так">
            <p className="text-sm text-text-secondary">
              Неожиданная ошибка интерфейса. Обновите страницу; если ошибка повторяется,
              проверьте журнал системы.
            </p>
            <p className="mt-2 break-all font-mono text-xs text-text-secondary">
              {this.state.error.message}
            </p>
          </Panel>
        </main>
      );
    }
    return this.props.children;
  }
}
