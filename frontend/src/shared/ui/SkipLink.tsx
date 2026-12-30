/** Ссылка «Перейти к содержимому» — спецификация §8. */
export function SkipLink() {
  return (
    <a
      href="#main-content"
      className="sr-only focus:not-sr-only focus:absolute focus:left-4 focus:top-4 focus:z-50 focus:rounded focus:bg-bg-elevated focus:px-4 focus:py-2 focus:text-sm focus:text-text-primary focus:shadow-lg"
    >
      Перейти к содержимому
    </a>
  );
}
