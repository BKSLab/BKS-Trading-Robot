export function PreviewBanner() {
  if (import.meta.env.VITE_PREVIEW_MODE !== "true") return null;

  return (
    <div
      role="note"
      aria-label="Локальный предпросмотр"
      className="shrink-0 border-b border-warning/40 bg-warning/10 px-4 py-2 text-center text-sm font-semibold text-warning"
    >
      Локальный предпросмотр · синтетический рынок · PAPER
    </div>
  );
}
