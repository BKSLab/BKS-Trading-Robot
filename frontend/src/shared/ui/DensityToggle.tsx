import { useUiStore, type Density } from "@/shared/config/ui-store";
import { cn } from "@/shared/lib/cn";

const OPTIONS: Array<{ value: Density; label: string }> = [
  { value: "compact", label: "Компактно" },
  { value: "comfortable", label: "Комфортно" },
];

/**
 * Переключатель плотности интерфейса (§3.3). Кнопки с aria-pressed —
 * полностью доступны с клавиатуры; значение персистится в localStorage
 * через ui-store.
 */
export function DensityToggle({ className }: { className?: string }) {
  const density = useUiStore((state) => state.density);
  const setDensity = useUiStore((state) => state.setDensity);

  return (
    <div
      role="group"
      aria-label="Плотность интерфейса"
      className={cn("inline-flex rounded-md border border-border bg-bg-elevated p-0.5", className)}
    >
      {OPTIONS.map(({ value, label }) => (
        <button
          key={value}
          type="button"
          aria-pressed={density === value}
          onClick={() => setDensity(value)}
          className={cn(
            "rounded px-2 py-0.5 text-xs transition-colors",
            density === value
              ? "bg-bg-panel font-semibold text-text-primary"
              : "text-text-secondary hover:text-text-primary",
          )}
        >
          {label}
        </button>
      ))}
    </div>
  );
}
