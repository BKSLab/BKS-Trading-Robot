import { useEffect, useRef, type ReactNode } from "react";

export function ConfirmActionDialog({
  title,
  children,
  pending,
  onCancel,
  onConfirm,
}: {
  title: string;
  children: ReactNode;
  pending: boolean;
  onCancel: () => void;
  onConfirm: () => Promise<unknown>;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const cancel = useRef<HTMLButtonElement>(null);
  const submitted = useRef(false);
  useEffect(() => {
    const previous = document.activeElement;
    const element = dialog.current;
    if (element?.showModal) element.showModal();
    else element?.setAttribute("open", "");
    cancel.current?.focus();
    return () => {
      element?.close?.();
      if (previous instanceof HTMLElement && previous.isConnected)
        previous.focus();
    };
  }, []);
  return (
    <dialog
      ref={dialog}
      aria-labelledby="confirm-action-title"
      onCancel={(event) => {
        event.preventDefault();
        if (!pending && !submitted.current) onCancel();
      }}
      className="m-auto max-h-[90dvh] w-[calc(100%_-_2rem)] max-w-md overflow-y-auto rounded-lg border border-border bg-bg-panel p-5 text-text-primary backdrop:bg-black/70"
    >
      <h2 id="confirm-action-title" className="text-lg font-semibold">
        {title}
      </h2>
      <div className="mt-3 text-sm leading-relaxed">{children}</div>
      <div className="mt-5 flex flex-wrap gap-3">
        <button
          ref={cancel}
          type="button"
          disabled={pending}
          onClick={() => {
            if (!pending && !submitted.current) onCancel();
          }}
          className="rounded border border-border px-3 py-2"
        >
          Назад
        </button>
        <button
          type="button"
          disabled={pending}
          onClick={(event) => {
            if (event.detail > 1 || pending || submitted.current) return;
            submitted.current = true;
            void Promise.resolve()
              .then(onConfirm)
              .catch(() => undefined)
              .finally(() => {
                submitted.current = false;
              });
          }}
          className="rounded border border-warning px-3 py-2 text-warning"
        >
          {pending ? "Отправка…" : "Подтвердить действие"}
        </button>
      </div>
    </dialog>
  );
}
