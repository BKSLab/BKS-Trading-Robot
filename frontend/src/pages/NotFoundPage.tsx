import { Link } from "react-router-dom";

export default function NotFoundPage() {
  return (
    <div className="flex flex-col gap-4">
      <h1 className="text-xl font-bold tracking-tight text-text-primary">Страница не найдена</h1>
      <p className="text-sm text-text-secondary">
        Такого маршрута нет. Вернитесь на{" "}
        <Link to="/" className="text-info underline underline-offset-2">
          страницу обзора
        </Link>
        .
      </p>
    </div>
  );
}
