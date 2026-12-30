"""Safe adapter errors: messages contain no URLs, bodies or credentials."""

from src.exceptions.context import NewsFetchError as NewsFetchError


class UnsafeSourceURL(NewsFetchError):
    """URL/DNS/redirect не прошёл обязательную сетевую политику."""

    def __init__(self) -> None:
        super().__init__("unsafe_url")
