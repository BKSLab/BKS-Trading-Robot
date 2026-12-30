"""Allowlisted Federal Reserve calendar HTML structure; no date inference."""

import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

from src.domain.context.fetch import RawSourceItem
from src.infrastructure.news.errors import NewsFetchError

_VOID = frozenset(
    {
        "area",
        "base",
        "br",
        "col",
        "embed",
        "hr",
        "img",
        "input",
        "link",
        "meta",
        "param",
        "source",
        "track",
        "wbr",
    }
)


@dataclass
class _Node:
    tag: str
    attrs: dict[str, str | None] = field(default_factory=dict)
    children: list["_Node | str"] = field(default_factory=list)

    def nodes(self) -> Iterator["_Node"]:
        yield self
        for child in self.children:
            if isinstance(child, _Node):
                yield from child.nodes()

    def text(self) -> str:
        return " ".join(
            " ".join(
                child if isinstance(child, str) else child.text() for child in self.children
            ).split()
        )

    def has_class(self, value: str) -> bool:
        return value in (self.attrs.get("class") or "").split()


class _Tree(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = _Node("root")
        self._stack = [self.root]

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        node = _Node(tag, dict(attrs))
        self._stack[-1].children.append(node)
        if tag not in _VOID:
            if len(self._stack) >= 128:
                raise NewsFetchError("invalid_fomc_structure")
            self._stack.append(node)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.handle_starttag(tag, attrs)
        if tag not in _VOID:
            self.handle_endtag(tag)

    def handle_endtag(self, tag: str) -> None:
        for index in range(len(self._stack) - 1, 0, -1):
            if self._stack[index].tag == tag:
                del self._stack[index:]
                break

    def handle_data(self, data: str) -> None:
        if self._stack[-1].tag not in ("script", "style"):
            self._stack[-1].children.append(data)


class FOMCCalendarExtractor:
    """Preserve year/month/day labels, projections marker and official links raw."""

    def extract(self, body: bytes, url: str) -> list[RawSourceItem]:
        parts = urlsplit(url)
        if parts.scheme != "https" or parts.hostname != "www.federalreserve.gov":
            raise NewsFetchError("html_host_not_approved")
        tree = _Tree()
        try:
            tree.feed(body.decode("utf-8-sig"))
            tree.close()
        except (UnicodeError, RecursionError) as error:
            raise NewsFetchError("invalid_fomc_structure") from error
        year: str | None = None
        items = []
        for node in tree.root.nodes():
            if node.tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
                # A new section invalidates the previous calendar context even
                # when its heading no longer matches the approved structure.
                # Never assign meetings in a changed section to an older year.
                year = None
                match = re.fullmatch(r"(\d{4}) FOMC Meetings", node.text())
                if match:
                    year = match[1]
            if not node.has_class("fomc-meeting"):
                continue
            fields = {
                name: next(
                    (
                        desc.text()
                        for desc in node.nodes()
                        if desc.has_class(f"fomc-meeting__{name}")
                    ),
                    "",
                )
                for name in ("month", "date")
            }
            if not year or not fields["month"] or not fields["date"]:
                raise NewsFetchError("invalid_fomc_structure")
            links = []
            for descendant in node.nodes():
                if descendant.tag != "a" or not descendant.attrs.get("href"):
                    continue
                target = urljoin(url, descendant.attrs["href"] or "")
                target_parts = urlsplit(target)
                if (
                    target_parts.scheme == "https"
                    and target_parts.hostname == "www.federalreserve.gov"
                    and not target_parts.username
                ):
                    links.append({"label": descendant.text(), "url": target})
            items.append(
                RawSourceItem(
                    source_url=f"{url.split('#', 1)[0]}#fomc{year}",
                    external_id=f"fomc:{year}:{fields['month']}:{fields['date']}",
                    title=f"FOMC {year} {fields['month']} {fields['date']}",
                    data={"year": year, **fields, "links": links},
                )
            )
        if not items:
            raise NewsFetchError("invalid_fomc_structure")
        return items
