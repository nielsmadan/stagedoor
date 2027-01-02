from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

from stagedoor.relay.bridges import CALLBOARD_TIMEOUT, Callboard, Envelope, body_marker

HISTORY_LIMIT = 50
MAX_HISTORY_PAGES = 20


@dataclass(frozen=True)
class Page:
    messages: list[Mapping[str, Any]]
    more: bool


class HistoryError(Exception):
    code: str | None = None


class HistoryFailed(HistoryError):
    def __init__(self, group: str, envelope: Envelope) -> None:
        super().__init__(f"group {group}: history failed: {envelope.describe()}")
        self.code = envelope.code


class HistoryTooLong(HistoryError):
    def __init__(self, group: str, pages: int) -> None:
        super().__init__(f"group {group}: history is longer than {pages} pages")


def history_args(  # noqa: PLR0913
    group: str,
    *,
    limit: int = HISTORY_LIMIT,
    after: str | None = None,
    before: str | None = None,
    sender: str | None = None,
    replies_to: str | None = None,
) -> list[str]:
    args = ["history", f"group:{group}", "--limit", str(limit)]
    if after is not None:
        args += ["--after", after]
    if before is not None:
        args += ["--before", before]
    if sender is not None:
        args += ["--from", sender]
    if replies_to is not None:
        args += ["--replies-to", replies_to]
    return args


def page_of(envelope: Envelope, group: str, replies_to: str | None = None) -> Page:
    raw, more = envelope.data.get("messages"), envelope.data.get("more")
    if (
        not isinstance(raw, list)
        or not isinstance(more, bool)
        or any(
            not isinstance(m, Mapping)
            or not isinstance(m.get("id"), str)
            or not m["id"].strip()
            or not isinstance(m.get("sender"), str)
            or not isinstance(m.get("body"), str)
            or "parent_id" not in m
            or (m["parent_id"] is not None and not isinstance(m["parent_id"], str))
            or (
                replies_to is not None
                and (not isinstance(m["parent_id"], str) or not m["parent_id"].strip())
            )
            for m in raw
        )
        or (more and not raw)
    ):
        raise HistoryFailed(group, Envelope(False, code="invalid_history", detail="invalid page"))
    return Page(raw, more)


def marked_post(pages: Iterable[Page], inbound_id: int) -> str | None:
    return next(
        (
            str(m["id"])
            for page in pages
            for m in page.messages
            if isinstance(m.get("body"), str) and body_marker(m["body"]) == inbound_id
        ),
        None,
    )


@dataclass(frozen=True)
class Paging:
    limit: int = HISTORY_LIMIT
    max_pages: int = MAX_HISTORY_PAGES


@dataclass(frozen=True)
class History:
    callboard: Callboard
    paging: Paging = field(default_factory=Paging)
    stopping: Callable[[], bool] = field(default=lambda: False, repr=False, compare=False)
    timeout: float = CALLBOARD_TIMEOUT

    def page(  # noqa: PLR0913
        self,
        group: str,
        *,
        after: str | None = None,
        before: str | None = None,
        sender: str | None = None,
        quiet: bool = True,
        replies_to: str | None = None,
    ) -> Page:
        if self.stopping():
            raise HistoryFailed(group, Envelope(False, code="stopped"))
        args = history_args(
            group,
            limit=self.paging.limit,
            after=after,
            before=before,
            sender=sender,
            replies_to=replies_to,
        )
        envelope = self.callboard.run(args, quiet=quiet, timeout=self.timeout)
        if not envelope.ok:
            raise HistoryFailed(group, envelope)
        return page_of(envelope, group, replies_to)

    def latest(self, group: str, *, replies_to: str | None = None) -> str | None:
        if self.stopping():
            raise HistoryFailed(group, Envelope(False, code="stopped"))
        envelope = self.callboard.run(
            history_args(group, limit=1, replies_to=replies_to), quiet=True, timeout=self.timeout
        )
        if not envelope.ok:
            raise HistoryFailed(group, envelope)
        messages = page_of(envelope, group, replies_to).messages
        return str(messages[-1]["id"]) if messages else None

    def backward(
        self, group: str, *, sender: str | None, quiet: bool, replies_to: str | None = None
    ) -> Iterator[Page]:
        before: str | None = None
        for _ in range(self.paging.max_pages):
            page = self.page(
                group, before=before, sender=sender, quiet=quiet, replies_to=replies_to
            )
            yield page
            if not page.more or not page.messages:
                return
            before = str(page.messages[0]["id"])
        raise HistoryTooLong(group, self.paging.max_pages)

    def forward(self, group: str, after: str, *, sender: str | None, quiet: bool) -> Iterator[Page]:
        for _ in range(self.paging.max_pages):
            page = self.page(group, after=after, sender=sender, quiet=quiet)
            yield page
            if not page.more or not page.messages:
                return
            after = str(page.messages[-1]["id"])
        raise HistoryTooLong(group, self.paging.max_pages)
