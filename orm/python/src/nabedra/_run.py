"""One description of each request, and two ways to wait for it.

What a method does is written once, as a coroutine. AsyncDatabase gives it to the program, which awaits it. Database runs it
here at once: its transport blocks the thread instead of giving control back, so the coroutine ends in one go.
"""
from __future__ import annotations

from collections.abc import Coroutine, Generator
from typing import Any, TypeVar

_T = TypeVar("_T")


def run(work: Coroutine[object, object, _T]) -> _T:
    """Do all of it now, in this thread."""
    try:
        work.send(None)
    except StopIteration as done:
        return done.value  # type: ignore[no-any-return]
    work.close()
    raise RuntimeError("A blocking request gave control back")


def whole(work: Generator[None, None, _T]) -> _T:
    """Do long work, which yields where others could have a turn, without giving them one."""
    try:
        while True:
            next(work)
    except StopIteration as done:
        return done.value  # type: ignore[no-any-return]
