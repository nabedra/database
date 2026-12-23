"""Point an error about a query at the line of the program that wrote it, not at one in here."""
from __future__ import annotations

from collections.abc import Callable
from functools import wraps
import os
import sys
from typing import Any, TypeVar

from .errors import QueryError

_F = TypeVar("_F")
_HERE = os.path.dirname(os.path.abspath(__file__)) + os.sep
_SHOWN = ("__get__", "__call__", "__getitem__", "__getattr__", "__contains__", "__iter__", "__len__", "__bool__")


class _Unknown(QueryError, AttributeError):
    """A name that doesn't exist. An AttributeError too, so that hasattr() and editors work as usual."""

    # Python would add its own guess to ours if it could fill these in.
    name = property(lambda self: None, lambda self, value: None)
    obj = property(lambda self: None, lambda self, value: None)


_Unknown.__name__ = _Unknown.__qualname__ = "QueryError"
_Unknown.__module__ = QueryError.__module__


def unknown_name(message: str) -> QueryError:
    return _Unknown(message)


def _point(error: QueryError) -> QueryError:
    """Add the caller's line, once, and drop the lines of this package from the traceback."""
    if error.lineno is None:
        frame = sys._getframe(2)
        while frame.f_back is not None and frame.f_code.co_filename.startswith(_HERE):
            frame = frame.f_back
        error.filename, error.lineno = frame.f_code.co_filename, frame.f_lineno
        import linecache

        line = linecache.getline(error.filename, error.lineno, frame.f_globals).strip()
        error.add_note(f"{error.filename}, line {error.lineno}" + (f": {line}" if line else ""))
    return error.with_traceback(None)


def _pointed(function: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(function)
    def call(*args: Any, **options: Any) -> Any:
        try:
            return function(*args, **options)
        except QueryError as error:
            raise _point(error) from None

    return call


def on_user_line(target: _F) -> _F:
    """Wrap a function, or every public function of a class."""
    if not isinstance(target, type):
        return _pointed(target)  # type: ignore[arg-type, return-value]
    for name, value in list(vars(target).items()):
        public = not name.startswith("_") or name in _SHOWN or name.startswith("__") and name.endswith("__") \
            and name not in ("__init__", "__new__", "__repr__", "__init_subclass__", "__class_getitem__", "__hash__",
                             "__annotate__", "__annotate_func__", "__prepare__", "__set_name__")
        if public and hasattr(value, "__code__"):
            setattr(target, name, _pointed(value))
        elif public and isinstance(value, classmethod):
            setattr(target, name, classmethod(_pointed(value.__func__)))
    return target
