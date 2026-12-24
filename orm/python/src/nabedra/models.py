"""Models: a table, or the shape of an answer, as a class with columns."""
from __future__ import annotations

from decimal import Decimal
import sys
from typing import TYPE_CHECKING, ClassVar, Literal, Self, TypeVar, cast, dataclass_transform, overload

from ._functions import suggest
from ._types import PHRASES, Type, decimal_type, from_python, list_type, shown
from ._where import _HERE, on_user_line, unknown_name
from .columns import Column, Expression, Value, _digits, reference
from .errors import QueryError, ValidationError

if TYPE_CHECKING:
    from ._plan import Scope

__all__ = ["Model", "Row", "column"]

T = TypeVar("T")
_D = TypeVar("_D", Decimal, Decimal | None, list[Decimal], list[Decimal] | None, list[Decimal | None],
             list[Decimal | None] | None)
_N = TypeVar("_N", int, float, int | None, float | None, list[int], list[float], list[int] | None, list[float] | None,
             list[int | None], list[float | None], list[int | None] | None, list[float | None] | None)
_MISSING = object()


class _Options(Column[object]):
    """What column() was told, until its model takes it over."""

    __slots__ = ("bits", "default", "digits", "scale")

    bits: int | None
    default: object
    digits: int | None
    scale: int | None


@overload
def column(*, default: T, digits: int = ..., scale: int = ..., bits: int = ...) -> Column[T]: ...  # pyright: ignore[reportInvalidTypeVarUse]
@overload
def column(*, digits: int, scale: int) -> Column[_D]: ...
@overload
def column(*, bits: Literal[8, 16, 32, 64]) -> Column[_N]: ...
def column(*, default: object = _MISSING, digits: int | None = None, scale: int | None = None,
           bits: int | None = None) -> object:
    """Options of a model's column: a default for new rows, the digits of a decimal and the size of a number.

    price: Column[Decimal] = column(digits=12, scale=2) has 12 digits, 2 of them after the point.
    year: Column[int] = column(bits=16) takes less room. An int has 64, 32, 16 or 8 bits, and a float 64 or 32.
    On a list they are those of its items: scores: Column[list[int]] = column(bits=8).
    """
    made = _Options.__new__(_Options)
    made._fn, made._args, made._type, made._name, made._owner = "ref", (), None, None, None
    made.default, made.digits, made.scale, made.bits = default, digits, scale, bits
    return made


class _ModelType(type):
    """Say which column was meant when a name is wrong."""

    if not TYPE_CHECKING:
        def __getattr__(cls, name):
            columns = cls.__dict__.get("__columns__")
            if not columns or name.startswith("_"):
                raise AttributeError(name)
            raise unknown_name(f'{cls.__name__} has no column "{name}". {suggest(name, list(columns), "It has")}')


@dataclass_transform(kw_only_default=True, field_specifiers=(column,))
class Model(metaclass=_ModelType):
    """A table, or the shape of an answer.

    class Order(Model, table="orders", key="id"):    a table, with the column that identifies a row
        id: Column[str]
        price: Column[Decimal]

    class Sales(Model):                              what one row of an answer has
        revenue = Order.price.sum()
    """

    __slots__ = ("__dict__", "__weakref__")

    __columns__: ClassVar[dict[str, Column[object]]] = {}
    __made__: ClassVar[dict[str, Expression[object]]] = {}
    __defaults__: ClassVar[dict[str, object]] = {}
    __table__: ClassVar[str | None] = None
    __key__: ClassVar[str | None] = None
    __scope__: ClassVar[Scope | None] = None

    def __init_subclass__(cls, table: str | None = None, key: str | None = None) -> None:
        cls.__table__ = table or cls.__table__
        cls.__key__ = key or cls.__key__
        cls.__scope__ = None
        kinds = {name: (made._type, made._says) for name, made in cls.__columns__.items()}
        made_by, defaults = dict(cls.__made__), dict(cls.__defaults__)
        own = cls.__dict__
        for name, annotation in _annotations(cls).items():
            if name.startswith("__"):
                continue
            kind = _declared(cls, name, annotation)
            if kind is None:
                continue
            value = own.get(name, _MISSING)
            if isinstance(value, _Options):
                kind = _sized(name, kind[0], value), kind[1]
                if value.default is not _MISSING:
                    defaults[name] = value.default
            elif value is not _MISSING and not isinstance(value, Expression):
                raise QueryError(f'"{name}" can\'t have a plain value. Write {name}: Column[...] = column(default=...).')
            kinds[name] = kind
            made_by.pop(name, None)
        for name, value in list(own.items()):
            if isinstance(value, _Options):
                if name not in kinds:
                    raise QueryError(f'"{name}" needs its type. Write {name}: Column[str] = column(...).')
            elif isinstance(value, Expression):
                if value._fn == "ref" and value._owner is cls:
                    continue
                kinds[name] = value._type, value._says
                made_by[name] = value
        if key is not None and key not in kinds:
            raise QueryError(f'{cls.__name__} has no column "{key}" to be its key. {suggest(key, list(kinds), "It has")}')
        columns = {}
        for name, (kind_, says) in kinds.items():
            columns[name] = reference(cls, name, kind_, says)
            setattr(cls, name, columns[name])
        cls.__columns__, cls.__made__, cls.__defaults__ = columns, made_by, defaults

    if not TYPE_CHECKING:
        def __init__(self, **values):
            columns = self.__columns__
            if values.keys() != columns.keys():
                for name in values:
                    if name not in columns:
                        raise ValidationError(f'{type(self).__name__} has no column "{name}". '
                                              f"{suggest(name, list(columns), 'It has')}")
                values = {**self.__defaults__, **values}
                missing = [name for name in columns if name not in values]
                if missing:
                    raise ValidationError(f"{type(self).__name__} needs {', '.join(missing)}.")
            self.__dict__.update(values)

    def __eq__(self, other: object) -> bool:
        return type(self) is type(other) and self.__dict__ == other.__dict__

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"{type(self).__name__}({', '.join(f'{name}={value!r}' for name, value in self.__dict__.items())})"

    @classmethod
    def alias(cls) -> type[Self]:
        """The same table a second time, to join it with itself."""
        return cast("type[Self]", _ModelType(cls.__name__, (cls,), {"__module__": cls.__module__}))


def _annotations(cls: type) -> dict[str, object]:
    """The annotations of this class alone, evaluated where the class was written."""
    if sys.version_info >= (3, 14):
        import annotationlib

        found = annotationlib.get_annotations(cls, format=annotationlib.Format.FORWARDREF)
    else:
        found = cls.__dict__.get("__annotations__", {})
    if not any(isinstance(value, str) for value in found.values()):
        return dict(found)
    names = dict(vars(sys.modules[cls.__module__])) if cls.__module__ in sys.modules else {}
    frame = sys._getframe(2)
    while frame is not None and frame.f_code.co_filename.startswith(_HERE):
        frame = frame.f_back  # type: ignore[assignment]
    if frame is not None:
        names = {**names, **frame.f_globals, **frame.f_locals}
    result: dict[str, object] = {}
    for name, value in found.items():
        if isinstance(value, str) and "ClassVar" not in value:
            try:
                value = eval(value, names)  # noqa: S307 - an annotation of the program itself
            except Exception as error:
                raise QueryError(f'The type of "{name}" can\'t be read: {error}. '
                                 "Import what it uses at the top of the file, outside TYPE_CHECKING.") from None
        result[name] = value
    return result


def _sized(name: str, kind: Type, options: _Options) -> Type:
    """The type with the digits or the bits of column(). Those of a list are for its items."""
    if options.digits is None and options.scale is None and options.bits is None:
        return kind
    inner = kind
    while inner.item is not None:
        inner = inner.item[0]
    made = inner
    if options.digits is not None or options.scale is not None:
        if inner.kind != "decimal":
            raise QueryError(f'digits= and scale= are for decimals, and "{name}" is {kind.wire}. '
                             f"Write {name}: Column[Decimal].")
        try:
            _digits(options.digits, options.scale, "column(digits=12, scale=2)")
        except QueryError as error:
            raise QueryError(f'The type of "{name}" isn\'t possible. {error}') from None
        made = decimal_type(cast(int, options.digits), cast(int, options.scale))
    if options.bits is not None:
        sized = inner.sized(options.bits)
        if sized is None:
            sizes = {"int": "64, 32, 16 or 8", "float": "64 or 32"}.get(inner.kind)
            raise QueryError(f'"{name}" can have {sizes} bits, not {shown(options.bits)}. '
                             f"Write {name}: Column[{inner.kind}] = column(bits=32)." if sizes else
                             f'bits= is for int and float, and "{name}" is {PHRASES[inner.kind]}. Leave it out.')
        made = sized

    def within(outer: Type) -> Type:
        return made if outer.item is None else list_type(within(outer.item[0]), outer.item[1])

    return within(kind)


def _declared(cls: type, name: str, annotation: object) -> tuple[Type, bool] | None:
    if getattr(annotation, "__origin__", None) is not Column:
        if isinstance(annotation, str) or "ClassVar" in str(annotation) or name.startswith("_"):
            return None
        shown = getattr(annotation, "__name__", str(annotation))
        raise QueryError(f'"{name}" is not a column yet. Write {name}: Column[{shown}].')
    inner = annotation.__args__[0]  # type: ignore[attr-defined]
    kind = from_python(inner)
    if kind is None:
        shown = getattr(inner, "__name__", str(inner))
        raise QueryError(f'"{name}" can\'t be {shown}. Use str, int, float, Decimal, bool, date, datetime, bytes, '
                         "list[...] or another Model, with | None if it can be empty.")
    return kind


class Row:
    """One row of an answer without a model: row.price or row["price"]."""

    __slots__ = ("__dict__",)

    def __init__(self, values: dict[str, Value]) -> None:
        self.__dict__.update(values)

    def __getattr__(self, name: str) -> Value:
        if name.startswith("__"):
            raise AttributeError(name)
        raise unknown_name(f'This row has no "{name}". {suggest(name, list(self.__dict__), "It has")}')

    def __getitem__(self, name: str) -> Value:
        try:
            return cast(Value, self.__dict__[name])
        except KeyError:
            raise KeyError(f'This row has no "{name}". {suggest(str(name), list(self.__dict__), "It has")}') from None

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Row) and self.__dict__ == other.__dict__

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"Row({', '.join(f'{name}={value!r}' for name, value in self.__dict__.items())})"


if not TYPE_CHECKING:
    on_user_line(_ModelType)
    column = on_user_line(column)
    # A class statement calls this one, so its errors point at the class.
    Model.__init_subclass__ = classmethod(on_user_line(Model.__init_subclass__.__func__))
