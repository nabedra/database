"""Tables: a query over all of its rows, and the ways to change them."""
from __future__ import annotations

from collections.abc import Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, TypeAlias, TypeVar, cast

from ._plan import VALUE, Scope, Slot
from ._rows import columns_of, decode_count, decoded, encoded, objects
from ._run import run, whole
from ._types import PHRASES, Type, parse
from ._where import on_user_line
from .columns import Column, Expression, Value
from .errors import LimitExceededError, NotFoundError, ProtocolError, QueryError, ValidationError
from .models import Model, Row
from .query import AsyncQuery, Query, Wait, _Steps
from .validation import validate_identifier

if TYPE_CHECKING:
    from .client import Database

__all__ = ["AsyncTable", "BadRows", "FileFormat", "Loaded", "Table", "TableInfo"]

R = TypeVar("R")
BadRows: TypeAlias = Literal["stop", "skip", "keep"]
FileFormat: TypeAlias = Literal["parquet", "csv", "json"]
_MAX_ROWS = 10_000
_FORMATS = {"parquet": "parquet", "csv": "csv", "tsv": "csv", "json": "json", "jsonl": "json", "ndjson": "json"}


@dataclass(frozen=True, slots=True)
class Loaded:
    """What load() did: the new files, the rows they had and the bad rows it left out."""

    files: int
    rows: int
    bad_rows: int


@dataclass(frozen=True, slots=True)
class TableInfo:
    """What the server says about a table. A table created again with the same name has another id."""

    id: str
    name: str
    key: str | None
    columns: dict[str, str]
    """Each column with its type as the server writes it, such as {"price": "decimal(12,2)"}."""


class Described:
    """A table as the server knows it."""

    __slots__ = ("id", "key", "name", "scope")

    def __init__(self, table_id: str, name: str, slots: tuple[Slot, ...], key: str | None) -> None:
        self.id = table_id
        self.name = name
        self.scope = Scope(slots, {})
        self.key = key


def read_types(columns: object) -> tuple[Slot, ...]:
    """Read [[name, type]...] from the server."""
    if type(columns) is not list or not columns:
        raise ProtocolError("The server sent a table without columns")
    slots = []
    for column in columns:
        if type(column) is not list or len(column) != 2 or type(column[0]) is not str or not column[0]:
            raise ProtocolError("The server sent a column without its name and type")
        try:
            kind, empty = parse(column[1])
        except (ValueError, TypeError):
            raise ProtocolError(f'The server sent an unknown type for "{column[0]}"') from None
        slots.append(Slot(column[0], kind, VALUE if empty else None))
    if len({slot.name for slot in slots}) != len(slots):
        raise ProtocolError("The server sent two columns with one name")
    return tuple(slots)


def described(data: object) -> Described:
    from .client import _table_uuid

    if type(data) is not dict or not {"id", "name", "columns", "key", "format"} <= data.keys():
        raise ProtocolError("The server sent a table without its id, name, columns, key and format")
    slots = read_types(data["columns"])
    key = data["key"]
    if key is not None and key not in {slot.name for slot in slots}:
        raise ProtocolError("The server sent a key that is not a column")
    return Described(_table_uuid(data["id"], protocol=True), validate_identifier(data["name"]), slots, key)


def model_scope(model: type[Model], *, empty: bool = False) -> Scope:
    """The columns of a model as the first step sees them. They never change, so each model keeps its own."""
    if empty:
        slots = tuple(Slot(name, _known(model, name, made), VALUE) for name, made in model.__columns__.items())
        return Scope(slots, {(model, name): at for at, name in enumerate(model.__columns__)})
    scope = model.__scope__
    if scope is None:
        slots = tuple(Slot(name, _known(model, name, made), VALUE if made._says else None)
                      for name, made in model.__columns__.items())
        scope = model.__scope__ = Scope(slots, {(model, name): at for at, name in enumerate(model.__columns__)})
    return scope


def _known(model: type[Model], name: str, made: Column[object]) -> Type:
    if made._type is None:
        raise QueryError(f'The type of "{name}" in {model.__name__} is not known. Write {name}: Column[...].')
    return made._type


def matched(model: type[Model], table: Described) -> None:
    """Check a model against the table. The table can have more columns, and in another order."""
    theirs, name = table.scope, model.__name__
    for slot in model_scope(model).slots:
        at = theirs.named.get(slot.name)
        if at is None:
            raise ValidationError(f'The table "{table.name}" has no column "{slot.name}", and {name} does. It has: '
                                  f"{', '.join(theirs.named)}. Take it out of {name}, or write "
                                  f"db.table({name}).add_column({name}.{slot.name}) to add it.")
        there = theirs.slots[at]
        if there.type.kind != slot.type.kind:
            raise ValidationError(f'"{slot.name}" is {PHRASES[there.type.kind]} in the table "{table.name}", and '
                                  f"{PHRASES[slot.type.kind]} in {name}. Change its type in {name}.")
        if there.empty is not None and slot.empty is None:
            raise ValidationError(f'"{slot.name}" can be empty in the table "{table.name}", and {name} says it can\'t. '
                                  f"Write {slot.name}: Column[... | None].")


def file_format(path: object, given: object) -> str:
    if not isinstance(path, str) or not path:
        raise QueryError('read() needs the path of the files. Write db.read("s3://bucket/folder/*.parquet").')
    if given is not None:
        if given not in ("parquet", "csv", "json"):
            raise QueryError(f'format= can be "parquet", "csv" or "json", not "{given}". Write format="parquet".')
        return str(given)
    name = path.rsplit("/", 1)[-1].lower()
    parts = name.split(".")
    if len(parts) > 2 and parts[-1] in ("gz", "zst", "bz2", "snappy"):
        parts.pop()
    found = _FORMATS.get(parts[-1]) if len(parts) > 1 else None
    if found is None:
        raise QueryError(f'The name "{name}" doesn\'t say what kind of files these are. Write format="parquet", '
                         'format="csv" or format="json".')
    return found


def bad_rows_option(value: object) -> str:
    if value not in ("stop", "skip", "keep"):
        raise QueryError(f'bad_rows= can be "stop", "skip" or "keep", not "{value}". Write bad_rows="skip".')
    return str(value)


class _Rows(_Steps[R]):
    """What each way to change a table does. As in _Steps, a method that waits is a coroutine."""

    __slots__ = ()

    @property
    def name(self) -> str:
        """The name of the table."""
        source = self._source
        return source.name if isinstance(source, Described) else cast(str, cast("type[Model]", source).__table__)

    async def _describe(self) -> TableInfo:
        table = await self._described()
        return TableInfo(table.id, table.name, table.key,
                         {slot.name: slot.type.wire + ("?" if slot.empty is not None else "") for slot in table.scope.slots})

    async def _described(self) -> Described:
        source = self._source
        if isinstance(source, Described):
            return source
        return (await self._db._describe(cast(str, cast("type[Model]", source).__table__)))[0]

    async def _write(self, operation: str, payload: dict[str, object], decode: object) -> Any:
        """Send a change. The server refuses an old identity before it changes anything, so one more try is safe."""
        await self._db._transport._begin()
        source = self._source
        if isinstance(source, Described):
            return await self._db._send(operation, {"table_id": source.id, **payload}, decode)
        model = cast("type[Model]", source)
        name = cast(str, model.__table__)
        table, known = await self._db._describe(name)
        matched(model, table)
        try:
            return await self._db._send(operation, {"table_id": table.id, **payload}, decode)
        except (NotFoundError, ValidationError, ProtocolError) as error:
            if not known:
                raise
            # When the model no longer fits the table, that says so better than the server can.
            now, _ = await self._db._describe(name, fresh=True)
            matched(model, now)
            if now.id == table.id or isinstance(error, ProtocolError):
                raise
        return await self._db._send(operation, {"table_id": now.id, **payload}, decode)

    async def _insert(self, rows: tuple[R, ...]) -> None:
        if not rows:
            raise ValidationError("insert() needs a row. Write insert(Order(...)).")
        if len(rows) == 1 and isinstance(rows[0], list | tuple):
            raise ValidationError("insert() takes rows, not a list. Write insert_many(rows).")
        await self._insert_many(rows)

    async def _insert_many(self, rows: Iterable[R]) -> int:
        batch: list[object] = []
        try:
            iterator = iter(rows)
        except TypeError:
            raise ValidationError("insert_many() takes a list of rows. Write insert(row) for one.") from None
        for row in iterator:
            if len(batch) == _MAX_ROWS:
                raise LimitExceededError("insert_many() takes up to 10,000 rows, and each call is saved by itself. "
                                         "Divide them into several calls.")
            batch.append(row)
        if not batch:
            return 0
        names, values = await self._db._transport._finish(columns_of(batch, self._shape, self._own_scope().slots))

        def inserted(data: object) -> int:
            if type(data) is not int or data != len(batch):
                raise ProtocolError("The server saved another number of rows")
            return data

        return cast(int, await self._write("table.insert_many", {"columns": names, "values": values}, inserted))

    def _own_scope(self) -> Scope:
        source = self._source
        return source.scope if isinstance(source, Described) else model_scope(cast("type[Model]", source))

    async def _upsert(self, row: R) -> None:
        names, values = whole(columns_of((row,), self._shape, self._own_scope().slots))
        await self._write("table.upsert", {"row": {name: value[0] for name, value in zip(names, values, strict=True)}}, _nothing)

    def _key(self, key: object) -> object:
        source = self._source
        name = source.key if isinstance(source, Described) else cast("type[Model]", source).__key__
        if name is None:
            raise ValidationError(f"{self.name} has no key to find a row by. Write where(...).first().")
        slot = self._own_scope().slots[self._own_scope().named[name]]
        return encoded(name, slot.type, False, (key,))[0]

    async def _get(self, key: str | int) -> R | None:
        slots, shape = self._own_scope().slots, self._shape

        def row(data: object) -> object:
            if data is None:
                return None
            # Another program may have added columns, and those are not in the model.
            if type(data) is not dict or not {slot.name for slot in slots} <= data.keys():
                raise ProtocolError("The server sent a row without all the columns of the table")
            columns = [decoded(slot.type, slot.empty is not None, [data[slot.name]], slot.type) for slot in slots]
            return objects(shape, [slot.name for slot in slots], columns, 1)[0]

        return cast("R | None", await self._write("table.get", {"key": self._key(key)}, row))

    async def _update(self, key: str | int, values: Mapping[str, Value]) -> bool:
        slots = {slot.name: slot for slot in self._own_scope().slots}
        for name in values:
            if name not in slots:
                raise ValidationError(f'The table has no column "{name}". It has: {", ".join(slots)}.')
        made = {name: encoded(name, slots[name].type, slots[name].empty is not None, (value,))[0]
                for name, value in values.items()}
        return cast(bool, await self._write("table.update", {"key": self._key(key), "values": made}, _yes_or_no))

    async def _delete(self, key: str | int) -> bool:
        return cast(bool, await self._write("table.delete", {"key": self._key(key)}, _yes_or_no))

    def _load(self, path: str, format: str | None, bad_rows: str) -> Coroutine[object, object, Loaded]:
        self._olap("load()")
        if bad_rows not in ("stop", "skip") and bad_rows_option(bad_rows):
            raise QueryError('load() can\'t keep bad rows in a table. Write bad_rows="skip", and look at them with '
                             'db.read(path, bad_rows="keep").')
        payload: dict[str, object] = {"files": path, "format": file_format(path, format),
                                      "bad_rows": bad_rows_option(bad_rows)}

        def loaded(data: object) -> Loaded:
            if type(data) is not dict or data.keys() != {"files", "rows", "bad_rows"}:
                raise ProtocolError("The server didn't say what it loaded")
            return Loaded(*(decode_count(data[name]) for name in ("files", "rows", "bad_rows")))

        return self._write("table.load", payload, loaded)

    def _export(self, path: str) -> Coroutine[object, object, int]:
        self._olap("export()")
        if not isinstance(path, str) or not path:
            raise ValidationError('export() needs a folder. Write export("s3://bucket/folder").')

        def exported(data: object) -> int:
            if type(data) is not dict or data.keys() != {"files", "rows"}:
                raise ProtocolError("The server didn't say what it exported")
            return decode_count(data["rows"])

        return self._write("table.export", {"path": path}, exported)

    async def _change(self, operation: str, decode: object, **payload: object) -> None:
        """Send a change of the table itself."""
        await self._db._send(operation, {"table_id": (await self._described()).id, **payload}, decode)
        self._db._forget()

    def _add_column(self, column: object) -> Coroutine[object, object, None]:
        if not isinstance(column, Expression) or column._fn != "ref" or column._name is None or column._type is None:
            raise QueryError("add_column() takes a column of a model. Write add_column(Order.note).")
        if not column._says:
            raise QueryError(f'"{column._name}" needs to accept empty values, because the old rows have none. Write '
                             f"{column._name}: Column[... | None] = column(default=None).")
        return self._change("table.add_column", described, column=[column._name, column._type.wire + "?"])

    def _drop_column(self, name: str) -> Coroutine[object, object, None]:
        self._olap("drop_column()")
        return self._change("table.drop_column", described, column=validate_identifier(name))


class Table(_Rows[R], Query[R]):
    """A table of the database. Ask it questions as any query, or change its rows."""

    __slots__ = ()

    def describe(self) -> TableInfo:
        """What the server says about the table: its id, its key and the type of each column.

        A table opened without a model keeps what it was when you opened it. Open it again after add_column().
        """
        return run(self._describe())

    def insert(self, *rows: R) -> None:
        """Add these rows. All of them are saved, or none."""
        run(self._insert(rows))

    def insert_many(self, rows: Iterable[R]) -> int:
        """Add up to 10,000 rows in one step, and return how many. All of them are saved, or none."""
        return run(self._insert_many(rows))

    def upsert(self, row: R) -> None:
        """Add a row, or replace the one with the same key."""
        run(self._upsert(row))

    def get(self, key: str | int) -> R | None:
        """The row with this key, or None."""
        return run(self._get(key))

    def update(self, key: str | int, values: Mapping[str, Value]) -> bool:
        """Change these columns of the row with this key. False when there is none."""
        return run(self._update(key, values))

    def delete(self, key: str | int) -> bool:
        """Delete the row with this key. False when there is none."""
        return run(self._delete(key))

    def load(self, path: str, *, format: FileFormat | None = None, bad_rows: Literal["stop", "skip"] = "stop") -> Loaded:
        """Add the rows of files in a bucket. Files that were loaded before are left out."""
        return run(self._load(path, format, bad_rows))

    def export(self, path: str) -> int:
        """Write the rows, as they are at one moment, as Parquet files to an empty folder. Gives their number."""
        return run(self._export(path))

    def drop(self) -> None:
        """Delete the table with all its rows."""
        run(self._change("table.drop", _nothing))

    def add_column(self, column: Column[object] | Expression[object]) -> None:
        """Add a column that the model already has: add_column(Order.note). The old rows have it empty."""
        run(self._add_column(column))

    def drop_column(self, name: str) -> None:
        """Delete a column with its values. Take it out of the model too."""
        run(self._drop_column(name))


class AsyncTable(_Rows[R], AsyncQuery[R]):
    """A table of an AsyncDatabase. Ask it questions as any query, or change its rows. Both are awaited."""

    __slots__ = ()

    async def describe(self) -> TableInfo:
        """What the server says about the table: its id, its key and the type of each column.

        A table opened without a model keeps what it was when you opened it. Open it again after add_column().
        """
        return await self._describe()

    async def insert(self, *rows: R) -> None:
        """Add these rows. All of them are saved, or none."""
        await self._insert(rows)

    async def insert_many(self, rows: Iterable[R]) -> int:
        """Add up to 10,000 rows in one step, and return how many. All of them are saved, or none."""
        return await self._insert_many(rows)

    async def upsert(self, row: R) -> None:
        """Add a row, or replace the one with the same key."""
        await self._upsert(row)

    async def get(self, key: str | int) -> R | None:
        """The row with this key, or None."""
        return await self._get(key)

    async def update(self, key: str | int, values: Mapping[str, Value]) -> bool:
        """Change these columns of the row with this key. False when there is none."""
        return await self._update(key, values)

    async def delete(self, key: str | int) -> bool:
        """Delete the row with this key. False when there is none."""
        return await self._delete(key)

    def load(self, path: str, *, format: FileFormat | None = None,
             bad_rows: Literal["stop", "skip"] = "stop") -> Wait[Loaded]:
        """Add the rows of files in a bucket. Files that were loaded before are left out."""
        return self._load(path, format, bad_rows)

    def export(self, path: str) -> Wait[int]:
        """Write the rows, as they are at one moment, as Parquet files to an empty folder. Gives their number."""
        return self._export(path)

    async def drop(self) -> None:
        """Delete the table with all its rows."""
        await self._change("table.drop", _nothing)

    def add_column(self, column: Column[object] | Expression[object]) -> Wait[None]:
        """Add a column that the model already has: add_column(Order.note). The old rows have it empty."""
        return self._add_column(column)

    def drop_column(self, name: str) -> Wait[None]:
        """Delete a column with its values. Take it out of the model too."""
        return self._drop_column(name)


def _nothing(data: object) -> None:
    if data is not None:
        raise ProtocolError("Expected a null result")


def _yes_or_no(data: object) -> bool:
    if type(data) is not bool:
        raise ProtocolError("Expected a boolean result")
    return data


def wire_columns(model: type[Model]) -> Sequence[list[str]]:
    return [[slot.name, slot.type.wire + ("?" if slot.empty is not None else "")] for slot in model_scope(model).slots]


if not TYPE_CHECKING:
    for _kind in (_Rows, Table, AsyncTable):
        on_user_line(_kind)

