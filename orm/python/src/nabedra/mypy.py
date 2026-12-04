"""Optional mypy plugin for dataclass table schemas and dictionary result types."""
from __future__ import annotations

from mypy.nodes import DictExpr, Expression, ListExpr, StrExpr, TupleExpr
from mypy.plugin import (
    AttributeContext, CheckerPluginInterface, MethodContext, MethodSigContext, Plugin,
)
from mypy.subtypes import find_member, is_subtype
from mypy.types import (
    AnyType, CallableType, ExtraAttrs, Instance, LiteralType, NoneType, Type, TypedDictType,
    TypeOfAny, TypeVarType, UnionType, UninhabitedType, get_proper_type,
)

from .validation import _IDENTIFIER

_COLUMNS = 'nabedra.columns.Columns'
_COLUMN = 'nabedra.columns.Column'
_NAMED_COLUMN = 'nabedra.columns._NamedColumn'
_DATABASE = 'nabedra.client.Database'
_TABLE = 'nabedra.table.Table'
_QUERY = 'nabedra.query.Query'
_AGGREGATE = 'nabedra.agg.Aggregate'
_NUMERIC = {'builtins.int', 'builtins.float'}
_ORDERABLE = _NUMERIC | {'builtins.str'}
_SCALARS = _ORDERABLE | {'builtins.bool'}
_KEY_TYPES = {'builtins.int', 'builtins.str'}
_REFLECTED_EQUALITY = _SCALARS | {'builtins.object', 'builtins.bytes'}
_COMPARISONS = {'__eq__', '__ne__', '__lt__', '__le__', '__gt__', '__ge__'}
_ROW_WRITES = {'insert', 'upsert', 'insert_many'}
_GROUP_FIELDS = 'nabedra.group_fields'


def _nullable(value: Type) -> Type:
    return UnionType.make_union([value, NoneType()])


def _non_null(value: Type) -> Type:
    proper = get_proper_type(value)
    if isinstance(proper, UnionType):
        return UnionType.make_union([item for item in proper.items if not isinstance(get_proper_type(item), NoneType)])
    return value


def _is_nullable(value: Type) -> bool:
    value = get_proper_type(value)
    return isinstance(value, UnionType) and any(
        isinstance(get_proper_type(item), NoneType) for item in value.items)


def _name(value: Type) -> str | None:
    value = get_proper_type(value)
    if isinstance(value, LiteralType):
        value = value.fallback
    return value.type.fullname if isinstance(value, Instance) else None


def _literal_string(value: Type) -> str | None:
    value = get_proper_type(value)
    if isinstance(value, Instance) and value.last_known_value is not None:
        value = value.last_known_value
    return value.value if isinstance(value, LiteralType) and isinstance(value.value, str) else None


def _fields(model: Type) -> dict[str, Type] | None:
    model = get_proper_type(model)
    if not isinstance(model, Instance):
        return None
    data = model.type.metadata.get('dataclass')
    if data is None:
        return None
    result = {}
    for attribute in data['attributes']:
        if not attribute.get('is_init_var', False):
            name = attribute['name']
            value = find_member(name, model, model)
            if value is not None:
                result[name] = value
    return result


def _column_type(ctx: AttributeContext | MethodContext, name: str) -> Type:
    owner = get_proper_type(ctx.type)
    if not isinstance(owner, Instance) or not owner.args:
        return ctx.default_attr_type if isinstance(ctx, AttributeContext) else ctx.default_return_type
    default = ctx.default_attr_type if isinstance(ctx, AttributeContext) else ctx.default_return_type
    fields = _fields(owner.args[0])
    if fields is None:
        return default
    if name not in fields:
        ctx.api.fail(f"Unknown Nabedra column {name!r}", ctx.context)
        return default
    declared = get_proper_type(default)
    if not isinstance(declared, Instance) or declared.type.fullname != _NAMED_COLUMN:
        return default
    value = fields[name]
    return declared.copy_modified(args=[
        _non_null(value), LiteralType(name, ctx.api.named_generic_type('builtins.str', [])), value,
    ])


def _column_index(ctx: MethodContext) -> Type:
    if ctx.arg_types[0]:
        name = _literal_string(ctx.arg_types[0][0])
        if name is None and isinstance(ctx.args[0][0], StrExpr):
            name = ctx.args[0][0].value
        if name is not None:
            return _column_type(ctx, name)
    return ctx.default_return_type


def _exact_values(value: Type, scalar: str) -> bool:
    value = get_proper_type(value)
    if isinstance(value, UnionType):
        return all(_exact_values(item, scalar) for item in value.items)
    return isinstance(value, (AnyType, UninhabitedType)) or _name(value) == scalar


def _column_method(ctx: MethodContext, method: str) -> Type:
    owner = get_proper_type(ctx.type)
    if not isinstance(owner, Instance) or not owner.args:
        return ctx.default_return_type
    value = owner.args[0]
    scalar = _name(value)
    if scalar not in _SCALARS:
        return ctx.default_return_type
    if method in _COMPARISONS:
        if scalar == 'builtins.bool' and method not in {'__eq__', '__ne__'}:
            ctx.api.fail("Boolean Nabedra columns support only equality and inequality comparisons", ctx.context)
        elif ctx.arg_types[0] and not _exact_values(ctx.arg_types[0][0], scalar):
            ctx.api.fail(f"Nabedra column requires an exact {scalar.removeprefix('builtins.')} value", ctx.context)
        return ctx.default_return_type
    allowed = _NUMERIC if method in {'sum', 'avg'} else _ORDERABLE
    if scalar not in allowed:
        ctx.api.fail(f"{method}() is incompatible with a {scalar.removeprefix('builtins.')} column", ctx.context)
        return ctx.default_return_type
    if method == 'avg':
        return ctx.default_return_type
    result = get_proper_type(ctx.default_return_type)
    return result.copy_modified(args=[_nullable(value)]) if isinstance(result, Instance) else result


def _reflected_equality(ctx: MethodContext) -> Type:
    # Mypy tries the reflected operator if the column's comparison reports an
    # error. Reject the same mismatch there so object.__eq__ cannot hide it.
    if ctx.arg_types and ctx.arg_types[0]:
        column = get_proper_type(ctx.arg_types[0][0])
        if isinstance(column, Instance) and column.type.fullname == _NAMED_COLUMN:
            scalar = _name(column.args[0])
            if scalar in _SCALARS and not _exact_values(ctx.type, scalar):
                ctx.api.fail(f"Nabedra column requires an exact {scalar.removeprefix('builtins.')} value", ctx.context)
    return ctx.default_return_type


def _row(api: CheckerPluginInterface, fields: dict[str, Type]) -> TypedDictType:
    return TypedDictType(fields, set(fields), set(), api.named_generic_type('typing._TypedDict', []))


def _model_fields(owner: Type) -> dict[str, Type] | None:
    owner = get_proper_type(owner)
    return _fields(owner.args[0]) if isinstance(owner, Instance) and owner.args else None


def _schema_scalar(value: Type) -> str | None:
    value = get_proper_type(_non_null(value))
    return value.type.fullname if isinstance(value, Instance) and value.type.fullname in _SCALARS else None


def _validate_model(ctx: MethodContext) -> Type:
    fields = _model_fields(ctx.default_return_type)
    if fields is None:
        return ctx.default_return_type
    if not fields:
        ctx.api.fail('Nabedra dataclass schemas require at least one column', ctx.context)
    for column, declared in fields.items():
        value = get_proper_type(_non_null(declared))
        if isinstance(value, TypeVarType) or isinstance(value, AnyType) and value.type_of_any != TypeOfAny.explicit:
            continue
        if _schema_scalar(declared) is None:
            ctx.api.fail(f"Unsupported Nabedra annotation for column {column!r}", ctx.context)
    if ctx.args[2]:
        key_expr = ctx.args[2][0]
        key = key_expr.value if isinstance(key_expr, StrExpr) else _literal_string(ctx.arg_types[2][0])
        if key is not None:
            if _IDENTIFIER.fullmatch(key) is None:
                ctx.api.fail(f"Invalid Nabedra primary key name {key!r}", key_expr)
            elif key not in fields:
                ctx.api.fail(f"Unknown Nabedra primary key column {key!r}", key_expr)
            elif _is_nullable(fields[key]):
                ctx.api.fail(f"Nabedra primary key column {key!r} cannot be nullable", key_expr)
            elif (scalar := _schema_scalar(fields[key])) is not None and scalar not in _KEY_TYPES:
                ctx.api.fail(f"Nabedra primary key column {key!r} must be str or int", key_expr)
    return ctx.default_return_type


def _write_signature(ctx: MethodSigContext, *, batch: bool) -> CallableType:
    signature = ctx.default_signature
    fields = _model_fields(ctx.type)
    if fields is None:
        return signature
    # Mypy treats TypedDict as Mapping[str, object]. Keep the existing scalar
    # mapping contract and explicitly accept the compatible dictionary read type.
    row = _row(ctx.api, fields)
    original = get_proper_type(signature.arg_types[0])
    if batch and isinstance(original, Instance):
        argument = original.copy_modified(args=[UnionType.make_union([original.args[0], row])])
    else:
        argument = UnionType.make_union([original, row])
    return signature.copy_modified(arg_types=[argument])


def _update_signature(ctx: MethodSigContext) -> CallableType:
    signature = ctx.default_signature
    if not ctx.args[1] or isinstance(ctx.args[1][0], DictExpr):
        return signature
    values = get_proper_type(signature.arg_types[1])
    row = get_proper_type(ctx.api.get_expression_type(ctx.args[1][0]))
    if (isinstance(row, TypedDictType) and isinstance(values, Instance)
            and all(is_subtype(field, values.args[1]) for field in row.items.values())):
        return signature.copy_modified(arg_types=[signature.arg_types[0], UnionType.make_union([values, row])])
    return signature


def _known_mismatch(value: Type, scalar: str, *, nullable: bool) -> bool:
    value = get_proper_type(value)
    if isinstance(value, UnionType):
        return all(_known_mismatch(item, scalar, nullable=nullable) for item in value.items)
    if isinstance(value, NoneType):
        return not nullable
    if isinstance(value, LiteralType):
        value = value.fallback
    return (isinstance(value, Instance) and value.type.fullname != scalar
            and any(value.type.has_base(kind) for kind in _SCALARS))


def _validate_row_literal(ctx: MethodContext, expr: Expression, fields: dict[str, Type]) -> None:
    if not isinstance(expr, DictExpr):
        return
    items = {}
    for key, value in expr.items:
        if key is None:
            return  # A spread can supply a missing field or replace a value.
        column = key.value if isinstance(key, StrExpr) else _literal_string(ctx.api.get_expression_type(key))
        if column is None:
            return
        items[column] = value
    for column in sorted(fields.keys() - items.keys()):
        if not _is_nullable(fields[column]):
            ctx.api.fail(f"Missing required Nabedra row column {column!r}", expr)
    for column, value in items.items():
        if column not in fields:
            ctx.api.fail(f"Unknown Nabedra row column {column!r}", value)
            continue
        expected = fields[column]
        scalar = _schema_scalar(expected)
        if scalar is not None and _known_mismatch(ctx.api.get_expression_type(value), scalar,
                                                   nullable=_is_nullable(expected)):
            ctx.api.fail(f"Nabedra row column {column!r} requires an exact {scalar.removeprefix('builtins.')} value", value)


def _validate_write(ctx: MethodContext, *, batch: bool) -> Type:
    fields = _model_fields(ctx.type)
    if fields is not None and ctx.args[0]:
        expr = ctx.args[0][0]
        if batch and isinstance(expr, (ListExpr, TupleExpr)):
            for item in expr.items:
                _validate_row_literal(ctx, item, fields)
        elif not batch:
            _validate_row_literal(ctx, expr, fields)
    return ctx.default_return_type


def _table_row(ctx: MethodContext, *, query: bool) -> Type:
    fields = _model_fields(ctx.type)
    if fields is not None:
        row = _row(ctx.api, fields)
        result = get_proper_type(ctx.default_return_type)
        if not query:
            return _nullable(row)
        if isinstance(result, Instance):
            return _query_result(result, row, None)
    return ctx.default_return_type


def _query_result(result: Instance, row: Type, groups: ExtraAttrs | None) -> Instance:
    return Instance(result.type, [row], extra_attrs=groups)


def _shape_query(ctx: MethodContext, *, grouped: bool) -> Type:
    result = get_proper_type(ctx.default_return_type)
    if not isinstance(result, Instance):
        return result
    api = ctx.api
    scalar = UnionType.make_union([api.named_generic_type(kind, []) for kind in sorted(_SCALARS)])
    broad = api.named_generic_type('builtins.dict', [api.named_generic_type('builtins.str', []), _nullable(scalar)])
    # A new projection replaces a previous projection, even for dynamic names.
    fallback = _query_result(result, broad, ExtraAttrs({_GROUP_FIELDS: broad}) if grouped else None)
    fields = {}
    for candidate in ctx.arg_types[0]:
        column = get_proper_type(candidate)
        if not isinstance(column, Instance) or column.type.fullname != _NAMED_COLUMN:
            return fallback
        name = _literal_string(column.args[1])
        if name is None:
            return fallback
        fields[name] = column.args[2]
    if not fields:
        return fallback
    shape = _row(api, fields)
    return _query_result(result, broad if grouped else shape,
                         ExtraAttrs({_GROUP_FIELDS: shape}) if grouped else None)


def _aggregate_query(ctx: MethodContext) -> Type:
    owner = get_proper_type(ctx.type)
    result = get_proper_type(ctx.default_return_type)
    if not isinstance(result, Instance):
        return result
    groups = owner.extra_attrs if isinstance(owner, Instance) else None
    fallback = _query_result(result, result.args[0], groups)
    fields = {}
    if groups is not None:
        row = get_proper_type(groups.attrs.get(_GROUP_FIELDS))
        if isinstance(row, Instance):
            return fallback  # A dynamic group name can add any scalar dictionary key.
        if isinstance(row, TypedDictType):
            fields.update(row.items)
    for name, candidate in zip(ctx.arg_names[0], ctx.arg_types[0]):
        aggregate = get_proper_type(candidate)
        if name is None or not isinstance(aggregate, Instance) or aggregate.type.fullname != _AGGREGATE:
            return fallback
        fields[name] = aggregate.args[0]
    return _query_result(result, _row(ctx.api, fields), groups) if fields else fallback


def _carry_groups(ctx: MethodContext) -> Type:
    owner = get_proper_type(ctx.type)
    result = get_proper_type(ctx.default_return_type)
    if isinstance(owner, Instance) and isinstance(result, Instance):
        return _query_result(result, result.args[0], owner.extra_attrs)
    return result


class _NabedraPlugin(Plugin):
    def get_attribute_hook(self, fullname: str):
        owner, _, name = fullname.rpartition('.')
        if owner == _COLUMNS and not name.startswith('__'):
            return lambda ctx: _column_type(ctx, name)
        return None

    def get_method_signature_hook(self, fullname: str):
        owner, _, name = fullname.rpartition('.')
        if owner == _TABLE and name in _ROW_WRITES:
            return lambda ctx: _write_signature(ctx, batch=name == 'insert_many')
        if fullname == f'{_TABLE}.update':
            return _update_signature
        return None

    def get_method_hook(self, fullname: str):
        owner, _, name = fullname.rpartition('.')
        if fullname == f'{_COLUMNS}.__getitem__':
            return _column_index
        if owner in {_COLUMN, _NAMED_COLUMN} and name in _COMPARISONS | {'sum', 'avg', 'min', 'max'}:
            return lambda ctx: _column_method(ctx, name)
        if owner in _REFLECTED_EQUALITY and name in {'__eq__', '__ne__'}:
            return _reflected_equality
        if fullname == f'{_DATABASE}.create_table':
            return _validate_model
        if owner == _TABLE and name in _ROW_WRITES:
            return lambda ctx: _validate_write(ctx, batch=name == 'insert_many')
        if owner == _TABLE and name in {'get', 'query', 'where'}:
            return lambda ctx: _table_row(ctx, query=name != 'get')
        if fullname in {f'{_QUERY}.select', f'{_QUERY}.group_by', f'{_TABLE}.group_by'}:
            return lambda ctx: _shape_query(ctx, grouped=name == 'group_by')
        if owner == _QUERY and name in {'where', 'order_by', 'limit'}:
            return _carry_groups
        if owner in {_QUERY, _TABLE} and name == 'aggregate':
            return _aggregate_query
        return None


def plugin(version: str) -> type[Plugin]:
    return _NabedraPlugin
