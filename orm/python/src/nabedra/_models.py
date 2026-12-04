"""Use dataclass fields as ordinary Nabedra columns and wire rows."""
from dataclasses import fields, is_dataclass
from types import UnionType
from typing import Union, get_args, get_origin, get_type_hints

from .errors import ValidationError
from .validation import Schema


def _dataclass_schema(model: type) -> tuple[Schema, frozenset[str]]:
    if not is_dataclass(model):
        raise ValidationError("Schema must be a mapping or a dataclass type")
    try:
        annotations = get_type_hints(model, include_extras=True)
    except (AttributeError, NameError, TypeError, SyntaxError) as error:
        raise ValidationError(f"Cannot resolve annotations for dataclass {model.__name__!r}") from error
    schema = {}
    nullable = set()
    for field in fields(model):
        annotation = annotations[field.name]
        if get_origin(annotation) in (Union, UnionType):
            args = get_args(annotation)
            if len(args) == 2 and type(None) in args:
                annotation = next(kind for kind in args if kind is not type(None))
                nullable.add(field.name)
        schema[field.name] = annotation
    return schema, frozenset(nullable)


def _dataclass_row(model: type, row: object) -> dict[str, object]:
    if not isinstance(row, model) or not is_dataclass(row):
        raise ValidationError(f"Row must be a mapping or an instance of {model.__name__!r}")
    try:
        return {field.name: getattr(row, field.name) for field in fields(model)}
    except AttributeError as error:
        raise ValidationError("Dataclass row is missing a field value") from error
