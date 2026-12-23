"""Names of tables, columns, nodes and databases."""
from __future__ import annotations

import re

from .errors import ValidationError

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")


def validate_identifier(value: object) -> str:
    if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
        raise ValidationError("Identifier must match [A-Za-z_][A-Za-z0-9_]{0,63}")
    return value
