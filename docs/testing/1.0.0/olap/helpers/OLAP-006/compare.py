"""When two answers are the same: integers and decimals equal, floats within 1 part in 10^12."""
from __future__ import annotations

import math
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction

TOLERANCE = 1e-12


def plain(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    if isinstance(value, list):
        return tuple(plain(v) for v in value)
    if isinstance(value, tuple):
        return tuple(plain(v) for v in value)
    if isinstance(value, dict):
        return tuple((k, plain(v)) for k, v in value.items())
    return value


def kind_of(value):
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float, Decimal)):
        return "number"
    return type(value).__name__


def same(a, b, loose=True):
    """Whether two values are the same. Without loose, floats are equal only as they are."""
    if a is None or b is None:
        return a is None and b is None
    ka, kb = kind_of(a), kind_of(b)
    if ka != kb:
        return False
    if ka == "number":
        if isinstance(a, float) or isinstance(b, float):
            x, y = float(a), float(b)
            if x != x or y != y:
                return x != x and y != y
            if x == y:
                return True
            if not loose or math.isinf(x) or math.isinf(y):
                return False
            return abs(x - y) <= TOLERANCE * max(abs(x), abs(y))
        return a == b
    if ka == "tuple":
        return len(a) == len(b) and all(same(x, y, loose) for x, y in zip(a, b))
    return a == b


def order(value):
    """A key that puts values that are the same next to each other."""
    if value is None:
        return (0, "")
    if isinstance(value, bool):
        return (1, str(value))
    if isinstance(value, (int, Decimal)):
        return (2, f"{float(value):.9e}", str(Decimal(value).normalize()) if value else "0")
    if isinstance(value, float):
        if value != value:
            return (2, "nan", "")
        return (2, f"{value + 0.0:.9e}", "")
    if isinstance(value, tuple):
        return (3, tuple(order(v) for v in value))
    return (4, repr(value))


def exact_order(value):
    """The order of the values of a list: floats by all their digits, so that close ones don't swap."""
    if isinstance(value, float) and value == value:
        return (2, "", value)
    if isinstance(value, tuple):
        return (3, tuple(exact_order(v) for v in value))
    return order(value)


def row_order(row):
    return tuple(order(v) for v in row)


def a_float(text):
    """A float that was written as text, however it was written."""
    if text is None or text.strip().lower() in ("null", "none"):
        return None
    try:
        return float(text)
    except ValueError:
        return text


def loosened(value, flags):
    if "floattext" in flags and isinstance(value, str):
        if value.startswith("["):
            return tuple(a_float(v) for v in value[1:-1].split(", ") if v)
        return a_float(value)
    if "unordered" in flags and isinstance(value, tuple):
        return tuple(sorted(value, key=exact_order))
    return value


def shaped(answer, flags):
    """The rows of an answer in the form that is compared. flags is one set for each column."""
    rows = [tuple(plain(v) for v in row) for row in answer.rows]
    if any(flags):
        rows = [tuple(loosened(v, f) for v, f in zip(row, flags)) for row in rows]
    return rows


def difference(ours, theirs, ordered, loose=True):
    """None when two lists of rows are the same, or what differs: (kind, columns, our rows, their rows)."""
    if len(ours) != len(theirs):
        a, b = sorted(ours, key=row_order), sorted(theirs, key=row_order)
        only_a, only_b = unmatched(a, b, loose)
        return "rows", [], only_a[:5], only_b[:5]
    if ours and len(ours[0]) != len(theirs[0]):
        return "columns", [], ours[:2], theirs[:2]
    a, b = (ours, theirs) if ordered else (sorted(ours, key=row_order), sorted(theirs, key=row_order))
    wrong = [(x, y) for x, y in zip(a, b) if not all(same(p, q, loose) for p, q in zip(x, y))]
    if not wrong:
        return None
    if not ordered:
        only_a, only_b = unmatched(a, b, loose)
        if not only_a:
            return None
        wrong = list(zip(only_a, only_b))
    columns = sorted({at for x, y in wrong[:200] for at, (p, q) in enumerate(zip(x, y)) if not same(p, q, loose)})
    if ordered and sorted(a, key=row_order) != a and difference(a, b, False, loose) is None:
        return "order", columns, [x for x, _ in wrong[:5]], [y for _, y in wrong[:5]]
    return "values", columns, [x for x, _ in wrong[:5]], [y for _, y in wrong[:5]]


def unmatched(a, b, loose):
    """The rows of each side that the other has not, for two sorted lists."""
    left, right = [], []
    i = j = 0
    while i < len(a) and j < len(b):
        if all(same(p, q, loose) for p, q in zip(a[i], b[j])):
            i, j = i + 1, j + 1
        elif row_order(a[i]) <= row_order(b[j]):
            left.append(a[i])
            i += 1
        else:
            right.append(b[j])
            j += 1
    left += a[i:]
    right += b[j:]
    # Floats that differ in the last places may sort apart.
    if left and right and len(left) * len(right) <= 250_000:
        rest = list(right)
        still = []
        for row in left:
            found = next((at for at, other in enumerate(rest) if all(same(p, q, loose) for p, q in zip(row, other))), None)
            if found is None:
                still.append(row)
            else:
                rest.pop(found)
        left, right = still, rest
    return left, right


def exactly(how, values, ours):
    """Whether ours is the float total of values worked out without rounding on the way."""
    if values is None:
        return ours is None
    listed = [v for v in values if v is not None and (not isinstance(v, (tuple, list)) or None not in v)]
    if how in ("sum", "avg"):
        if not listed:
            return ours is None
        numbers = [float(v) for v in listed]
        if any(v != v for v in numbers) or (math.inf in numbers and -math.inf in numbers):
            expected = math.nan
        elif math.inf in numbers or -math.inf in numbers:
            expected = math.inf if math.inf in numbers else -math.inf
        else:
            total = sum(map(Fraction, numbers))
            if how == "avg":
                total /= len(numbers)
            expected = to_float(total)
        return same(ours, expected)
    if how in ("stddev", "variance"):
        if len(listed) < 2:
            return ours is None
        numbers = [float(v) for v in listed]
        if not all(map(math.isfinite, numbers)):
            return ours is not None and ours != ours
        exact = [Fraction(v) for v in numbers]
        mean = sum(exact) / len(exact)
        variance = sum((v - mean) ** 2 for v in exact) / (len(exact) - 1)
        expected = root(variance) if how == "stddev" else to_float(variance)
        return same(ours, expected)
    if how == "correlation":
        pairs = [(dict_get(v, 0), dict_get(v, 1)) for v in listed]
        pairs = [(float(a), float(b)) for a, b in pairs if a is not None and b is not None]
        if len(pairs) < 2:
            return ours is None
        if not all(math.isfinite(x) and math.isfinite(y) for x, y in pairs):
            return ours is not None and ours != ours
        xs, ys = [Fraction(x) for x, _ in pairs], [Fraction(y) for _, y in pairs]
        mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
        top = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
        bottom = sum((x - mx) ** 2 for x in xs) * sum((y - my) ** 2 for y in ys)
        if not bottom:
            return ours is None or ours != ours
        expected = math.copysign(math.sqrt(to_float(top * top / bottom)), 1 if top >= 0 else -1)
        return same(ours, expected)
    raise AssertionError(how)


def dict_get(value, at):
    """A pair that DuckDB gave as a record."""
    if isinstance(value, dict):
        return list(value.values())[at]
    if isinstance(value, tuple) and value and isinstance(value[0], tuple):
        return value[at][1]
    return value[at]


def root(fraction):
    """The square root of a fraction as a float, also when the fraction itself is too large for one."""
    half = (fraction.numerator.bit_length() - fraction.denominator.bit_length()) // 2 if fraction else 0
    small = math.sqrt(float(fraction / Fraction(4) ** half))
    try:
        return math.ldexp(small, half)
    except OverflowError:
        return math.inf


def to_float(fraction):
    try:
        return float(fraction)
    except OverflowError:
        return math.inf if fraction > 0 else -math.inf


def near(ours, exact, values, part, error):
    """Whether an approximate total is within its error: of the exact value, or of the rank that was asked."""
    if ours is None or exact is None:
        return ours is None and exact is None
    x, y = float(ours), float(exact)
    if x != x or y != y:
        return x != x and y != y
    if x == y or abs(x - y) <= error * abs(y):
        return True
    if values is None:
        return False
    listed = sorted(float(v) for v in values if v is not None and float(v) == float(v))
    if not listed:
        return False
    low = sum(v < x for v in listed) / len(listed)
    high = sum(v <= x for v in listed) / len(listed)
    return low - error - 1 / len(listed) <= part <= high + error + 1 / len(listed)


def shown(value):
    if isinstance(value, datetime):
        return f"datetime({value.isoformat()})"
    if isinstance(value, date):
        return value.isoformat()
    return repr(value)


def show_rows(rows, limit=5):
    return "[" + ", ".join("(" + ", ".join(shown(v) for v in row) + ")" for row in rows[:limit]) + "]"
