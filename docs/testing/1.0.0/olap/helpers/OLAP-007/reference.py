"""The data sets of OLAP-007 and what their totals are, in Python's own numbers.

`int` has no limit, `fractions.Fraction` holds every float exactly, and `int / int` and `float(Fraction)`
round once to the closest float, halves to even. No database takes part.

A decimal is kept as the whole number without its point: 12.50 with 2 digits after the point is 1250.
"""
import math
import random
import struct
from fractions import Fraction

OVER = 'does not fit'  # What a total that does not fit its type is expected to be.
BOTTOM, TOP = -(2 ** 63), 2 ** 63 - 1
MOST38 = 10 ** 38 - 1
BIGGEST = float.fromhex('0x1.fffffffffffffp+1023')


def f32(value):
    """The float32 closest to a value, as a float. Too large for one gives the largest."""
    try:
        return struct.unpack('f', struct.pack('f', value))[0]
    except OverflowError:
        return math.copysign(3.4028234663852886e38, value)


def bits(value):
    return None if value is None else struct.pack('>d', value).hex()


def distinct_key(value):
    """Which values count as one: every NaN, and both zeros."""
    if isinstance(value, float):
        return 'nan' if math.isnan(value) else value + 0.0
    return value


# --- totals ------------------------------------------------------------------------------------------

def float_parts(values):
    """The exact sum of the finite values, and what the others make of the result."""
    total, nan, up, down = Fraction(0), False, False, False
    for value in values:
        if math.isfinite(value):
            total += Fraction(value)
        elif math.isnan(value):
            nan = True
        elif value > 0:
            up = True
        else:
            down = True
    special = math.nan if nan or up and down else math.inf if up else -math.inf if down else None
    return total, special


def rounded(exact):
    try:
        return float(exact)
    except OverflowError:
        return OVER


def away(numerator, denominator):
    """numerator / denominator as a whole number, a half away from zero."""
    whole, rest = divmod(abs(numerator), denominator)
    whole += 2 * rest >= denominator
    return whole if numerator >= 0 else -whole


def average_type(kind):
    """Digits and scale of the average of decimals: 4 more of each, up to 38."""
    _, digits, scale = kind
    more = min(4, 38 - scale)
    return min(digits + more, 38), scale + more


def finish(kind, total, special, n):
    """`sum` and `avg` of n values whose exact sum is `total` (a Fraction for floats, else an int)."""
    if n == 0:
        return None, None
    if kind[0] == 'float':
        if special is not None:
            return special, special
        return rounded(total), rounded(total / n)
    if kind[0] == 'int':
        return total if BOTTOM <= total <= TOP else OVER, total / n
    digits, scale = average_type(kind)
    average = away(total * 10 ** (scale - kind[2]), n)
    return total if abs(total) <= MOST38 else OVER, average if abs(average) < 10 ** digits else OVER


def totals(kind, values, rows):
    """The totals of one group: `values` are those that are not null, `rows` how many rows it has."""
    n = len(values)
    if kind[0] == 'float':
        total, special = float_parts(values)
    else:
        total, special = sum(values), None
    s, a = finish(kind, total, special, n)
    found = dict(s=s, a=a, c=n, n=rows, d=len({distinct_key(v) for v in values}))
    if kind[0] == 'float' and n:
        found['exact_s'] = special if special is not None else total
        found['exact_a'] = special if special is not None else total / n
    return found


def grouped(kind, rows):
    """{group: totals} of rows (id, g, v), and the totals of all of them."""
    groups = {}
    for _, group, value in rows:
        groups.setdefault(group, []).append(value)
    each = {group: totals(kind, [v for v in values if v is not None], len(values))
            for group, values in groups.items()}
    return each, totals(kind, [v for _, _, v in rows if v is not None], len(rows))


def windows(kind, rows, last):
    """For each row id, the totals over its group in the order of the ids.

    w: sum of the whole group; t: count of the group; r: running sum; l, m, k: sum, avg and count of the
    last `last` rows of the group up to this one.
    """
    groups = {}
    for row, group, value in sorted(rows):
        groups.setdefault(group, []).append((row, value))
    found = {}
    for members in groups.values():
        whole = totals(kind, [v for _, v in members if v is not None], len(members))
        is_float = kind[0] == 'float'
        total, nan, up, down, n = Fraction(0) if is_float else 0, 0, 0, 0, 0

        def step(value, sign):
            nonlocal total, nan, up, down, n
            if value is None:
                return
            n += sign
            if not is_float:
                total += sign * value
            elif math.isfinite(value):
                total += sign * Fraction(value)
            elif math.isnan(value):
                nan += sign
            elif value > 0:
                up += sign
            else:
                down += sign

        def now():
            special = math.nan if nan or up and down else math.inf if up else -math.inf if down else None
            return finish(kind, total, special, n)

        running = []
        for _, value in members:
            step(value, 1)
            running.append(now()[0])
        total, nan, up, down, n = Fraction(0) if is_float else 0, 0, 0, 0, 0
        for index, (row, value) in enumerate(members):
            step(value, 1)
            if index >= last:
                step(members[index - last][1], -1)
            s, a = now()
            found[row] = dict(w=whole['s'], t=whole['c'], r=running[index], l=s, m=a, k=n)
    return found


# --- data sets ---------------------------------------------------------------------------------------

def split(rest, low, high):
    """`rest` as values between low and high."""
    parts = []
    while rest > high or rest < low:
        part = high if rest > 0 else low
        parts.append(part)
        rest -= part
    parts.append(rest)
    return parts


def integers(rng, size, count):
    low, high = -(2 ** (size - 1)), 2 ** (size - 1) - 1
    how = rng.choice(['extremes', 'cancel', 'uniform', 'small'] + (['edge'] * 6 if size == 64 else []))
    if how == 'edge':
        # A sum that lands at or just past an end of int64, after going far past it on the way.
        target = rng.choice([TOP, TOP + 1, BOTTOM, BOTTOM - 1, TOP - 1, 2 ** 64, -(2 ** 64), TOP + 2 ** 62,
                             2 ** 63 + rng.randrange(-3, 3), BOTTOM + rng.randrange(-3, 3), 0, 1])
        values = [rng.choice([low, high, rng.randrange(low, high)]) for _ in range(count)]
        values += split(target - sum(values), low, high) if abs(target - sum(values)) < 2 ** 75 else []
        return how, values
    if how == 'extremes':
        return how, [rng.choice([low, high, high, low, 0, 1, -1]) for _ in range(count)]
    if how == 'cancel':
        values = []
        while len(values) < count:
            value = rng.choice([high, rng.randrange(high // 2, high)])
            values += [value, -value, rng.randrange(-3, 4)]
        return how, values[:count]
    if how == 'small':
        return how, [rng.randrange(-5, 6) for _ in range(count)]
    return how, [rng.randrange(low, high + 1) for _ in range(count)]


def decimals(rng, digits, count):
    most = 10 ** digits - 1
    how = rng.choice(['extremes', 'cancel', 'uniform', 'small'] + (['edge'] * 6 if digits >= 36 else []))
    if how == 'edge':
        # At or just past 38 digits, and on the way past what 128 bits hold (1.7e38).
        target = rng.choice([MOST38, MOST38 + 1, -MOST38, -MOST38 - 1, MOST38 - 1, 2 ** 127, -(2 ** 127) - 1,
                             2 ** 128 + 5, 3 * MOST38, 0, 1])
        values = [rng.choice([most, -most, rng.randrange(-most, most + 1)]) for _ in range(min(count, 40))]
        values += [most] * 3 if rng.random() < 0.5 else [-most] * 3
        rest = target - sum(values)
        return how, values + split(rest, -most, most) if abs(rest) // most < 2000 else values
    if how == 'extremes':
        return how, [rng.choice([most, most, -most, 0, 1, -1]) for _ in range(count)]
    if how == 'cancel':
        values = []
        while len(values) < count:
            value = rng.randrange(most // 2, most + 1)
            values += [value, -value, rng.randrange(-min(most, 3), min(most, 3) + 1)]
        return how, values[:count]
    if how == 'small':
        return how, [rng.randrange(-min(most, 9), min(most, 9) + 1) for _ in range(count)]
    return how, [rng.randrange(-most, most + 1) for _ in range(count)]


def any_float(rng, low=-1074, high=1023):
    exponent = rng.randrange(low, high + 1)
    return rng.choice([1, -1]) * math.ldexp(1 + rng.getrandbits(52) / 2 ** 52, exponent)


FLOAT_KINDS = ['mixed', 'cancel', 'lose', 'huge', 'edge', 'subnormal', 'zeros', 'special', 'money', 'ties', 'wide']


def floats(rng, size, count, how=None):
    how = how or rng.choice(FLOAT_KINDS)
    single = size == 32
    big = 3.4028234663852886e38 if single else BIGGEST
    tiny = 1.401298464324817e-45 if single else 5e-324
    top = 126 if single else 1022
    bottom = -149 if single else -1074
    if how == 'mixed':
        span = rng.choice([8, 60, 200 if not single else 100, top])
        values = [any_float(rng, max(bottom, -span), min(top, span)) for _ in range(count)]
    elif how == 'cancel':
        values = []
        while len(values) < count:
            value = any_float(rng, 40, 100)
            values += [value, -value, rng.uniform(-1, 1)]
        values = values[:count]
    elif how == 'lose':
        start = 2.0 ** (25 if single else 54)
        values = [start] + [1.0] * (count - 2) + [rng.choice([-start, start, 1.0])]
    elif how == 'huge':
        # Sums that are far past the largest float on the way.
        values = []
        while len(values) < count:
            values += [big, big, -big, -big, rng.choice([1.0, tiny, -2.5, 1e-10])]
        values = values[:count]
    elif how == 'edge':
        # At, just below and just above the largest float.
        half = 2.0 ** (103 if single else 970)
        values = rng.choice([[big, half], [big, big], [-big, -big, -big], [big, math.nextafter(half, 0)],
                             [big, big, -big], [big / 2, big / 2, half / 2], [big, -half, half]])
        values = values + [0.0] * rng.randrange(0, max(1, count // 4))
    elif how == 'subnormal':
        values = [rng.choice([1, -1]) * tiny * rng.randrange(0, 2000) for _ in range(count)]
    elif how == 'zeros':
        values = [rng.choice([0.0, -0.0, -0.0, tiny, -tiny, 1.0, -1.0]) for _ in range(count)]
        if rng.random() < 0.3:
            values = [-0.0] * count
    elif how == 'special':
        odd = rng.choice([[math.nan], [math.inf], [-math.inf], [math.inf, -math.inf], [math.nan, math.inf]])
        values = [any_float(rng, -20, 20) for _ in range(count)]
        for _ in range(rng.randrange(1, 4)):
            values[rng.randrange(count)] = rng.choice(odd)
    elif how == 'money':
        values = [rng.randrange(-10 ** 9, 10 ** 9) / 100 for _ in range(count)]
    elif how == 'ties':
        unit = 2.0 ** (-24 if single else -53)
        values = [rng.choice([1.0, unit, -unit, unit * unit, unit / 2, 3 * unit, -1.0, 2.0]) for _ in range(count)]
    else:  # wide: exponents too far apart for 128 bits, so the sum needs more
        edge = 120 if single else 1000
        values = [rng.choice([2.0 ** edge, -2.0 ** edge, 2.0 ** -edge, -2.0 ** -(edge - 3), 1.0, 3.5])
                  * rng.choice([1, 1, 1.5]) for _ in range(count)]
    if single:
        values = [v if not math.isfinite(v) else f32(v) for v in values]
    return how, values


def size_of_set(rng):
    at = rng.random()
    if at < 0.08:
        return rng.randrange(1, 9)
    if at < 0.62:
        return rng.randrange(40, 300)
    if at < 0.96:
        return rng.randrange(300, 2500)
    return rng.randrange(2500, 20000)


# 1,000 data sets: what each one is for, and how many there are.
PLAN = [('int', 8, 40), ('int', 16, 40), ('int', 32, 50), ('int', 64, 130), ('dec', 0, 300), ('float', 64, 260),
        ('float', 32, 110), ('nulls', 0, 70)]


def plan():
    kinds = []
    for family, size, count in PLAN:
        kinds += [(family, size)] * count
    return kinds


def data_set(seed, index):
    """Data set `index` of 0 to 999: its type, its rows (id, group or None, value or None) and what it is for."""
    family, size = plan()[index]
    rng = random.Random(f'{seed}:{index}')
    count = size_of_set(rng)
    empties = family == 'nulls'
    if empties:
        family, size = rng.choice([('int', 64), ('int', 8), ('dec', 0), ('float', 64), ('float', 32)])
        count = rng.choice([0, 1, 2, 7, 40, 200, 900])
    if family == 'dec':
        digits = rng.choice([1, 2, 9, 10, 18, 19, 20, 28, 34, 35, 36, 37, 38, 38, 38, 38])
        scale = rng.choice([0, digits, min(digits, 2), rng.randrange(digits + 1)])
        kind = ('dec', digits, scale)
        how, values = decimals(rng, digits, max(count, 1))
    else:
        kind = (family, size)
        how, values = (integers(rng, size, max(count, 1)) if family == 'int'
                       else floats(rng, size, max(count, 2), None if index % 3 else FLOAT_KINDS[index % 11]))
    if empties and count == 0:
        values = []
    values = list(values)
    rng.shuffle(values)
    # One large group, so that the hard sums also happen inside a group, and a few others.
    groups = rng.choice([1, 2, 5, 20])
    rows = []
    for value in values:
        group = 0 if rng.random() < 0.7 else rng.choice([*range(groups), None])
        if rng.random() < 0.06:
            value = None
        rows.append((group, value))
    if empties and count:
        what = rng.choice(['all null values', 'groups with only nulls', 'all null groups'])
        if what == 'all null values':
            rows = [(group, None) for group, _ in rows]
        elif what == 'groups with only nulls':
            rows += [(100 + i % 3, None) for i in range(rng.randrange(1, 12))]
        else:
            rows = [(None, value) for _, value in rows]
        how = what
    elif empties:
        how = 'empty table'
    # The ids are keys, and a table keeps its rows in their order: shuffled ids give every file some of each.
    ids = rng.sample(range(10 * len(rows) + 1), len(rows))
    return dict(index=index, kind=kind, how=how, rows=[(row, group, value) for row, (group, value) in zip(ids, rows)])


def again(seed, found):
    """The same rows under other ids, in another order: another layout of the same data."""
    rng = random.Random(f'{seed}:{found["index"]}:again')
    rows = found['rows']
    ids = rng.sample(range(10 * len(rows) + 1), len(rows))
    rows = [(row, group, value) for row, (_, group, value) in zip(ids, rows)]
    rng.shuffle(rows)
    return rows


def name_of(kind):
    if kind[0] == 'dec':
        return f'decimal({kind[1]},{kind[2]})'
    return ('int' if kind[0] == 'int' else 'float') + str(kind[1])
