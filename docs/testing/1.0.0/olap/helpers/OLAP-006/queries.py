"""A query as a list of steps over one set of data, written with the ORM and as SQL for both references.

A step only knows the names of the columns that it reads, so a list of steps with one step or one column
less is a query too, or is refused by apply(). That is what makes a failing case shrink.
"""
from __future__ import annotations

import copy
import itertools
import random

from data import BOOL, DIM, FACT, I64, LOOK, TAME, TEXT, T
from expr import E, NUM, ORDERED, SCALAR, SCALARS, Gen, Pick, Slot, bound_of, column, lit, widest
from totals import RANKS, TIES, TOTALS, make, over, rank

JOINS = ("inner", "left", "right", "full", "semi", "anti")
STEPS = ("where", "select", "with_columns", "group", *(f"join_{how}" for how in JOINS), "order_by", "limit",
         "distinct", "union", "explode", "over")
FUNCTIONS = (*SCALARS, *TOTALS, *RANKS)
OPS = (*STEPS, *FUNCTIONS)
TYPES = ("int64", "int32", "int16", "int8", "float64", "float32", "dec", "text", "bool", "date", "ts", "bytes",
         "list", "rec")
TABLES = {"fact": FACT, "dim": DIM, "look": LOOK}
# Above this many rows of facts, an answer with a row for each is cut to the first ones of a total order.
MANY = 3_000
DUCK_JOIN = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL OUTER JOIN",
             "semi": "SEMI JOIN", "anti": "ANTI JOIN"}
SPARK_JOIN = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL OUTER JOIN",
              "semi": "LEFT SEMI JOIN", "anti": "LEFT ANTI JOIN"}


class Refused(Exception):
    """The steps don't make a query."""


def slots_of(table):
    out = []
    for c in TABLES[table]:
        bound = c.bound
        if c.t.kind in ("date", "ts"):
            bound = "tame" if c.name in TAME else None
        out.append(Slot(c.name, c.t, None, bound))
    return out


def quoted(name, dialect):
    return f'"{name}"' if dialect == 1 else f"`{name}`"


def ref(name):
    return f"col.{name}"


class State:
    """The query after some steps: its columns, what makes a row unique, and its three texts."""

    def __init__(self, rows):
        self.slots, self.key, self.rows = [], None, rows
        self.orm = ""
        self.sql = ([], [])  # the common table expressions of DuckDB and of PySpark
        self.listed = []     # those of DuckDB with a float total as the list of its values
        self.floats = {}     # column -> how its exact value is worked out
        self.order = None    # the ORDER BY of the answer, for DuckDB and PySpark
        self.ops, self.types = set(), set()
        self.used = set()    # names of tables in the text

    def copy(self):
        made = copy.copy(self)
        made.slots = list(self.slots)
        made.sql = (list(self.sql[0]), list(self.sql[1]))
        made.listed = list(self.listed)
        made.floats, made.ops, made.types, made.used = (dict(self.floats), set(self.ops), set(self.types),
                                                        set(self.used))
        return made

    def names(self):
        return [slot.name for slot in self.slots]

    def slot(self, name):
        for slot in self.slots:
            if slot.name == name:
                return slot
        raise Refused(f"no column {name}")

    def check(self, e, slots=None):
        """Every column that e reads is there, with the type that e was written for."""
        have = {slot.name: slot.t for slot in (self.slots if slots is None else slots)}
        for node in e.walk():
            if node.op == "col":
                name = node.write[1]([]).strip('"')
                if have.get(name) != node.t:
                    raise Refused(f"column {name}")
        self.ops |= e.ops()
        self.types |= e.types()
        if " OVER (" in e.duck:
            self.ops.add("over")

    def cte(self, duck, spark, listed=None):
        """A step of the SQL. {prev} is the step before."""
        n = len(self.sql[0])
        prev = f"s{n - 1}"
        self.sql[0].append(duck.replace("{prev}", prev))
        self.sql[1].append(spark.replace("{prev}", prev))
        self.listed.append((listed or duck).replace("{prev}", prev))

    def statement(self, dialect, ctes=None):
        ctes = self.sql[dialect - 1] if ctes is None else ctes
        said = ", ".join(f"s{at} AS ({text})" for at, text in enumerate(ctes))
        columns = ", ".join(quoted(slot.name, dialect) for slot in self.slots)
        text = f"WITH {said} SELECT {columns} FROM s{len(ctes) - 1}"
        if self.order:
            text += " ORDER BY " + self.order[dialect - 1]
        return text

    def listed_statement(self):
        return self.statement(1, self.listed)

    @property
    def ordered(self):
        return self.order is not None

    def all_columns(self, dialect):
        return ", ".join(quoted(slot.name, dialect) for slot in self.slots)


class Source:
    def __init__(self, read=False):
        self.read = read

    def apply(self, state):
        state.slots = slots_of("fact")
        state.key = ["id"]
        state.orm = 'db.read(FILES["fact"], Fact)' if self.read else "db.table(Fact)"
        state.types |= {slot.t.name for slot in state.slots if slot.name in ("id",)}
        for dialect in (1, 2):
            columns = ", ".join(quoted(c.name, dialect) for c in FACT)
            state.sql[dialect - 1].append(f"SELECT {columns} FROM fact")
        state.listed.append(state.sql[0][0])


class Where:
    def __init__(self, conditions):
        self.conditions = list(conditions)

    def apply(self, state):
        if not self.conditions:
            raise Refused("no condition")
        for e in self.conditions:
            state.check(e)
        state.ops.add("where")
        state.orm += f".where({', '.join(e.orm for e in self.conditions)})"
        duck = "SELECT * FROM {prev} WHERE TRUE AND " + " AND ".join(f"({e.duck})" for e in self.conditions)
        spark = "SELECT * FROM {prev} WHERE TRUE AND " + " AND ".join(f"({e.spark})" for e in self.conditions)
        state.cte(duck, spark)


def listed_text(e):
    """e as the list of the values that its float total adds, or None."""
    if e.exact is None:
        return None
    _, write, kids = e.exact
    return write([kid.duck for kid in kids])


class Project:
    """select(), with_columns(), and a select() with totals."""

    def __init__(self, items, mode):
        self.items, self.mode = list(items), mode

    def apply(self, state):
        if not self.items:
            raise Refused("no column")
        mode = self.mode
        names = [name for name, _ in self.items]
        if len(set(names)) != len(names):
            raise Refused("two columns of one name")
        for _, e in self.items:
            state.check(e)
        state.ops.add(mode)
        before = {slot.name: slot for slot in state.slots}
        plain = {name for name, e in self.items if e.op == "col" and e.write[0]([]) == ref(name)}
        if mode == "with_columns":
            state.orm += f".with_columns({', '.join(f'{name}={e.orm}' for name, e in self.items)})"
            new = dict(self.items)
            out = [(s.name, new.pop(s.name, None) or s.expr()) for s in state.slots] + list(new.items())
            replaced = {name for name, _ in self.items if name in before}
            plain = {s.name for s in state.slots} - replaced
        else:
            said = [e.orm if name in plain and e.orm == ref(name) else f"{name}={e.orm}" for name, e in self.items]
            # Python takes what has a name after what has none, and the answer keeps that order.
            out = [item for item in self.items if item[0] in plain] + \
                  [item for item in self.items if item[0] not in plain]
            said = [s for (n, _), s in zip(self.items, said) if n in plain] + \
                   [s for (n, _), s in zip(self.items, said) if n not in plain]
            state.orm += f".select({', '.join(said)})"
        slots = []
        floats = {}
        for name, e in out:
            if name in plain and name in before:
                old = before[name]
                slots.append(old)
                if name in state.floats:
                    floats[name] = state.floats[name]
                continue
            if e.op == "col":
                source = e.write[1]([]).strip('"')
                if source in state.floats:
                    floats[name] = state.floats[source]
            elif e.exact is not None:
                floats[name] = e.exact[0]
            flags = e.flags if e.op != "col" else before[e.write[1]([]).strip('"')].flags
            slots.append(Slot(name, e.t, None, e.bound, flags))
        grouped = mode == "group"
        keys = [name for name, e in self.items if not is_total(e)] if grouped else []
        if grouped:
            state.key = keys
            if not keys:
                state.rows = 1
        elif state.key is not None:
            kept = {name for name in plain if name in before}
            renamed = {e.write[1]([]).strip('"'): name for name, e in out if e.op == "col"}
            if mode == "with_columns":
                if not set(state.key) <= kept:
                    state.key = None
            elif all(k in renamed or k in kept for k in state.key):
                state.key = [k if k in kept else renamed[k] for k in state.key]
            else:
                state.key = None
        texts = ([], [], [])
        for name, e in out:
            for dialect, at in ((1, 0), (2, 1)):
                said = quoted(name, dialect)
                text = said if name in plain and name in before else f"{e.text(dialect)} AS {said}"
                texts[at].append(text)
            listed = None if name in plain and name in before else listed_text(e)
            texts[2].append(f'{listed} AS "{name}"' if listed else texts[0][-1])
        tail = ["", ""]
        if grouped and keys:
            places = ", ".join(str(at + 1) for at, (name, _) in enumerate(out) if name in keys)
            tail = [f" GROUP BY {places}"] * 2
        state.cte("SELECT " + ", ".join(texts[0]) + " FROM {prev}" + tail[0],
                  "SELECT " + ", ".join(texts[1]) + " FROM {prev}" + tail[1],
                  "SELECT " + ", ".join(texts[2]) + " FROM {prev}" + tail[0])
        state.slots, state.floats = slots, floats


def is_total(e):
    """Whether e adds rows up: it has a total that is not over a window."""
    if e.op in TOTALS:
        return " OVER (" not in e.duck
    return any(is_total(kid) for kid in e.kids)


class Join:
    """A join with another table: dim, look, or the facts again."""

    def __init__(self, how, side, on, conditions=(), items=None, alias=False):
        self.how, self.side, self.on = how, side, on  # on: a condition, or "k"
        self.conditions, self.items, self.alias = list(conditions), items, alias

    def apply(self, state):
        how, side = self.how, self.side
        state.ops.add(f"join_{how}")
        own = slots_of(side if side != "self" else "fact")
        model = {"dim": "Dim", "look": "Look", "self": "Fact"}[side]
        if self.alias and side == "self":
            orm = "db.table(Fact.alias())"
        else:
            orm = f"db.table({model})"
        table = "fact" if side == "self" else side
        filters = ["", ""]
        if self.conditions:
            for e in self.conditions:
                state.check(e, own)
            state.ops.add("where")
            orm += f".where({', '.join(e.orm for e in self.conditions)})"
            filters = [" WHERE TRUE AND " + " AND ".join(f"({e.text(d)})" for e in self.conditions) for d in (1, 2)]
        right = own
        lists = [", ".join(quoted(s.name, d) for s in own) for d in (1, 2)]
        if self.items:
            for _, e in self.items:
                state.check(e, own)
            state.ops.add("select")
            orm += f".select({', '.join(f'{name}={e.orm}' for name, e in self.items)})"
            right = [Slot(name, e.t, None, e.bound) for name, e in self.items]
            lists = [", ".join(f"{e.text(d)} AS {quoted(name, d)}" for name, e in self.items) for d in (1, 2)]
        inner = [f"(SELECT {lists[d]} FROM {table}{filters[d]})" for d in (0, 1)]
        few = how in ("semi", "anti")
        have = state.names()
        others = [s.name for s in right]
        if isinstance(self.on, str):
            name = self.on
            left = state.slot(name)
            if name not in others or left.t.kind != "int" or left.flags:
                raise Refused("on=")
            if not few and set(have) & set(others) - {name}:
                raise Refused("two columns of one name")
            state.orm += f".join({orm}, on={name!r}, how={how!r})"
            out = [] if few else [s for s in right if s.name != name]
            texts = []
            for d, joins, on_right in ((1, DUCK_JOIN, inner[0]), (2, SPARK_JOIN, inner[1])):
                q = quoted(name, d)
                picked = []
                for n in have:
                    mine = f"l.{quoted(n, d)}"
                    if n == name and how == "right":
                        mine = f"r.{q} AS {q}"
                    elif n == name and how == "full":
                        mine = f"coalesce(l.{q}, r.{q}) AS {q}"
                    picked.append(mine)
                picked += [f"r.{quoted(s.name, d)}" for s in out]
                texts.append(f"SELECT {', '.join(picked)} FROM {{prev}} l {joins[how]} {on_right} r "
                             f"ON l.{q} = r.{q}")
            added = [name]
        else:
            if set(have) & set(others):
                raise Refused("two columns of one name")
            state.check(self.on, [*state.slots, *right])
            state.orm += f".join({orm}, on={self.on.orm}, how={how!r})"
            out = [] if few else right
            texts = []
            for d, joins, on_right in ((1, DUCK_JOIN, inner[0]), (2, SPARK_JOIN, inner[1])):
                columns = ", ".join(quoted(n, d) for n in [*have, *(s.name for s in out)])
                texts.append(f"SELECT {columns} FROM {{prev}} {joins[how]} {on_right} r ON {self.on.text(d)}")
            added = None
        if state.floats:
            raise Refused("a join after a float total")
        state.cte(texts[0], texts[1])
        state.slots = [*state.slots, *out]
        state.types |= {s.t.name for s in out}
        if not few:
            state.rows = state.rows + 100 if side != "self" else state.rows * 2
            unique = unique_right(self.on, side, self.items)
            if state.key is not None:
                extra = []
                if side == "self":
                    extra = [unique] if unique else None
                    if how in ("inner", "left") and unique:
                        extra = []
                elif side == "dim":
                    did = added_name(self.items, "did")
                    extra = [] if unique and how in ("inner", "left") else [did] if did in others else None
                else:
                    extra = [] if how in ("inner", "left") else added
                state.key = None if extra is None else state.key + [k for k in extra if k not in state.key]


def added_name(items, column_name):
    """What a column of the other table is called after its select()."""
    for name, e in items or ():
        if e.op == "col" and e.write[1]([]).strip('"') == column_name:
            return name
    return None if items else column_name


def unique_right(on, side, items):
    """The column of the other side that has each value once and is matched by =, if there is one."""
    if isinstance(on, str) or on.op != "eq":
        return None
    name = added_name(items, "did" if side == "dim" else "id")
    for kid in on.kids:
        if kid.op == "col" and kid.write[1]([]).strip('"') == name:
            return name
    return None


class Union:
    """The rows of the query, then rows of the facts in the same columns."""

    def __init__(self, conditions, items):
        self.conditions, self.items = list(conditions), list(items)

    def apply(self, state):
        own = slots_of("fact")
        state.ops.add("union")
        if len(self.items) != len(state.slots) or state.floats:
            raise Refused("union of other columns")
        orm = "db.table(Fact)"
        filters = ["", ""]
        if self.conditions:
            for e in self.conditions:
                state.check(e, own)
            state.ops.add("where")
            orm += f".where({', '.join(e.orm for e in self.conditions)})"
            filters = [" WHERE TRUE AND " + " AND ".join(f"({e.text(d)})" for e in self.conditions) for d in (1, 2)]
        slots = []
        for mine, (name, e) in zip(state.slots, self.items, strict=True):
            state.check(e, own)
            a, b = mine.t, e.t
            if a.kind != b.kind and not {a.kind, b.kind} <= {"int", "float"} and not {a.kind, b.kind} <= {"int", "dec"}:
                raise Refused("union of other types")
            if a.kind == "list" and a != b:
                raise Refused("union of other lists")
            bound = None
            if a.kind in ("int", "dec") and b.kind in ("int", "dec"):
                bound = max(bound_of(mine.expr()), bound_of(e))
            elif a.kind in ("date", "ts"):
                bound = "tame" if mine.bound == "tame" and e.bound == "tame" else None
            slots.append(Slot(mine.name, widest(a, b), None, bound, mine.flags | e.flags))
        state.ops.add("select")
        orm += f".select({', '.join(f'{name}={e.orm}' for name, e in self.items)})"
        state.orm += f".union({orm})"
        texts = [f"SELECT * FROM {{prev}} UNION ALL SELECT "
                 f"{', '.join(f'{e.text(d)} AS {quoted(name, d)}' for name, e in self.items)} FROM fact{filters[d - 1]}"
                 for d in (1, 2)]
        state.cte(texts[0], texts[1])
        state.slots, state.key, state.rows = slots, None, state.rows * 2
        state.types |= {s.t.name for s in slots}


class Explode:
    def __init__(self, name):
        self.name = name

    def apply(self, state):
        slot = state.slot(self.name)
        if slot.t.kind != "list" or state.floats:
            raise Refused("explode")
        state.ops.add("explode")
        state.types |= {"list", slot.t.item.name}
        state.orm += f".explode({ref(self.name)})"
        texts = []
        for d, spread in ((1, "unnest"), (2, "explode")):
            columns = [f"{spread}({quoted(n, d)}) AS {quoted(n, d)}" if n == self.name else quoted(n, d)
                       for n in state.names()]
            texts.append(f"SELECT {', '.join(columns)} FROM {{prev}}")
        state.cte(*texts)
        item = slot.t.item
        state.slots = [Slot(s.name, item, None, 20 if item.kind == "int" else None) if s.name == self.name else s
                       for s in state.slots]
        state.key, state.rows = None, state.rows * 3


class Distinct:
    def apply(self, state):
        if any(s.flags for s in state.slots):
            raise Refused("distinct of values that are compared loosely")
        state.ops.add("distinct")
        state.orm += ".distinct()"
        state.cte("SELECT DISTINCT * FROM {prev}", "SELECT DISTINCT * FROM {prev}")
        state.key = state.names()


class Sort:
    """order_by(), with limit() after it or not. Without a limit, keys may leave rows equal."""

    def __init__(self, keys, rows=None, skip=0, per=()):
        self.keys, self.rows, self.skip, self.per = list(keys), rows, skip, list(per)

    def apply(self, state):
        if not self.keys:
            raise Refused("no key")
        for e, _, _ in self.keys:
            state.check(e)
            if e.flags:
                raise Refused("a key that is compared loosely")
        for e in self.per:
            state.check(e)
        said = []
        for e, desc, first in self.keys:
            text = e.orm
            if desc:
                text += ".desc(nulls_first=True)" if first else ".desc()"
            elif first:
                text += ".asc(nulls_first=True)"
            said.append(text)
        state.ops.add("order_by")
        state.orm += f".order_by({', '.join(said)})"
        orders = [", ".join(f"{e.text(d)} {'DESC' if desc else 'ASC'} NULLS {'FIRST' if first else 'LAST'}"
                            for e, desc, first in self.keys) for d in (1, 2)]
        # The keys leave no two rows equal, or all of those that they leave equal are the same.
        sorted_by = {e.write[1]([]).strip('"') for e, _, _ in self.keys if e.op == "col"}
        certain = state.key is not None and set(state.key) <= sorted_by or sorted_by >= set(state.names())
        if self.rows is None:
            state.cte("SELECT * FROM {prev}", "SELECT * FROM {prev}")
            state.order = orders if certain else None
            return
        if not certain:
            raise Refused("a limit of rows that may be any")
        state.ops.add("limit")
        more = [f"skip={self.skip}"] if self.skip else []
        if self.per:
            per = self.per[0].orm if len(self.per) == 1 else "[" + ", ".join(e.orm for e in self.per) + "]"
            more.append(f"per={per}")
            state.orm += f".limit({', '.join([str(self.rows), *more])})"
            texts = []
            for d in (1, 2):
                columns = state.all_columns(d)
                by = ", ".join(e.text(d) for e in self.per)
                texts.append(f"SELECT {columns} FROM (SELECT *, row_number() OVER (PARTITION BY {by} ORDER BY "
                             f"{orders[d - 1]}) AS rn__ FROM {{prev}}) t WHERE rn__ > {self.skip} AND "
                             f"rn__ <= {self.skip + self.rows}")
            state.cte(*texts)
            return
        state.orm += f".limit({', '.join([str(self.rows), *more])})"
        offset = f" OFFSET {self.skip}" if self.skip else ""
        state.cte(f"SELECT * FROM {{prev}} ORDER BY {orders[0]} LIMIT {self.rows}{offset}",
                  f"SELECT * FROM {{prev}} ORDER BY {orders[1]} LIMIT {self.rows}{offset}")
        state.order = orders
        state.rows = min(state.rows, self.rows)


class Query:
    def __init__(self, dataset, number, size, steps, terminal="arrow", risky=False):
        self.dataset, self.number, self.size, self.steps = dataset, number, size, steps
        self.terminal, self.risky = terminal, risky
        self.state = self.build(steps, size)

    @staticmethod
    def build(steps, size):
        state = State(size)
        for step in steps:
            step.apply(state)
        return state

    def with_steps(self, steps):
        return Query(self.dataset, self.number, self.size, steps, self.terminal, self.risky)

    @property
    def orm(self):
        end = {"arrow": ".to_arrow()", "rows": ".collect()", "count": ".count()"}[self.terminal]
        return self.state.orm + end


QUADRATIC = 2_000          # rows up to which PySpark can do what grows with their square
SCHEDULED = 0.7
PAIRS = list(itertools.combinations(sorted(OPS), 2))
RARE = {**dict.fromkeys(RANKS, 30), **dict.fromkeys(("union", "explode"), 6),
        **dict.fromkeys(("tan", "ln", "log10", "log2", "atan2", "pow", "exp", "cos", "sin"), 11)}
WEIGHTS = list(itertools.accumulate(RARE.get(a, 1) * RARE.get(b, 1) for a, b in PAIRS))


class Maker:
    """Writes the queries of one set of data, each one chosen to add to what the ones before have not."""

    def __init__(self, seed, dataset, size):
        self.seed, self.dataset, self.size = seed, dataset, size
        self.pick = Pick()

    def query(self, number):
        rng = random.Random(f"{self.seed}-query-{self.dataset}-{number}")
        for attempt in range(40):
            try:
                made = self._query(rng, number)
            except Refused:
                if attempt == 39:
                    raise
                continue
            self.pick.saw(made.state.ops)
            return made
        raise AssertionError

    def _targets(self, rng):
        """Two or three operators that are to be in the query.

        Most often a pair from a list of all pairs, where those that meet least by chance come more often:
        ranks, steps that few queries have and functions of a number that few columns can feed. Else those
        that this set has met the least.
        """
        if rng.random() < SCHEDULED:
            return list(rng.choices(PAIRS, cum_weights=WEIGHTS)[0])
        first = self.pick.choose(rng, OPS, set())
        # A list, so that the same seed gives the same query in every process.
        targets = [first]
        for _ in range(rng.choice([1, 1, 2])):
            found = self.pick.choose(rng, OPS, targets)
            if found not in targets:
                targets.append(found)
        return targets

    def _query(self, rng, number):
        size = self.size
        risky = rng.random() < 0.03
        targets = self._targets(rng)
        have = set(targets)
        state = State(size)
        steps = []

        def add(step):
            tried = state.copy()
            step.apply(tried)
            state.__dict__.update(tried.__dict__)
            steps.append(step)

        def attempt(step):
            if step is None:
                return False
            try:
                add(step)
            except Refused:
                return False
            return True

        def gen(slots=None):
            key = None
            if state.key is not None and len(state.key) == 1 and slots is None:
                only = state.slot(state.key[0])
                if only.name == "id" and state.key == ["id"] and not only.flags:
                    key = only.expr
            return Gen(rng, self.pick, state.slots if slots is None else slots, have, risky, key)

        def wants(op, p):
            return op in targets or rng.random() < p

        scalars = [t for t in targets if t in SCALARS]

        def calculations(count):
            g = gen()
            items = []
            while scalars and len(items) < 3:
                made = g.make(scalars[-1])
                if made is None:
                    break
                scalars.pop()
                items.append(made)
            while len(items) < count:
                made = g.any_scalar()
                if made is None:
                    break
                items.append(made)
            return items

        def fresh(prefix, taken=()):
            at = 1
            used = set(state.names()) | set(taken)
            while f"{prefix}{at}" in used:
                at += 1
            return f"{prefix}{at}"

        def calculate(count):
            items = []
            for made in calculations(count):
                name = fresh("c", [n for n, _ in items])
                if rng.random() < 0.07:
                    same = [s.name for s in state.slots if s.t.kind == made.t.kind and s.name not in (state.key or ())
                            and s.name not in [n for n, _ in items]]
                    if same:
                        name = rng.choice(same)
                items.append((name, made))
            if items:
                attempt(Project(items, "with_columns"))

        def condition(g=None):
            g = g or gen()
            chosen = [t for t in scalars if t in ("and", "or", "not") or "bool" in SCALARS[t][0]]
            made = None
            if chosen and rng.random() < 0.8:
                made = g.make(chosen[0], ("bool",))
                if made is not None and made.t.kind == "bool":
                    scalars.remove(chosen[0])
                else:
                    made = None
            return made or g.condition()

        def filtered():
            found = [e for e in (condition() for _ in range(rng.choice([1, 1, 2]))) if e is not None]
            if found:
                attempt(Where(found))

        def key_filter():
            """A condition that lets whole files be left out."""
            name = rng.choice(["id", "id", "id", "k", "sk", "day", "a"])
            if name not in state.names():
                return
            slot = state.slot(name)
            if slot.t.kind == "int":
                near = rng.randint(0, max(size, 1)) if name == "id" else rng.randint(-5, 45)
                values = [lit(near + d, I64) for d in (0, rng.randint(0, 50), rng.randint(0, 500))]
            elif slot.t.kind == "text":
                values = [lit(rng.choice(["a", "abc", "hot", "m", "x"]), TEXT) for _ in range(3)]
            elif slot.t.kind == "date":
                g = gen()
                values = [g.value(slot.t) for _ in range(3)]
            else:
                return
            a, b, c = values
            column_ = slot.expr()
            how = rng.choice(["eq", "le", "lt", "ge", "gt", "between", "is_in"])
            made = self._comparison(how, column_, a, b, c)
            attempt(Where([made]))

        add(Source(read=rng.random() < 0.04))
        if rng.random() < 0.2:
            key_filter()
        if wants("where", 0.2):
            filtered()
        if rng.random() < 0.4 or len(scalars) > 1:
            calculate(rng.choice([1, 2, 2, 3, 4]))

        wanted = [how for how in JOINS if f"join_{how}" in targets]
        more = rng.choices([0, 1, 2], [0.6, 0.3, 0.1])[0]
        while len(wanted) < more:
            wanted.append(self.pick.choose(rng, [f"join_{h}" for h in JOINS], have)[5:])
        for how in wanted[:2]:
            for _ in range(4):
                join = self._join(rng, how, state, gen)
                if attempt(join):
                    have.add(f"join_{how}")
                    break

        lists = [s.name for s in state.slots if s.t.kind == "list"]
        if wants("explode", 0.1):
            if not lists or rng.random() < 0.25:
                made = gen().make("split")
                if made is not None and attempt(Project([(fresh("c"), made)], "with_columns")):
                    lists = [state.slots[-1].name]
            if lists:
                attempt(Explode(rng.choice(lists)))

        if rng.random() < 0.4 or scalars:
            calculate(rng.choice([1, 2, 3, 3, 4]))
        if wants("where", 0.2):
            filtered()

        if wants("union", 0.08):
            self._union(rng, state, gen, add, attempt)

        totals = [t for t in targets if t in TOTALS]
        ranks = [t for t in targets if t in RANKS]
        windowed = ranks or "over" in targets or rng.random() < 0.18
        grouped = "group" in targets or (totals and not (windowed and rng.random() < 0.5)) or rng.random() < 0.28
        if grouped:
            self._group(rng, state, gen, totals if not windowed else totals[:1], have, scalars, attempt, fresh)
        if windowed or (totals and not grouped):
            self._over(rng, state, gen, ranks, totals, have, attempt, fresh)
        if scalars or rng.random() < 0.25:
            calculate(rng.choice([1, 2, 3]))
            if wants("where", 0.3):
                filtered()

        if wants("select", 0.15) and state.slots:
            keep = [s for s in state.slots if s.name in (state.key or ()) or rng.random() < 0.4]
            if keep:
                if rng.random() < 0.5:
                    rng.shuffle(keep)
                attempt(Project([(s.name, s.expr()) for s in keep], "select"))
        if wants("distinct", 0.07):
            if any(s.flags for s in state.slots):
                clean = [(s.name, s.expr()) for s in state.slots if not s.flags]
                if clean:
                    attempt(Project(clean, "select"))
            attempt(Distinct())

        big = state.rows > MANY
        if big or wants("order_by", 0.2) or "limit" in targets:
            self._sort(rng, state, gen, attempt, big or "limit" in targets or rng.random() < 0.35, big)
            if big and state.rows > MANY:
                raise Refused("too many rows")

        terminal = rng.choices(["arrow", "rows", "count"], [0.8, 0.17, 0.03])[0]
        return Query(self.dataset, number, size, steps, terminal, risky)

    @staticmethod
    def _comparison(how, column_, a, b, c):
        if how == "between":
            return E("between", BOOL, (column_, a, b), lambda x: f"{x[0]}.between({x[1]}, {x[2]})",
                     lambda x: f"({x[0]} BETWEEN {x[1]} AND {x[2]})", lambda x: f"({x[0]} BETWEEN {x[1]} AND {x[2]})")
        if how == "is_in":
            return E("is_in", BOOL, (column_, a, b, c), lambda x: f"{x[0]}.is_in([{', '.join(x[1:])}])",
                     lambda x: f"({x[0]} IN ({', '.join(x[1:])}))", lambda x: f"({x[0]} IN ({', '.join(x[1:])}))")
        sign, sql = {"eq": ("==", "="), "le": ("<=", "<="), "lt": ("<", "<"), "ge": (">=", ">="), "gt": (">", ">")}[how]
        return E(how, BOOL, (column_, a), lambda x: f"({x[0]} {sign} {x[1]})", lambda x: f"({x[0]} {sql} {x[1]})",
                 lambda x: f"({x[0]} {sql} {x[1]})")

    def _join(self, rng, how, state, gen):
        side = rng.choices(["dim", "look", "self"], [0.6, 0.2, 0.2])[0]
        g = gen()
        have = {s.name: s for s in state.slots}
        if side == "look":
            if "k" not in have or "name" in have:
                return None
            conditions = []
            if rng.random() < 0.2:
                made = gen(slots_of("look")).condition()
                conditions = [made] if made is not None else []
            return Join(how, "look", "k", conditions)
        items = None
        if side == "dim":
            own = slots_of("dim")
            clash = {s.name for s in own} & set(have)
            if clash or rng.random() < 0.3:
                prefix = next(p for p in ("j", "i", "h", "o") if not any(f"{p}_{s.name}" in have for s in own))
                chosen = [s for s in own if s.name in ("did", "dk", "dsk") or rng.random() < 0.6]
                items = [(f"{prefix}_{s.name}", s.expr()) for s in chosen]
                right = [Slot(n, e.t, None, e.bound) for n, e in items]
            else:
                right = own
            pairs = [("k", "dk"), ("k", "dk"), ("k", "dk"), ("sk", "dsk"), ("sk", "dsk"), ("id", "did"), ("a", "did")]
        else:
            own = slots_of("fact")
            prefix = next(p for p in ("j", "i", "h", "o") if not any(n.startswith(f"{p}_") for n in have))
            chosen = [s for s in own if s.name in ("id", "k") or rng.random() < 0.08]
            items = [(f"{prefix}_{s.name}", s.expr()) for s in chosen]
            right = [Slot(n, e.t, None, e.bound) for n, e in items]
            pairs = [("id", "id"), ("id", "id"), ("a", "id")]
            if self.size <= 100:
                pairs.append(("k", "k"))
        conditions = []
        if rng.random() < 0.2:
            made = gen(own).condition()
            conditions = [made] if made is not None else []
        if side == "self" and self.size > 200:
            conditions.append(self._comparison("lt", slots_of("fact")[0].expr(), lit(rng.randint(5, 2000), I64),
                                               None, None))
        usable = [(left, other) for left, other in pairs if left in have and have[left].t.kind in ("int", "text")
                  and not have[left].flags]
        if not usable:
            return None
        left, other = rng.choice(usable)
        name = added_name(items, other)
        found = [s for s in right if s.name == name]
        if not found or found[0].t.kind != have[left].t.kind:
            return None
        a, b = have[left].expr(), found[0].expr()
        on = self._comparison("eq", a, b, None, None)
        if rng.random() < 0.15:
            extra = g
            g.slots = [*state.slots, *right]
            second = extra.condition()
            if second is not None:
                on = E("and", BOOL, (on, second), lambda x: f"({x[0]} & {x[1]})", lambda x: f"({x[0]} AND {x[1]})",
                       lambda x: f"({x[0]} AND {x[1]})")
        return Join(how, side, on, conditions, items, alias=side == "self" and rng.random() < 0.5)

    def _union(self, rng, state, gen, add, attempt):
        fact = {s.name: s for s in slots_of("fact")}
        usable = [s for s in state.slots if not s.flags]
        if not usable:
            return
        count = min(len(usable), rng.choice([1, 2, 3, 4, 6]))
        chosen = rng.sample(usable, count)
        right = gen(list(fact.values()))
        items = []
        for slot in chosen:
            made = None
            if slot.name in fact and fact[slot.name].t == slot.t and rng.random() < 0.75:
                made = fact[slot.name].expr()
            elif slot.t.kind in NUM and rng.random() < 0.6:
                made = right.arg((slot.t.kind,), p=0.4)
            else:
                same = [s for s in fact.values() if s.t == slot.t]
                if same and rng.random() < 0.7:
                    made = rng.choice(same).expr()
                elif slot.t.kind not in ("list", "rec", "dec"):
                    found = right.nested((slot.t.kind,), 1, lambda e: e.t.kind == slot.t.kind)
                    made = found
            if made is None:
                return
            items.append((slot.name, made))
        conditions = []
        if rng.random() < 0.7:
            found = gen(list(fact.values())).condition()
            conditions = [found] if found is not None else []
        if self.size > MANY:
            conditions.append(self._comparison("lt", fact["id"].expr(), lit(rng.randint(1, 1000), I64), None, None))
        before = state.copy()
        if attempt(Project([(s.name, s.expr()) for s in chosen], "select")):
            if not attempt(Union(conditions, items)):
                state.__dict__.update(before.__dict__)

    def _group(self, rng, state, gen, wanted, have, scalars, attempt, fresh):
        g = gen()
        items = []
        taken = []
        for _ in range(rng.choices([0, 1, 2, 3], [0.2, 0.45, 0.25, 0.1])[0]):
            columns = [s for s in state.slots if not s.flags and s.name not in taken]
            if columns and rng.random() < 0.65:
                # A column of few values makes groups of many rows.
                low = [s for s in columns if s.name in ("k", "sk", "z", "e", "c", "b", "name", "label", "dk")]
                slot = rng.choice(low) if low and rng.random() < 0.7 else rng.choice(columns)
                items.append((slot.name, slot.expr()))
                taken.append(slot.name)
            else:
                made = g.any_scalar()
                if made is not None and not made.flags:
                    name = fresh("g", taken)
                    items.append((name, made))
                    taken.append(name)
        inside = gen()

        def total(fn=None, kinds=None):
            for _ in range(6):
                name = fn or self.pick.choose(rng, [t for t in TOTALS], have)
                made = make(name, inside, state.rows)
                if made is None:
                    fn = None
                    continue
                made = made.alone()
                if kinds is None or made.t.kind in kinds:
                    have.add(name)
                    return made
            return None

        found = []
        for fn in wanted:
            found.append(total(fn))
        for _ in range(rng.choice([1, 1, 2, 3])):
            found.append(total())
        if rng.random() < 0.3:
            over_totals = gen()
            over_totals.leaf = lambda kinds: total(None, kinds)
            chosen = [t for t in scalars if t not in ("to_decimal",)]
            made = over_totals.make(chosen[0]) if chosen and rng.random() < 0.5 else over_totals.any_scalar()
            if made is not None and any(is_total(n) for n in made.walk()):
                if chosen and made.op == chosen[0]:
                    scalars.remove(chosen[0])
                found.append(made)
        for made in found:
            if made is not None:
                name = fresh("t", taken)
                items.append((name, made))
                taken.append(name)
        if any(is_total(e) for _, e in items):
            attempt(Project(items, "group"))

    def _over(self, rng, state, gen, ranks, totals, have, attempt, fresh):
        g = gen()
        items = []
        wanted = [*ranks, *totals]
        if not wanted:
            wanted = [self.pick.choose(rng, [*TOTALS, *RANKS], have)]
        if rng.random() < 0.4:
            wanted.append(self.pick.choose(rng, [*TOTALS, *RANKS], have))
        for fn in wanted[:4]:
            made = self._window(rng, state, g, fn)
            if made is not None:
                have.add(fn)
                items.append((fresh("w", [n for n, _ in items]), made))
        if items:
            attempt(Project(items, "with_columns"))

    def _window(self, rng, state, g, fn):
        total = rank(fn, g, state.rows) if fn in RANKS else make(fn, g, state.rows, window=True)
        if total is None or total.flags & {"approx"}:
            return None
        columns = [s for s in state.slots if s.t.kind in ORDERED and not s.flags]
        if not columns:
            return None
        per = []
        for _ in range(rng.choices([0, 1, 2], [0.3, 0.55, 0.15])[0]):
            low = [s for s in columns if s.name in ("k", "sk", "z", "e", "c", "b", "name", "label", "dk")]
            per.append((rng.choice(low) if low and rng.random() < 0.7 else rng.choice(columns)).expr())
        unique = None
        if state.key is not None:
            unique = [s for s in state.slots if s.name in state.key]
            if len(unique) != len(state.key) or any(s.t.kind not in ORDERED or s.flags for s in unique):
                unique = None
        last = None
        order = []
        needs = fn in RANKS
        if needs or rng.random() < 0.5:
            if fn in TOTALS and rng.random() < 0.15:
                dated = [s for s in columns if s.t.kind in ("date", "ts")]
                if dated:
                    order = [(rng.choice(dated).expr(), False, False)]
                    span = rng.choice([1, 7, 30, 365]) * 86400 if order[0][0].t.kind == "date" else \
                        rng.choice([60, 3600, 86400, 604_800, 31_536_000])
                    last = ("seconds", span)
            if not order:
                for _ in range(rng.choice([1, 1, 2])):
                    made = g.arg(ORDERED, p=0.1) if rng.random() < 0.9 else None
                    if made is None:
                        made = rng.choice(columns).expr()
                    order.append((made, rng.random() < 0.35, rng.random() < 0.3))
                if (fn in ("rank", "dense_rank") or fn not in RANKS) and rng.random() < 0.5:
                    pass
                elif unique is not None:
                    order += [(s.expr(), False, False) for s in unique]
                elif fn in TIES:
                    return None
                if fn not in ("rank", "dense_rank", "row_number", "buckets", "previous", "next") and rng.random() < 0.3:
                    if unique is None:
                        return None
                    if not {s.name for s in unique} <= {e.write[1]([]).strip('"') for e, _, _ in order if e.op == "col"}:
                        order += [(s.expr(), False, False) for s in unique]
                    last = ("rows", rng.choice([1, 2, 3, 7, 100]))
        if fn in TIES and (unique is None or not order):
            return None
        # PySpark works each of these out again for every row, so over many rows they end only with a frame
        # of a few rows. to_list also gives every row a list as long as its frame.
        framed = last is not None and last[0] == "rows"
        if not framed and state.rows > QUADRATIC and (
                fn == "to_list" or (order and fn in ("count_distinct", "percentile"))
                or (last is not None and state.rows > 10 * QUADRATIC)):
            return None
        return over(total, per, order, last)

    def _sort(self, rng, state, gen, attempt, limited, big):
        if limited:
            unsortable = [s for s in state.slots if s.t.kind not in ORDERED or s.flags]
            if unsortable and (state.key is None or any(s.name in state.key for s in unsortable)):
                rest = [(s.name, s.expr()) for s in state.slots if s.t.kind in ORDERED and not s.flags]
                if not rest or not attempt(Project(rest, "select")):
                    return
        columns = [s for s in state.slots if s.t.kind in ORDERED and not s.flags]
        if not columns:
            return
        g = gen()
        keys = []
        for _ in range(rng.choice([1, 1, 2, 3])):
            made = g.arg(ORDERED, p=0.15)
            if made is not None and not made.flags:
                keys.append((made, rng.random() < 0.4, rng.random() < 0.3))
        if not keys:
            keys = [(rng.choice(columns).expr(), False, False)]
        if not limited:
            if rng.random() < 0.85:
                rest = state.key if state.key is not None else [s.name for s in columns]
                keys += [(state.slot(n).expr(), rng.random() < 0.2, False) for n in rest
                         if state.slot(n).t.kind in ORDERED and not state.slot(n).flags]
            attempt(Sort(keys))
            return
        rest = state.key if state.key is not None else [s.name for s in columns]
        keys += [(state.slot(n).expr(), rng.random() < 0.2, False) for n in rest]
        rows = rng.randint(50, 1500) if big else rng.choice([0, 1, 2, 3, 5, 10, 100, 1000])
        skip = rng.choice([0, 0, 0, 1, 7]) if not big else rng.choice([0, 0, 100, 5000])
        per = []
        if rng.random() < 0.15:
            low = [s for s in columns if s.name in ("k", "sk", "z", "e", "c", "b", "name", "label", "dk")]
            if low:
                per = [rng.choice(low).expr()]
                rows = rng.choice([1, 2, 3])
                skip = rng.choice([0, 0, 1])
                if big and any(s.name in ("c", "b") for s in low):
                    per = [rng.choice(low).expr()]
        attempt(Sort(keys, rows, skip, per))
