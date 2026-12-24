"""The 80 queries of the OLAP-015 check: 20 sorts, 20 groups, 20 joins, 20 windows.

Each one is written twice, as a user writes it with the Python ORM and as DuckDB SQL over the same
files. Every answer is small and has one right order, so the two are compared row by row.
`wide` marks a query whose state is many gigabytes: at most one of them runs in a group of 4.
`expect` replaces DuckDB where the answer follows from how the data is made.
"""
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from nabedra import (Column, Model, buckets, col, column, count, dense_rank, rank, row_number,
                     when)


class T(Model, table="t", key="id"):
    id: Column[int]
    u: Column[int]          # about 11.6 million different values
    hot: Column[int]        # 0 on every other row, so one key holds half the rows
    g: Column[int]          # 1,000 values
    amount: Column[Decimal] = column(digits=12, scale=2)
    price: Column[float]
    ts: Column[datetime]
    name: Column[str]       # about 17 million different values
    pad: Column[str]        # about 290 bytes, different on every row
    big: Column[str]        # a few bytes, and about 1 MiB on a few rows


class D(Model, table="d", key="u"):
    u: Column[int]
    label: Column[str]
    weight: Column[int]


class H(Model, table="h", key="hot"):
    hot: Column[int]
    hname: Column[str]


class Names(Model, table="n", key="name"):
    name: Column[str]
    score: Column[int]


class S(Model, table="s", key="id"):
    id: Column[int]
    g: Column[int]
    v: Column[int]


O = T.alias()

# What orders the same as `pad` and `big` and tells them apart, for DuckDB to keep less in memory.
PAD = "left(pad, 32)"
BIG = "CASE WHEN length(big) > 1000 THEN id::VARCHAR || ':' ELSE big END"


@dataclass
class Q:
    id: str
    text: str
    orm: object                 # tables -> query
    sql: str = ""
    wide: bool = False
    expect: object = None       # () -> rows
    tolerance: float = 0.0      # absolute, for a median of decimals
    note: str = ""


def queries(kind, rows, huge):
    """The queries of one kind over `rows` rows, `huge` of them with a huge text."""
    n = rows
    at = lambda part: int(n * part)

    def ordered(qid, text, columns, keys, sql_columns, sql_keys, skip, where=None, sql_where="", **more):
        """A sort: the 10 rows that stand at place `skip`, so that everything before them is sorted."""
        def orm(db):
            q = db["t"]
            if where is not None:
                q = q.where(where)
            return q.select(*columns).order_by(*keys).limit(10, skip=skip)
        cheap = re.sub(r'\b(pad|big)\b', lambda found: {'pad': PAD, 'big': BIG}[found[1]], sql_keys)
        # First the 10 ids by the keys alone, then the other columns of those rows.
        sql = (f"SELECT {sql_columns} FROM t WHERE id IN (SELECT id FROM t {sql_where} ORDER BY {cheap} "
               f"LIMIT 10 OFFSET {skip}) ORDER BY {cheap}")
        return Q(qid, text, orm, sql, **more)

    def computed(qid, text, made, keys, sql_select, sql_keys, skip, **more):
        def orm(db):
            return db["t"].select(T.id, **made).order_by(*keys, col.id).limit(10, skip=skip)
        sql = f"SELECT id, {sql_select} FROM t ORDER BY {sql_keys}, id LIMIT 10 OFFSET {skip}"
        return Q(qid, text, orm, sql, **more)

    all_columns = (T.id, T.u, T.hot, T.g, T.amount, T.price, T.ts, T.name, T.pad, T.big)

    sort = [
        ordered("s01", "by a float", (T.id, T.price), (T.price, T.id), "id, price", "price, id", at(.5)),
        ordered("s02", "by a float, descending", (T.id, T.price), (T.price.desc(), T.id),
                "id, price", "price DESC, id", at(.25)),
        ordered("s03", "by a decimal", (T.id, T.amount), (T.amount, T.id), "id, amount", "amount, id", at(.5)),
        ordered("s04", "by a time, descending", (T.id, T.ts, T.amount), (T.ts.desc(), T.id),
                "id, ts, amount", "ts DESC, id", at(.75)),
        ordered("s05", "by 11 million values", (T.id, T.u, T.price), (T.u, T.id), "id, u, price", "u, id", at(.5)),
        ordered("s06", "by the key that holds half the rows", (T.id, T.hot, T.price), (T.hot, T.price, T.id),
                "id, hot, price", "hot, price, id", at(.25)),
        ordered("s07", "by two numbers", (T.id, T.g, T.ts), (T.g, T.ts, T.id), "id, g, ts", "g, ts, id", at(.9)),
        ordered("s08", "by a text", (T.id, T.name), (T.name, T.id), "id, name", "name, id", at(.5)),
        ordered("s09", "by a text, descending", (T.id, T.name, T.amount), (T.name.desc(), T.id),
                "id, name, amount", "name DESC, id", at(.1)),
        ordered("s10", "by a long text", (T.id, T.pad), (T.pad, T.id), "id, pad", "pad, id", at(.5), wide=True),
        ordered("s11", "by a float, carrying a long text", (T.id, T.price, T.pad), (T.price, T.id),
                "id, price, pad", "price, id", at(.5), wide=True),
        ordered("s12", "by a float, carrying the huge texts", (T.id, T.price, T.big), (T.price, T.id),
                "id, price, big", "price, id", at(.5), wide=True),
        ordered("s13", "by the column with huge texts", (T.id, T.big), (T.big.desc(), T.id),
                "id, big", "big DESC, id", n - 20, wide=True),
        ordered("s14", "whole rows", all_columns, (T.u, T.id),
                "id, u, hot, g, amount, price, ts, name, pad, big", "u, id", at(.5), wide=True),
        ordered("s15", "the half of the rows with one key", (T.id, T.price, T.name), (T.price, T.id),
                "id, price, name", "price, id", at(.25), where=T.hot == 0, sql_where="WHERE hot = 0"),
        computed("s16", "by a calculation", {"x": T.price * 2 + T.u.to_float()}, (col.x,),
                 "price * 2 + u::DOUBLE", "price * 2 + u::DOUBLE", at(.5)),
        computed("s17", "by a calculated text", {"x": T.name.upper()}, (col.x,),
                 "upper(name)", "upper(name)", at(.5)),
        ordered("s18", "seven columns by three", (T.id, T.g, T.price, T.amount, T.ts, T.u, T.hot),
                (T.g.desc(), T.price.desc(), T.id), "id, g, price, amount, ts, u, hot",
                "g DESC, price DESC, id", at(.33)),
        ordered("s19", "half the rows equal in the last key", (T.id, T.hot, T.name), (T.hot.desc(), T.id),
                "id, hot, name", "hot DESC, id", at(.75)),
        ordered("s20", "only the huge texts", (T.id, T.price, T.big), (T.price, T.id), "id, price, big",
                "price, id", huge // 2, where=T.big.length() > 1000, sql_where="WHERE length(big) > 1000",
                wide=True),
    ]

    def grouped(qid, text, orm, sql, **more):
        return Q(qid, text, orm, sql, **more)

    group = [
        grouped("g01", "11 million groups, the largest totals",
                lambda db: db["t"].select(T.u, n=count(), total=T.amount.sum())
                .order_by(col.total.desc(), col.u).limit(50),
                "SELECT u, count(*) n, sum(amount) total FROM t GROUP BY u ORDER BY total DESC, u LIMIT 50"),
        grouped("g02", "11 million groups, then all of them",
                lambda db: db["t"].select(T.u, n=count(), lo=T.price.min(), hi=T.price.max(), a=T.price.avg())
                .select(groups=count(), rows=col.n.sum(), lo=col.lo.min(), hi=col.hi.max(), a=col.a.sum()),
                "SELECT count(*), sum(n), min(lo), max(hi), sum(a) FROM (SELECT u, count(*) n, min(price) lo, "
                "max(price) hi, avg(price) a FROM t GROUP BY u)"),
        grouped("g03", "17 million text groups",
                lambda db: db["t"].select(T.name, n=count(), total=T.amount.sum())
                .order_by(col.n.desc(), col.name).limit(50),
                "SELECT name, count(*) n, sum(amount) total FROM t GROUP BY name ORDER BY n DESC, name LIMIT 50"),
        grouped("g04", "a long text kept for each text group",
                lambda db: db["t"].select(T.name, m=T.pad.max()).order_by(col.m.desc(), col.name).limit(20),
                "SELECT name, max(pad) m FROM t GROUP BY name ORDER BY m DESC, name LIMIT 20", wide=True),
        grouped("g05", "a long text as the key",
                lambda db: db["t"].select(T.pad, n=count()).order_by(col.pad).limit(20),
                "SELECT pad, count(*) n FROM t GROUP BY pad ORDER BY pad LIMIT 20", wide=True),
        grouped("g06", "one group of half the rows",
                lambda db: db["t"].select(T.hot, n=count(), total=T.amount.sum(), lo=T.ts.min(), hi=T.ts.max())
                .order_by(col.n.desc(), col.hot).limit(20),
                "SELECT hot, count(*) n, sum(amount), min(ts), max(ts) FROM t GROUP BY hot "
                "ORDER BY n DESC, hot LIMIT 20"),
        grouped("g07", "distinct texts in a group larger than memory",
                lambda db: db["t"].select(T.hot, n=count(), d=T.name.count_distinct())
                .order_by(col.d.desc(), col.hot).limit(20),
                "SELECT hot, count(*) n, count(DISTINCT name) d FROM t GROUP BY hot ORDER BY d DESC, hot LIMIT 20",
                wide=True),
        grouped("g08", "median of each group, one larger than memory",
                lambda db: db["t"].select(T.hot, n=count(), m=T.price.percentile(.5))
                .order_by(col.n.desc(), col.hot).limit(20),
                "SELECT hot, count(*) n, quantile_cont(price, 0.5) FROM t GROUP BY hot ORDER BY n DESC, hot LIMIT 20"),
        grouped("g09", "median of all rows",
                lambda db: db["t"].select(m=T.price.percentile(.5), a=T.amount.percentile(.5)),
                "SELECT quantile_cont(price, 0.5), quantile_cont(amount, 0.5) FROM t", tolerance=0.0101),
        grouped("g10", "distinct count over 10,000,000 values",
                lambda db: db["t"].select(d=T.u.count_distinct(), e=T.name.count_distinct()),
                "SELECT count(DISTINCT u), count(DISTINCT name) FROM t"),
        grouped("g11", "distinct count in each of 1,000 groups",
                lambda db: db["t"].select(T.g, d=T.u.count_distinct()).order_by(col.g).limit(50),
                "SELECT g, count(DISTINCT u) d FROM t GROUP BY g ORDER BY g LIMIT 50"),
        grouped("g12", "to_list with one group of half the rows",
                lambda db: db["t"].select(T.hot, ids=T.id.to_list())
                .select(col.hot, k=col.ids.list_length()).order_by(col.k.desc(), col.hot).limit(20),
                "SELECT hot, count(*) k FROM t GROUP BY hot ORDER BY k DESC, hot LIMIT 20"),
        grouped("g13", "to_list of long texts in 1,000 groups",
                lambda db: db["t"].select(T.g, texts=T.pad.to_list())
                .select(col.g, k=col.texts.list_length()).order_by(col.k.desc(), col.g).limit(20),
                "SELECT g, count(*) k FROM t GROUP BY g ORDER BY k DESC, g LIMIT 20", wide=True),
        grouped("g14", "to_list larger than memory",
                lambda db: db["t"].select(T.hot, texts=T.pad.to_list())
                .select(col.hot, k=col.texts.list_length()).order_by(col.k.desc(), col.hot).limit(20),
                "SELECT hot, count(*) k FROM t GROUP BY hot ORDER BY k DESC, hot LIMIT 20", wide=True),
        grouped("g15", "different pairs",
                lambda db: db["t"].select(T.u, T.g).distinct().select(k=count(), s=col.u.sum()),
                "SELECT count(*), sum(u) FROM (SELECT DISTINCT u, g FROM t)"),
        grouped("g16", "smallest and largest huge text of each group",
                lambda db: db["t"].select(T.g, a=T.big.min(), b=T.big.max())
                .select(col.g, a=col.a.length(), b=col.b.length()).order_by(col.a.desc(), col.g).limit(20),
                "SELECT g, length(min(big)) a, length(max(big)) FROM t GROUP BY g ORDER BY a DESC, g LIMIT 20"),
        grouped("g17", "the huge texts as keys",
                lambda db: db["t"].select(T.big, k=count()).order_by(col.big).limit(10),
                "SELECT big, count(*) FROM t WHERE id IN (SELECT id FROM t WHERE length(big) > 1000 "
                "ORDER BY id::VARCHAR || ':' LIMIT 10) GROUP BY big ORDER BY big", wide=True),
        grouped("g18", "two keys, about 20 million groups",
                lambda db: db["t"].select(T.g, T.hot, k=count(), total=T.amount.sum())
                .select(groups=count(), rows=col.k.sum(), total=col.total.sum(), most=col.k.max()),
                "SELECT count(*), sum(k), sum(total), max(k) FROM (SELECT g, hot, count(*) k, sum(amount) total "
                "FROM t GROUP BY g, hot)"),
        grouped("g19", "the text of the last row of each group",
                lambda db: db["t"].select(T.u, p=T.pad.max_by(T.id)).order_by(col.u.desc()).limit(20),
                "SELECT u, pad FROM t WHERE id IN (SELECT max(id) FROM t GROUP BY u ORDER BY u DESC LIMIT 20) "
                "ORDER BY u DESC", wide=True),
        grouped("g20", "distinct count of long texts",
                lambda db: db["t"].select(d=T.pad.count_distinct(), k=count()),
                f"SELECT count(DISTINCT {PAD}), count(*) FROM t", wide=True),
    ]

    def evens(db):
        return db["d"].where(D.u % 2 == 0)

    half = n // 2

    join = [
        Q("j01", "with 12 million rows",
          lambda db: db["t"].join(db["d"], on=T.u == D.u)
          .select(k=count(), w=D.weight.sum(), total=T.amount.sum()),
          "SELECT count(*), sum(weight), sum(amount) FROM t JOIN d USING (u)"),
        Q("j02", "with 12 million rows, then groups",
          lambda db: db["t"].join(db["d"], on=T.u == D.u).select(T.g, m=D.label.max(), k=count())
          .order_by(col.g).limit(50),
          "SELECT g, max(label), count(*) FROM t JOIN d USING (u) GROUP BY g ORDER BY g LIMIT 50"),
        Q("j03", "left, half without a match",
          lambda db: db["t"].join(evens(db), on=T.u == D.u, how="left")
          .select(k=count(), m=D.label.count(), w=D.weight.sum()),
          "SELECT count(*), count(e.label), sum(e.weight) FROM t LEFT JOIN (SELECT * FROM d WHERE u % 2 = 0) e "
          "USING (u)"),
        Q("j04", "semi",
          lambda db: db["t"].join(evens(db), on=T.u == D.u, how="semi").select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM t WHERE u % 2 = 0"),
        Q("j05", "anti",
          lambda db: db["t"].join(evens(db), on=T.u == D.u, how="anti").select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM t WHERE u % 2 = 1"),
        Q("j06", "with itself by the key",
          lambda db: db["t"].join(db["o"], on=T.id == O.id)
          .select(k=count(), s=(T.amount - O.amount).sum(), m=O.price.max()),
          "SELECT count(*), sum(a.amount - b.amount), max(b.price) FROM t a JOIN t b ON a.id = b.id"),
        Q("j07", "with itself, long texts on both sides",
          lambda db: db["t"].join(db["o"], on=T.id == O.id)
          .select(k=count(), same=when(T.pad == O.pad, 1).otherwise(0).sum()),
          "SELECT count(*), sum(CASE WHEN a.p = b.p THEN 1 ELSE 0 END) FROM "
          f"(SELECT id, {PAD} p FROM t) a JOIN (SELECT id, {PAD} p FROM t) b ON a.id = b.id",
          wide=True),
        Q("j08", "with itself, then sorted",
          lambda db: db["t"].join(db["o"], on=T.id == O.id).select(T.id, T.name, O.pad)
          .order_by(col.name, col.id).limit(10, skip=half),
          f"SELECT a.id, a.name, t.pad FROM (SELECT id, name FROM t ORDER BY name, id LIMIT 10 OFFSET {half}) a "
          f"JOIN t ON t.id = a.id ORDER BY a.name, a.id", wide=True),
        Q("j09", "by a text with 20 million rows",
          lambda db: db["t"].join(db["n"], on=T.name == Names.name).select(k=count(), s=Names.score.sum()),
          "SELECT count(*), sum(score) FROM t JOIN n USING (name)"),
        Q("j10", "right",
          lambda db: db["t"].where(T.hot == 0).join(db["d"], on=T.u == D.u, how="right")
          .select(k=count(), m=T.id.count(), w=D.weight.sum()),
          "SELECT count(*), count(e.id), sum(d.weight) FROM (SELECT * FROM t WHERE hot = 0) e "
          "RIGHT JOIN d USING (u)"),
        Q("j11", "full",
          lambda db: db["t"].join(evens(db), on=T.u == D.u, how="full")
          .select(k=count(), m=T.id.count(), e=D.weight.count()),
          "SELECT count(*), count(t.id), count(e.weight) FROM t FULL JOIN (SELECT * FROM d WHERE u % 2 = 0) e "
          "ON t.u = e.u"),
        Q("j12", "only the rows of the key with half of them",
          lambda db: db["t"].where(T.hot == 0).join(db["h"], on=T.hot == H.hot)
          .select(H.hname, k=count(), total=T.amount.sum()),
          "SELECT hname, count(*), sum(amount) FROM t JOIN h USING (hot) WHERE hot = 0 GROUP BY hname"),
        Q("j13", "half the rows on one key, then groups",
          lambda db: db["t"].join(db["h"], on=T.hot == H.hot).select(H.hname, k=count(), total=T.amount.sum())
          .order_by(col.k.desc(), col.hname).limit(20),
          "SELECT hname, count(*) k, sum(amount) FROM t JOIN h USING (hot) GROUP BY hname "
          "ORDER BY k DESC, hname LIMIT 20"),
        Q("j14", "with itself by two keys, one with half the rows",
          lambda db: db["t"].join(db["o"], on=(T.hot == O.hot) & (T.id == O.id))
          .select(k=count(), s=(T.amount + O.amount).sum()),
          "SELECT count(*), sum(a.amount + b.amount) FROM t a JOIN t b ON a.hot = b.hot AND a.id = b.id"),
        Q("j15", "with one more condition",
          lambda db: db["t"].join(db["d"], on=(T.u == D.u) & (T.g < D.weight))
          .select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM t JOIN d ON t.u = d.u AND t.g < d.weight"),
        Q("j16", "the huge texts joined back",
          lambda db: db["o"].join(db["t"], on=O.id == T.id)
          .select(k=count(), s=T.big.length().sum(), p=(O.price + T.price).max()),
          "SELECT count(*), sum(length(big)), max(price + price) FROM t",
          wide=True),
        Q("j17", "three tables",
          lambda db: db["t"].join(db["d"], on=T.u == D.u).join(db["h"], on=T.hot == H.hot)
          .select(T.g, w=D.weight.sum(), m=H.hname.min(), k=count()).order_by(col.g).limit(50),
          "SELECT g, sum(weight), min(hname), count(*) FROM t JOIN d USING (u) JOIN h USING (hot) "
          "GROUP BY g ORDER BY g LIMIT 50"),
        Q("j18", "each row against the average of its group",
          lambda db: db["t"].join(db["o"].select(key=O.u, a=O.price.avg()), on=T.u == col.key)
          .where(T.price > col.a).select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(t.amount) FROM t JOIN (SELECT u, avg(price) a FROM t GROUP BY u) e "
          "ON t.u = e.u WHERE t.price > e.a"),
        Q("j19", "anti against half of itself",
          lambda db: db["t"].join(db["o"].where(O.g < 500), on=T.id == O.id, how="anti")
          .select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM t WHERE g >= 500"),
        Q("j20", "semi by a text",
          lambda db: db["t"].join(db["o"].where(O.price < 100000.0), on=T.name == O.name, how="semi")
          .select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM t WHERE name IN (SELECT name FROM t WHERE price < 100000)"),
    ]

    def totals(made, qid, text, sql, **more):
        """A window, and then totals over its column x."""
        return Q(qid, text, lambda db: db["t"].with_columns(x=made())
                 .select(k=col.x.count(), a=col.x.min(), b=col.x.max(), s=col.x.sum()), sql, **more)

    over = lambda expr: f"SELECT count(x), min(x), max(x), sum(x) FROM (SELECT {expr} x FROM t)"
    frame = min(10_000_000, n // 4)

    window = [
        Q("w01", "rank in the group of half the rows",
          lambda db: db["t"].select(T.id, T.hot, T.price, r=rank().over(T.hot, order_by=[T.price, T.id]))
          .where(col.r <= 3).order_by(col.hot, col.r).limit(50),
          "SELECT * FROM (SELECT id, hot, price, rank() OVER (PARTITION BY hot ORDER BY price, id) r FROM t) "
          "WHERE r <= 3 ORDER BY hot, r LIMIT 50"),
        Q("w02", "a number for every row",
          lambda db: db["t"].select(T.id, T.price, r=row_number().over(order_by=[T.price, T.id]))
          .where(col.r % (n // 20) == 0).order_by(col.r).limit(50),
          f"SELECT * FROM (SELECT id, price, row_number() OVER (ORDER BY price, id) r FROM t) "
          f"WHERE r % {n // 20} = 0 ORDER BY r LIMIT 50"),
        totals(lambda: T.amount.sum().over(T.u, order_by=[T.ts, T.id]), "w03", "running total in 11 million groups",
               over("sum(amount) OVER (PARTITION BY u ORDER BY ts, id)")),
        Q("w04", "against the average of its group",
          lambda db: db["t"].with_columns(a=T.price.avg().over(T.hot)).where(T.price > col.a)
          .select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM (SELECT amount, price, avg(price) OVER (PARTITION BY hot) a FROM t) "
          "WHERE price > a"),
        totals(lambda: T.id.previous().over(T.hot, order_by=[T.ts, T.id]), "w05", "the row before",
               over("lag(id) OVER (PARTITION BY hot ORDER BY ts, id)")),
        Q("w06", "the text after",
          lambda db: db["t"].with_columns(x=T.name.next().over(T.u, order_by=T.id))
          .select(k=col.x.count(), a=col.x.min(), b=col.x.max()),
          "SELECT count(x), min(x), max(x) FROM (SELECT lead(name) OVER (PARTITION BY u ORDER BY id) x FROM t)"),
        totals(lambda: dense_rank().over(T.g, order_by=T.amount), "w07", "dense rank",
               over("dense_rank() OVER (PARTITION BY g ORDER BY amount)")),
        totals(lambda: T.amount.sum().over(T.hot, order_by=[T.ts, T.id], last=1000), "w08", "the last 1,000 rows",
               over("sum(amount) OVER (PARTITION BY hot ORDER BY ts, id ROWS 999 PRECEDING)")),
        totals(lambda: T.u.max().over(order_by=T.id, last=100), "w09", "largest of the last 100 rows",
               over("max(u) OVER (ORDER BY id ROWS 99 PRECEDING)")),
        totals(lambda: T.amount.sum().over(order_by=[T.ts, T.id]), "w10", "one running total over all rows",
               over("sum(amount) OVER (ORDER BY ts, id)")),
        Q("w11", "quarters of each group",
          lambda db: db["t"].with_columns(x=buckets(4).over(T.g, order_by=[T.price, T.id]))
          .select(col.x, k=count(), total=T.amount.sum()).order_by(col.x),
          "SELECT x, count(*), sum(amount) FROM (SELECT amount, ntile(4) OVER (PARTITION BY g ORDER BY price, id) x "
          "FROM t) GROUP BY x ORDER BY x"),
        totals(lambda: T.id.first().over(T.u, order_by=[T.ts, T.id]), "w12", "the first of each group",
               over("first_value(id) OVER (PARTITION BY u ORDER BY ts, id)")),
        Q("w13", "rank in 17 million text groups",
          lambda db: db["t"].with_columns(x=rank().over(T.name, order_by=[T.price, T.id])).where(col.x == 1)
          .select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM (SELECT amount, rank() OVER (PARTITION BY name ORDER BY price, id) x "
          "FROM t) WHERE x = 1"),
        Q("w14", "the best row of each group",
          lambda db: db["t"].with_columns(x=row_number().over(T.u, order_by=[T.price.desc(), T.id]))
          .where(col.x == 1).select(k=count(), total=T.amount.sum()),
          "SELECT count(*), sum(amount) FROM (SELECT amount, row_number() OVER (PARTITION BY u "
          "ORDER BY price DESC, id) x FROM t) WHERE x = 1"),
        Q("w15", "the long text before",
          lambda db: db["t"].with_columns(x=T.pad.previous().over(T.hot, order_by=T.id))
          .select(k=col.x.count(), less=when(col.x < T.pad, 1).otherwise(0).sum()),
          f"SELECT count(x), sum(CASE WHEN x < p THEN 1 ELSE 0 END) FROM (SELECT {PAD} p, lag({PAD}) OVER "
          "(PARTITION BY hot ORDER BY id) x FROM t)", wide=True),
        totals(lambda: T.amount.sum().over(T.u), "w16", "a total on every row of its group",
               over("sum(amount) OVER (PARTITION BY u)")),
        Q("w17", "the huge text before",
          lambda db: db["t"].with_columns(x=T.big.previous().over(T.g, order_by=T.id))
          .select(k=col.x.count(), s=col.x.length().sum()),
          "SELECT count(x), sum(x) FROM (SELECT lag(length(big)) OVER (PARTITION BY g ORDER BY id) x FROM t)",
          wide=True),
        Q("w18", "largest long text of the last rows",
          lambda db: db["t"].with_columns(x=T.pad.max().over(order_by=[T.pad, T.id], last=frame))
          .select(k=count(), same=when(col.x == T.pad, 1).otherwise(0).sum()),
          wide=True, expect=lambda: [[n, n]],
          note=f"max over a frame of {frame:,} rows of 290 bytes; sorted by the same column, it is the row's own"),
        Q("w19", "distinct long texts of the last rows",
          lambda db: db["t"].with_columns(x=T.pad.count_distinct().over(order_by=T.id, last=frame))
          .select(k=count(), s=col.x.sum()),
          wide=True, expect=lambda: [[n, frame * (frame + 1) // 2 + (n - frame) * frame]],
          note=f"pad is different on every row, so the count over {frame:,} rows is the size of the frame"),
        Q("w20", "to_list of the last 10 rows",
          lambda db: db["t"].with_columns(x=T.id.to_list().over(T.hot, order_by=[T.ts, T.id], last=10))
          .select(k=count(), s=col.x.list_length().sum()),
          "SELECT count(*), sum(len(x)) FROM (SELECT list(id) OVER (PARTITION BY hot ORDER BY ts, id "
          "ROWS 9 PRECEDING) x FROM t)"),
    ]

    found = {"sort": sort, "group": group, "join": join, "window": window}[kind]
    assert len(found) == 20 and len({q.id for q in found}) == 20
    return found
