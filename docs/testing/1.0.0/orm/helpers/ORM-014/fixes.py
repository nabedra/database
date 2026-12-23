"""Each message's correction applied to its question, for sentence (2).

fix(id, py, ts) takes, for each language, a list of (old, new) replacements on the wrong question, or a string
with why nothing printed can be applied. The program then checks that every word of `new` is printed in the
message or was already in the question, and runs the result.

`other` names the languages where the printed correction, applied as it is, asks something else than the
wrong question evidently meant. A question counts for (2) when the result is accepted and is not in `other`.
"""

FIXES = {}


def fix(id, py, ts, other=()):
    FIXES[id] = {"python": py, "typescript": ts, "other": other}


def both(id, old, new, other=()):
    fix(id, [(old, new)], [(old, new)], other)


NONE = "the message prints no correction"

both("W01", "contry", "country")
fix("W02", [("== 5", '== "5"')], [("eq(5)", 'eq("5")')])
fix("W05", [("where(Order.price)", "where(Order.price > 0)")], [("where(Order.price)", "where(Order.price.gt(0))")])
fix("W06", [("Order.note == None", "Order.note.is_null()")], [("Order.note.eq(null)", "Order.note.isNull()")])
fix("W07", [(".where(Order.price.sum() > 100)", ".select(total=Order.price.sum()).where(col.total > 100)")],
    [(".where(Order.price.sum().gt(100))", ".select({ total: Order.price.sum() }).where(s => s.total.gt(100))")])
fix("W08", [("Order.price > 10 and Order.paid", "(Order.price > 10) & Order.paid")],
    [("Order.price.gt(10) & Order.paid", 's => s.country.eq("ES")')], other=("typescript",))
fix("W10", [('"price > 10"', "col.price > 10")], [('"price > 10"', "s => s.price.gt(10)")])
fix("W11", "names the table to join, but not how", "names the table to join, but not how")
fix("W12", [('isin("ES", "PT")', 'is_in(["ES", "PT"])')], [('isin("ES", "PT")', 'isIn(["ES", "PT"])')])
fix("W13", [("filter(", "where(")], [("filter(", "where(")])
fix("W14", [("[1, 2]", '["1", "2"]')], [("[1, 2]", '["1", "2"]')])
fix("W17", [('Order.country in ["ES", "PT"]', 'Order.country.is_in(["ES", "PT"])')],
    [('["ES", "PT"].includes(Order.country)', 'Order.country.eq("ES")')], other=("typescript",))

both("S01", "prise", "price")
both("S02", "quantty", "quantity")
fix("S04", [("Order.price / Order.price.sum()", "Order.price / Order.price.sum().over()")],
    [("div(Order.price.sum())", "div(Order.price.sum().over())")])
fix("S06", [("select(Order.price * 2)", "select(total=Order.price * 2)")],
    [("select(Order.price.mul(2))", "select({ total: Order.price.sum() })")], other=("typescript",))
fix("S07", [('"country", "price"', "col.country, col.price")],
    [('select("country", "price")', "select({ total: Order.country.sum() })")])
fix("S08",
    [("select(total=Order.price.sum(), place=rank().over(order_by=Order.price))",
      "select(total=Order.price.sum()).select(col.total, place=rank().over(order_by=Order.price))")],
    [("select({ total: Order.price.sum(), place: rank().over({ orderBy: Order.price }) })",
      "select({ total: Order.price.sum() }).select(s => ({ total: s.total, place: rank().over({ orderBy: Order.price }) }))")])
fix("S10", [("select(Order.country, Order.quantity)", "select(Order.country, Order.quantity, Order.price)")],
    [("quantity: Order.quantity })", "quantity: Order.quantity, price: Order.price })")])
both("S11", "revnue", "revenue")
fix("S12", [(".groupBy(Order.country)\n    .count()", ".select(country=Order.country, total=count())\n    .count()")],
    [(".groupBy(Order.country)\n  .count()", ".select({ country: Order.country, total: count() })\n  .count()")])
fix("S14", [('withColumn("total", ', "with_columns(total=")],
    [('withColumn("total", Order.price.mul(Order.quantity))', "withColumns({ total: Order.price.mul(Order.quantity) })")])
fix("S15", NONE, NONE)

fix("C01", [("total=Order.price.sum()", "total=Order.price.sum().over()")],
    [("total: Order.price.sum()", "total: Order.price.sum().over()")])
fix("C03", "lists the columns, but not that gross needs a step of its own",
    "shows column.mul(2) without saying which column or that gross needs a step of its own")

fix("J01", [('on="customer_id"', "on=Order.customer_id == Customer.id")],
    # The message names the tables; the program's models are Order and Customer.
    [('"customer_id"', "Order.customer_id.eq(Customer.id)")])
fix("J02", [("Customer.score", "Customer.score.to_text()")], [("Customer.score", "Customer.score.toText()")])
fix("J03", [('how="outer"', 'how="full"')], [('"outer"', '"full"')])
fix("J05", NONE, "asks for column.eq(value), without saying that join() needs a second argument")
fix("J06", [("join(customers", "join(products")], [("join(customers", "join(products")])
fix("J09", [("col.country", "Order.country")], [("s.country", "Order.country")])
fix("J10", "asks whether Customer was joined, and it was", "asks whether customers was joined, and it was")

fix("O01", "lists all columns and suggests none", "lists all columns and suggests none")
fix("O02", [('order_by("price")', "order_by(col.price)")], [('orderBy("price")', "orderBy(s => s.price)")])
fix("O03", NONE, [("orderBy(Order.price, { ascending: false })", "orderBy(s => s.price.desc())")])
fix("O04", [("revenue=Order.price.sum())", "revenue=Order.price.sum(), price=Order.price)")],
    [("revenue: Order.price.sum() })", "revenue: Order.price.sum(), price: Order.price })")],
    other=("python", "typescript"))
fix("O06", [('sort_values("price")', "order_by(Order.price)")], "lists the methods and suggests none")

both("L01", "limit(-1)", "limit(10)")
both("L03", "contry", "country")
fix("L05", NONE, [("offset", "skip")])
both("L06", "head(10)", "limit(5)", other=("python", "typescript"))

fix("D01", NONE, "no error at all")
fix("D02", [('dropDuplicates(["country"])', "distinct()")], [('dropDuplicates(["country"])', "distinct()")],
    other=("python", "typescript"))

fix("U01", [("union(orders.select(Order.country))", "union(orders.select(Order.country, Order.price))")],
    [("union(orders.select({ country: Order.country }))",
      "union(orders.select({ country: Order.country, price: Order.price }))")])
fix("U02", [("union(orders.select(Order.price, Order.country))", "union(orders.select(Order.country, Order.price))")],
    "no error at all")
fix("U03", [("union(Order)", "union(db.table(Order))")], [("union(Order)", "union(db.table(Order))")])

fix("E03", [('explode("tags")', "explode(col.tags)")], [('explode("tags")', "explode(s => s.tags)")])
fix("E04", [("select(Order.id, Order.country)", "select(Order.id, Order.country, Order.tags)")],
    "says which columns are there, but not to add tags to the select() before")

both("F01", "contry", "country")
fix("F02", [('data.txt", Order', 'data.txt", Order, format="csv"')],
    [('data.txt", Order', 'data.txt", Order, { format: "csv" }')])
fix("F04", [('bad_rows="ignore"', 'bad_rows="skip"')], [('"ignore"', '"skip"')])
fix("F05", [("col.pge", "col.page")], [("s.pge", "s.page")])
fix("F06", "no error at all", "no error at all")
fix("F08", [('bad_rows="keep"', 'bad_rows="skip"')], [('"keep"', '"skip"')])

fix("V01", [('mode="overwrite"', 'mode="replace"')], [('"overwrite"', '"replace"')])
both("V03", "best countries", "best_countries")
fix("V04", [("job=123", 'job="2026-12-22"')], [("job: 123", 'job: "2026-12-22"')])
both("V05", 'saveAsTable("paid_orders")', 'save("paid_orders")')
fix("V06", [('.save("enriched")', '.select(Order.id, customer_id=Customer.id).save("enriched")')],
    [('.save("enriched")', '.select({ id: Order.id, customer_id: Customer.id }).save("enriched")')])

fix("N01", [("Order.country.sum()", "Order.country.to_decimal(12, 2).sum()")],
    [("Order.country.sum()", "Order.country.toDecimal(12, 2).sum()")])
fix("N03", [("date(2026, 12, 22) - Order.day", "Order.day.days_until(date(2026, 12, 22))")],
    [('Order.day.sub("2026-12-22")', 'Order.day.daysUntil("2026-12-22")')])

fix("M01", [('when(Order.price, "big")', 'when(Order.price > 0, "big")')],
    [('when(Order.price, "big")', 'when(Order.price.gt(0), "big")')])
both("M02", "otherwise(0)", 'otherwise("0")')
fix("M04", [("Order.quantity)", "Order.quantity.to_text())")], [("Order.quantity)", "Order.quantity.toText())")])
both("M05", "(0)", '("0")')
fix("M07", [('fillna("")', 'fill_null("")')], [('fillna("")', 'fillNull("")')])

fix("T01", [("Order.quantity.lower()", "Order.quantity.to_text().lower()")],
    [("Order.quantity.lower()", "Order.quantity.toText().lower()")])
fix("T02", [("contains(5)", 'contains("5")')], [("contains(5)", 'contains("5")')])
fix("T03", [("startswith(", "starts_with(")], [("startswith(", "startsWith(")])
both("T04", "substring(1, 2)", "slice(1, 2)", other=("python", "typescript"))

fix("A01", [("Order.country.year()", "Order.country.to_date().year()")],
    [("Order.country.year()", "Order.country.toDate().year()")])
both("A02", '"months"', '"month"')
fix("A04", [('trunc("hour")', 'trunc_time("hour")')], [('trunc("hour")', 'truncTime("hour")')])
both("A05", '"%Y-%m"', '"yyyy-MM-dd HH:mm:ss"', other=("python", "typescript"))
fix("A07", [("datediff(", "days_until(")], [("datediff(", "daysUntil(")])

fix("K01", [("to_decimal(2, 4)", "to_decimal(12, 2)")], [("toDecimal(2, 4)", "toDecimal(12, 2)")])
fix("K02", [('cast("int")', "to_int()")], [('cast("int")', "toInt()")])
fix("K04", [('errors="ignore"', 'errors="null"')], [('errors: "ignore"', 'errors: "null"')])

both("R02", "(5)", '("5")')
both("R03", '"cty"', '"city"')
fix("R04", "lists 98 methods and suggests none", [("size()", "listLength()")])

fix("G01", [("Order.day.avg()", "Order.day.year().avg()")], [("Order.day.avg()", "Order.day.year().avg()")])
both("G02", "percentile(50)", "percentile(0.5)")
fix("G03", NONE, [("count(Order.id)", "Order.id.count()")])
fix("G04", [("mean()", "avg()")], [("mean()", "avg()")])
fix("G05", [("nunique()", "count_distinct()")], [("nunique()", "countDistinct()")])

fix("X01", [("rank())", "rank().over(order_by=Order.price))")],
    [("place: rank() })", "place: rank().over({ orderBy: Order.price }) })")])
fix("X02", [("over(Order.country)", "over(Order.country, order_by=Order.price)")],
    [("over({ per: Order.country })", "over({ per: Order.country, orderBy: Order.price })")])
fix("X03", [("previous()", "previous().over(order_by=Order.day)")],
    [("previous()", "previous().over({ orderBy: Order.day })")])
fix("X04", [("lag(1)", "previous(1)")], [("lag(1)", "previous(1)")])
fix("X05", [('order_by="day"', "order_by=col.d")], [('orderBy: "day"', "orderBy: s => s.day")])
fix("X06", NONE, [("partitionBy:", "per:")])
fix("X08",
    [(".where(rank().over(Order.country, order_by=Order.price) <= 3)",
      ".select(Order.id, place=rank().over(Order.country, order_by=Order.price)).where(col.place <= 3)")],
    [(".where(rank().over({ per: Order.country, orderBy: Order.price }).le(3))",
      ".select({ id: Order.id, place: rank().over({ per: Order.country, orderBy: Order.price }) }).where(s => s.place.le(3))")])

fix("Y01", [("name = Customer.name", "name = Customer.name.optional()")],
    [("name: Customer.name,", "name: Customer.name.optional(),")])
fix("Y02", [("revenue = Order.price.sum()", "revenue = Order.price.sum().optional()")],
    [("revenue: Order.price.sum(),", "revenue: Order.price.sum().optional(),")])
fix("Y03", [("price = Order.price", "price = Order.price.optional()")],
    [("price: Order.price,", "price: Order.price.optional(),")])

fix("J08", [(".join(orders, on=Order.id == Order.customer_id)", ".join(db.table(Order.alias()), on=Order.id == Order.alias().customer_id)")],
    [(".join(orders, Order.id.eq(Order.customer_id))", ".join(db.table(alias(Order)), Order.id.eq(alias(Order).customer_id))")])
fix("S13", [("agg(Order.paid, total=", "select(Order.paid, total=")], [("agg({ paid:", "select({ paid:")])
fix("S17", [('select(Order.paid, Order.price.sum().alias("total"))', "select(Order.paid, total=Order.price.sum())")],
    [('x: Order.price.sum().alias("total")', "total: Order.price.sum()")])
fix("N02", [("Order.country + 1", 'concat(Order.country, "1")')], [("Order.country.add(1)", 'concat(Order.country, "1")')])

# ---------------------------------------------------------------- the questions added for the second run
fix("W16", [('"low", "high"', 'Decimal("10.00"), Decimal("10.00")')], [('"low", "high"', '"10.00", "10.00"')])
fix("S09", [("select()", "select(Order.country)")], [("select({})", "select({ total: Order.price.sum() })")])
fix("S16", [('withColumnRenamed("price", "amount")', "select(amount=Order.price)")],
    [('withColumnRenamed("price", "amount")', "select({ amount: Order.price })")], other=("python", "typescript"))
fix("C02", NONE, [("withColumns(Order.price.mul(2))", "withColumns({ total: Order.price.mul(2) })")])
fix("J11", [("on=[Order.customer_id, Customer.id])", "on=Order.customer_id == Customer.id).select(Order.id)")],
    [("[Order.customer_id, Customer.id])", 's => s.country.eq("ES")).select({ id: Order.id })')], other=("typescript",))
fix("O05", [(".order_by(Order.price.sum().desc())", ".select(total=Order.price.sum()).order_by(col.total.desc())")],
    [(".orderBy(Order.price.sum().desc())", ".select({ total: Order.price.sum() }).orderBy(s => s.total.desc())")])
fix("L04", [(".limit(3, per=Order.price.sum())", ".select(total=Order.price.sum()).limit(3, per=col.total)")],
    [(".limit(3, { per: Order.price.sum() })", ".select({ total: Order.price.sum() }).limit(3, { per: s => s.total })")])
fix("U04", [("union([orders, orders])", "union(db.table(Order))")], [("union([orders, orders])", "union(db.table(orders))")],
    other=("python", "typescript"))
fix("F03", [('format="excel"', 'format="parquet"')], [('"excel"', '"parquet"')])
fix("F07", [('db.read(Order, "s3://raw/orders/*.parquet")', 'db.read("s3://raw/orders/*.parquet")')],
    # Without a model the answer has to be awaited in TypeScript.
    [('db.read(Order, "s3://raw/orders/*.parquet")', 'await db.read("s3://raw/orders/*.parquet")')])
fix("F09", NONE, NONE)
both("N04", '.round("2")', ".round(1)", other=("python", "typescript"))
fix("N05", [("abs(Order.country)", "abs(Order.country.to_decimal(12, 2))")],
    [("Order.country.abs()", "Order.country.toDecimal(12, 2).abs()")])
fix("M06", [('null_if("0")', "null_if(0)")], [('nullIf("0")', "nullIf(10)")], other=("typescript",))
fix("T05", NONE, [("split()", 'split(" ")')])
fix("T06", "no error at all", "no error at all")
fix("A06", "no error at all", "no error at all")
fix("A08", [('add_days("30")', "add_days(30)")], [('addDays("30")', "addDays(10)")], other=("typescript",))
fix("K03", [("to_date()", "to_text().to_date()")], [("toDate()", "toTimestamp().toDate()")])
fix("G06", [("Order.country.any()", '(Order.country == "ES").any()')],
    [("Order.country.any()", 'Order.country.eq("ES").any()')])
fix("G07", [("correlation(Order.country)", "correlation(Order.country.to_decimal(12, 2))")],
    [("correlation(Order.country)", "correlation(Order.country.toDecimal(12, 2))")])
both("X10", "buckets(0)", "buckets(1)")

fix("Z01", [('merge(customers, on="country")', 'join(customers, on="country")')],
    [('merge(customers, "country")', 'join(customers, "country")')])
fix("Z02", [(".sort(", ".order_by(")], [(".sort(", ".orderBy(")])
both("Z03", "rlike(", "matches(")
fix("Z04", [("Order.note.isNotNull()", "~Order.note.is_null()")], [("isNotNull()", "isNull().not()")])
fix("Z05", [("approx_count_distinct()", "count_distinct(error=0.01)")], [("approxCountDistinct()", "countDistinct()")])
fix("Z06", "lists the methods and suggests none", [("quantile(0.5)", "percentile(0.5)")])
fix("Z07", "lists the methods and suggests none", [("dt.year", "lt().year")])
fix("Z08", [("collect_list()", "to_list()")], "suggests none")
fix("Z09", NONE, [("limit()", "limit(10)")])
fix("Z10", [('== "new"', '== ["new"]')], 'says "Use a column that is a list", and it is one', other=("python",))
fix("Z11", [("Order.paid.sum()", "Order.paid.to_int().sum()")], [("Order.paid.sum()", "Order.paid.toInt().sum()")])
fix("Z12", NONE, [('replace("E")', 'replace("E", "")')])
fix("Z13", [("Order.day.in_zone", "Order.day.to_timestamp().in_zone")], [("Order.day.inZone", "Order.day.toTimestamp().inZone")])
fix("Z14", [('Order.country.field("city")', 'Order.ship.field("city")')], [('Order.country.field("city")', 'Order.ship.field("city")')])
fix("Z15", [("list_get(-1)", "list_get(Order.tags.list_length() - 1)")], [("listGet(-1)", "listGet(Order.tags.listLength().sub(1))")])
fix("Z16", NONE, "asks whether a variable is misspelled")
fix("Z17", NONE, [(".save()", '.save("best_countries")')])
fix("Z18", [("where(Order.price.desc())", 'where(col.country == "ES")')], [("where(Order.price.desc())", 'where(s => s.country.eq("ES"))')],
    other=("python", "typescript"))
fix("Z19", [("where()", "where(Order.price > 10)")], [("where()", "where(s => s.price.gt(10))")])
fix("Z20", [("order_by()", "order_by(Order.price.desc())")], [("orderBy()", "orderBy(s => s.price.desc())")])
fix("Z21", NONE, [("percentile()", "percentile(0.5)")])
fix("Z22", [("Order.country.add_months", "Order.country.to_date().add_months")],
    [("Order.country.addMonths", "Order.country.toDate().addMonths")])
fix("Z23", "no error at all", "no error at all")

# The programs generate.py writes for these.
FIXED = {"python": {}, "typescript": {}}


def _apply(namespace):
    for id, _area, _spark, _names, py, ts in namespace["WRONG"]:
        if id not in FIXES:
            continue
        for language, code in (("python", py), ("typescript", ts)):
            made = FIXES[id][language]
            if isinstance(made, str):
                continue
            code = "\n".join(line[1:] if line.startswith("!") else line for line in code.split("\n"))
            for old, new in made:
                assert old in code, (id, language, old)
                code = code.replace(old, new, 1)
            FIXED[language][id] = code


_wrong = {}
exec((__import__("pathlib").Path(HERE) / "wrong_questions.py").read_text(), _wrong)
_apply(_wrong)
