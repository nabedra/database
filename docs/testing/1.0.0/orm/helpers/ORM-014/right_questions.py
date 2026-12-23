"""100 right questions, each in both languages, written from the public documents. All must reach the server."""

RIGHT = []


def r(area, py, ts):
    RIGHT.append((f"R{len(RIGHT) + 1:03d}", area, py, ts))


def step(area, py_step, ts_step, end="explain"):
    """One step or chain after the orders table, then a request."""
    r(area, f"orders{py_step}.{end}()", f"await orders{ts_step}.{end}()")


def column(area, py_expr, ts_expr):
    """One calculation next to every column."""
    r(area, f"orders.with_columns(x={py_expr}).explain()", f"await orders.withColumns({{ x: {ts_expr} }}).explain()")


def total(area, py_expr, ts_expr):
    """One total for each country."""
    r(area, f"orders.select(Order.country, x={py_expr}).explain()",
      f"await orders.select({{ country: Order.country, x: {ts_expr} }}).explain()")


# where
step("where", '.where(Order.country == "ES")', '.where(Order.country.eq("ES"))')
step("where", ".where(Order.price > 10, Order.paid)", ".where(Order.price.gt(10), Order.paid)", "count")
step("where", '.where((Order.price > 10) | (Order.country == "ES"))',
     '.where(Order.price.gt(10).or(Order.country.eq("ES")))')
step("where", ".where(~Order.paid)", ".where(Order.paid.not())")
step("where", ".where(Order.day >= date(2026, 1, 1), Order.day < date(2027, 1, 1))",
     '.where(Order.day.ge("2026-01-01"), Order.day.lt("2027-01-01"))')
step("where", '.where(Order.country.is_in(["ES", "PT"]))', '.where(Order.country.isIn(["ES", "PT"]))')
step("where", '.where(Order.price.between(Decimal("5"), Decimal("50")))', '.where(Order.price.between("5", "50"))')
step("where", ".where(Order.note.is_null())", ".where(Order.note.isNull())")
step("where", ".where(~Order.note.is_null())", ".where(Order.note.isNull().not())")
step("where", '.where(Order.note.same_as("vip"))', '.where(Order.note.sameAs("vip"))')
step("where", ".where(Order.price > 22)", ".where(Order.price.gt(22))")
step("where", ".where(Order.quantity * Order.price >= 100)", ".where(Order.quantity.mul(Order.price).ge(100))")
step("where", ".where(Order.at >= datetime(2026, 1, 1, tzinfo=timezone.utc))",
     ".where(Order.at.ge(new Date(Date.UTC(2026, 0, 1))))")

# select
step("select", ".select(Order.id, Order.price)", ".select({ id: Order.id, price: Order.price })")
step("select", ".select(Order.country, revenue=Order.price.sum(), n=count())",
     ".select({ country: Order.country, revenue: Order.price.sum(), n: count() })")
step("select", ".select(revenue=Order.price.sum().fill_null(0), n=count())", ".select({ revenue: Order.price.sum().fillNull('0'), n: count() })")
step("select", ".select(month=Order.day.trunc(\"month\"), revenue=(Order.price * Order.quantity).sum())",
     '.select({ month: Order.day.trunc("month"), revenue: Order.price.mul(Order.quantity).sum() })')
step("select", ".select(Order.country, share=Order.price.sum() / count())",
     ".select({ country: Order.country, share: Order.price.sum().div(count()) })")
step("select", ".select(Order.country, total=Order.price.sum()).where(col.total > 100)",
     ".select({ country: Order.country, total: Order.price.sum() }).where(s => s.total.gt(100))")
r("select", """class Sales(Model):
    country = Order.country
    revenue = Order.price.sum()
orders.select(Sales).order_by(Sales.revenue.desc()).explain()""",
  """const Sales = shape({ country: Order.country, revenue: Order.price.sum() })
await orders.select(Sales).orderBy(s => s.revenue.desc()).explain()""")

# with_columns
step("with_columns", ".with_columns(gross=Order.price * Order.quantity)",
     ".withColumns({ gross: Order.price.mul(Order.quantity) })")
step("with_columns", ".with_columns(price=Order.price * 2)", ".withColumns({ price: Order.price.mul(2) })")
step("with_columns", ".with_columns(gross=Order.price * Order.quantity).where(col.gross > 100)",
     ".withColumns({ gross: Order.price.mul(Order.quantity) }).where(s => s.gross.gt(100))")

# join
step("join", ".join(customers, on=Order.customer_id == Customer.id)",
     ".join(customers, Order.customer_id.eq(Customer.id))")
for how in ("inner", "left", "right", "full", "semi", "anti"):
    step("join", f'.join(customers, on=Order.customer_id == Customer.id, how="{how}")',
         f'.join(customers, Order.customer_id.eq(Customer.id), "{how}")', "count")
step("join", '.join(customers, on="country")', '.join(customers, "country")')
step("join", ".join(customers, on=Order.customer_id == Customer.id).join(products, on=Order.product_id == Product.id)"
     ".select(Order.id, Customer.name, Product.title)",
     ".join(customers, Order.customer_id.eq(Customer.id)).join(products, Order.product_id.eq(Product.id))"
     ".select({ id: Order.id, name: Customer.name, title: Product.title })")
step("join", ".join(customers, on=(Order.customer_id == Customer.id) & (Order.day >= Customer.signup))",
     ".join(customers, Order.customer_id.eq(Customer.id).and(Order.day.ge(Customer.signup)))")
r("join", """Other = Order.alias()
orders.join(db.table(Other), on=Order.id == Other.id).explain()""",
  """const Other = alias(Order)
await orders.join(db.table(Other), Order.id.eq(Other.id)).explain()""")

# order_by, limit, distinct, union, explode
step("order_by", ".order_by(Order.price.desc(), Order.id)", ".orderBy(Order.price.desc(), Order.id)")
step("order_by", ".order_by(Order.note.desc(nulls_first=True))", '.orderBy(Order.note.desc({ nulls: "first" }))')
step("order_by", ".order_by(Order.price * Order.quantity)", ".orderBy(Order.price.mul(Order.quantity))")
step("limit", ".limit(10)", ".limit(10)")
step("limit", ".order_by(Order.price.desc()).limit(3, per=Order.country, skip=1)",
     ".orderBy(Order.price.desc()).limit(3, { per: Order.country, skip: 1 })")
step("limit", ".order_by(Order.day).limit(2, per=[Order.country, Order.paid])",
     ".orderBy(Order.day).limit(2, { per: [Order.country, Order.paid] })")
step("distinct", ".select(Order.country).distinct()", ".select({ country: Order.country }).distinct()")
r("union", "orders.where(Order.paid).union(orders.where(~Order.paid)).explain()",
  "await orders.where(Order.paid).union(orders.where(Order.paid.not())).explain()")
r("union", "orders.select(name=Order.country).union(customers.select(name=Customer.name)).distinct().explain()",
  "await orders.select({ name: Order.country }).union(customers.select({ name: Customer.name })).distinct().explain()")
step("explode", ".explode(Order.tags)", ".explode(s => s.tags)")
step("explode", ".explode(Order.tags).select(col.tags, n=count())",
     ".explode(s => s.tags).select(s => ({ tags: s.tags, n: count() }))")

# files
r("files", 'db.read("s3://raw/orders/*.parquet", Order).where(Order.price > 0).save("clean_orders", mode="replace")',
  'await db.read("s3://raw/orders/*.parquet", Order).where(Order.price.gt(0)).save("clean_orders", "replace")')
r("files", 'db.read("s3://raw/orders/*.csv", Order, bad_rows="skip").count()',
  'await db.read("s3://raw/orders/*.csv", Order, { badRows: "skip" }).count()')
r("files", 'db.read("s3://raw/orders/*", Order, format="json").explain()',
  'await db.read("s3://raw/orders/*", Order, { format: "json" }).explain()')
r("files", 'db.read("s3://raw/visits/*.json").select(col.page, visits=count()).explain()',
  'const raw = await db.read("s3://raw/visits/*.json")\nawait raw.select(s => ({ page: s.page, visits: count() })).explain()')
r("files", 'orders.load("s3://raw/2026-12-22.csv")', 'await orders.load("s3://raw/2026-12-22.csv")')
r("files", 'orders.load("s3://raw/orders/*.parquet", bad_rows="skip")',
  'await orders.load("s3://raw/orders/*.parquet", { badRows: "skip" })')
r("files", 'db.read("s3://raw/orders/*.csv", Order, bad_rows="keep").where(~col.bad_row.is_null()).count()',
  'await db.read("s3://raw/orders/*.csv", Order, { badRows: "keep" }).where(s => s.bad_row.isNull().not()).count()')

# save
r("save", 'orders.where(Order.paid).save("paid_orders")', 'await orders.where(Order.paid).save("paid_orders")')
r("save", 'orders.where(Order.paid).save("paid_orders", mode="append", job="2026-12-22")',
  'await orders.where(Order.paid).save("paid_orders", "append", { job: "2026-12-22" })')
r("save", 'orders.select(Order.country, revenue=Order.price.sum()).save("report", mode="merge")',
  'await orders.select({ country: Order.country, revenue: Order.price.sum() }).save("report", "merge")')

# numbers
column("numbers", "Order.price + Order.quantity", "Order.price.add(Order.quantity)")
column("numbers", "(Order.price - 1) * 2 / 3", "Order.price.sub(1).mul(2).div(3)")
column("numbers", "Order.quantity // 3 + Order.quantity % 3", "Order.quantity.floordiv(3).add(Order.quantity.mod(3))")
column("numbers", "abs(-Order.price).round(2)", "Order.price.neg().abs().round(2)")
column("numbers", "Order.discount.floor() + Order.discount.ceil() + Order.discount.sign()",
       "Order.discount.floor().add(Order.discount.ceil()).add(Order.discount.sign())")
column("numbers", "Order.discount.sqrt() + Order.discount.exp() + Order.discount.ln()",
       "Order.discount.sqrt().add(Order.discount.exp()).add(Order.discount.ln())")
column("numbers", "Order.discount.log10() + Order.discount.log2() + Order.discount.pow(2)",
       "Order.discount.log10().add(Order.discount.log2()).add(Order.discount.pow(2))")
column("numbers", "Order.discount.sin() + Order.discount.cos() + Order.discount.tan() + Order.discount.atan2(1.0)",
       "Order.discount.sin().add(Order.discount.cos()).add(Order.discount.tan()).add(Order.discount.atan2(1.0))")
column("numbers", "Order.price / Order.quantity.null_if(0)", "Order.price.div(Order.quantity.nullIf(0))")

# several columns, empty values
column("several", 'when(Order.price > 100, "big").otherwise("small")',
       'when(Order.price.gt(100), "big").otherwise("small")')
column("several", "when(Order.paid, Order.price).when(Order.quantity > 1, Order.price * 2).otherwise(0)",
       "when(Order.paid, Order.price).when(Order.quantity.gt(1), Order.price.mul(2)).otherwise(0)")
column("several", "greatest(Order.price, Order.quantity) - least(Order.price, Order.quantity)",
       "greatest(Order.price, Order.quantity).sub(least(Order.price, Order.quantity))")
column("several", 'concat(Order.country, "-", Order.id)', 'concat(Order.country, "-", Order.id)')
column("empty", 'Order.note.fill_null("none")', 'Order.note.fillNull("none")')
column("empty", "Order.price.optional()", "Order.price.optional()")

# text
column("text", "Order.country.lower().upper().title()", "Order.country.lower().upper().title()")
column("text", "Order.country.trim().trim_start().trim_end()", "Order.country.trim().trimStart().trimEnd()")
column("text", "Order.country.length() + Order.country.find(\"E\")", 'Order.country.length().add(Order.country.find("E"))')
column("text", 'Order.country.slice(0, 2).replace("E", "e")', 'Order.country.slice(0, 2).replace("E", "e")')
column("text", 'Order.note.split(",")', 'Order.note.split(",")')
step("text", '.where(Order.country.contains("E"), Order.country.starts_with("E"), Order.country.ends_with("S"))',
     '.where(Order.country.contains("E"), Order.country.startsWith("E"), Order.country.endsWith("S"))')
column("text", r'Order.note.extract(r"(\d+)").fill_null("")', r'Order.note.extract("(\\d+)").fillNull("")')
step("text", r'.where(Order.note.matches(r"^a.*z$"))', '.where(Order.note.matches("^a.*z$"))')
column("text", r'Order.note.replace_matches(r"\s+", " ")', r'Order.note.replaceMatches("\\s+", " ")')
column("text", 'Order.id.pad_start(8, "0").pad_end(10).repeat(2).reverse().sha256()',
       'Order.id.padStart(8, "0").padEnd(10).repeat(2).reverse().sha256()')

# dates
column("dates", 'Order.day.trunc("quarter")', 'Order.day.trunc("quarter")')
column("dates", 'Order.at.trunc_time("hour")', 'Order.at.truncTime("hour")')
column("dates", "Order.day.year() * 100 + Order.day.month() + Order.day.quarter() + Order.day.week()",
       "Order.day.year().mul(100).add(Order.day.month()).add(Order.day.quarter()).add(Order.day.week())")
column("dates", "Order.day.day() + Order.day.weekday() + Order.day.day_of_year()",
       "Order.day.day().add(Order.day.weekday()).add(Order.day.dayOfYear())")
column("dates", "Order.at.hour() + Order.at.minute() + Order.at.second()",
       "Order.at.hour().add(Order.at.minute()).add(Order.at.second())")
column("dates", "Order.day.add_days(30).add_months(1).last_day()", "Order.day.addDays(30).addMonths(1).lastDay()")
column("dates", "Order.day.days_until(date(2026, 12, 22)) + Order.day.months_until(Order.day.add_days(90))",
       'Order.day.daysUntil("2026-12-22").add(Order.day.monthsUntil(Order.day.addDays(90)))')
column("dates", "Order.at.add_seconds(60).seconds_until(Order.at)", "Order.at.addSeconds(60).secondsUntil(Order.at)")
column("dates", 'Order.at.in_zone("Europe/Madrid").format("yyyy-MM-dd HH:mm")',
       'Order.at.inZone("Europe/Madrid").format("yyyy-MM-dd HH:mm")')
column("dates", "Order.day + timedelta(days=7)", "Order.day.addDays(7)")

# conversions
column("convert", "Order.quantity.to_text()", "Order.quantity.toText()")
column("convert", 'Order.note.to_int(errors="null").fill_null(0)', 'Order.note.toInt({ errors: "null" }).fillNull(0)')
column("convert", "Order.quantity.to_float() + Order.quantity.to_decimal(12, 2).to_float()",
       "Order.quantity.toFloat().add(Order.quantity.toDecimal(12, 2).toFloat())")
column("convert", 'Order.note.to_bool(errors="null")', 'Order.note.toBool({ errors: "null" })')
column("convert", 'Order.note.to_date("dd/MM/yyyy", errors="null")', 'Order.note.toDate("dd/MM/yyyy", { errors: "null" })')
column("convert", "Order.note.to_timestamp()", "Order.note.toTimestamp()")

# lists and records
column("lists", "Order.tags.list_length()", "Order.tags.listLength()")
step("lists", '.where(Order.tags.list_contains("new"))', '.where(Order.tags.listContains("new"))')
column("lists", "Order.tags.list_get(0)", "Order.tags.listGet(0)")
column("lists", "Order.ship.field(Address.city)", 'Order.ship.field("city")')

# totals
total("totals", "Order.price.avg()", "Order.price.avg()")
total("totals", "Order.price.min()", "Order.price.min()")
total("totals", "Order.day.max()", "Order.day.max()")
total("totals", "Order.note.count()", "Order.note.count()")
total("totals", "Order.customer_id.count_distinct(error=0.01)", "Order.customer_id.countDistinct({ error: 0.01 })")
total("totals", "Order.price.percentile(0.5)", "Order.price.percentile(0.5)")
total("totals", "Order.price.stddev().fill_null(0) + Order.price.variance().fill_null(0)",
      "Order.price.stddev().fillNull(0).add(Order.price.variance().fillNull(0))")
total("totals", "Order.price.correlation(Order.quantity)", "Order.price.correlation(Order.quantity)")
total("totals", "Order.paid.any()", "Order.paid.any()")
total("totals", "Order.paid.all()", "Order.paid.all()")
total("totals", "Order.id.min_by(Order.price)", "Order.id.minBy(Order.price)")
total("totals", "Order.id.max_by(Order.price)", "Order.id.maxBy(Order.price)")
total("totals", "Order.id.to_list()", "Order.id.toList()")

# over
column("over", "rank().over(Order.country, order_by=Order.price.desc())",
       "rank().over({ per: Order.country, orderBy: Order.price.desc() })")
column("over", "dense_rank().over(order_by=Order.price)", "denseRank().over({ orderBy: Order.price })")
column("over", "row_number().over(Order.country, order_by=[Order.day, Order.id])",
       "rowNumber().over({ per: Order.country, orderBy: [Order.day, Order.id] })")
column("over", "buckets(4).over(order_by=Order.price)", "buckets(4).over({ orderBy: Order.price })")
column("over", "Order.price.previous().over(Order.country, order_by=Order.day)",
       "Order.price.previous().over({ per: Order.country, orderBy: Order.day })")
column("over", "Order.price.next(2, default=Decimal(0)).over(order_by=Order.day)",
       'Order.price.next(2, "0").over({ orderBy: Order.day })')
column("over", "Order.price.first().over(Order.country, order_by=Order.day)",
       "Order.price.first().over({ per: Order.country, orderBy: Order.day })")
column("over", "Order.price.last().over(Order.country, order_by=Order.day)",
       "Order.price.last().over({ per: Order.country, orderBy: Order.day })")
column("over", "Order.price / Order.price.sum().over(Order.country)",
       "Order.price.div(Order.price.sum().over({ per: Order.country }))")
column("over", "Order.price.sum().over(Order.country, order_by=Order.day, last=timedelta(days=7))",
       "Order.price.sum().over({ per: Order.country, orderBy: Order.day, last: { days: 7 } })")
column("over", "Order.price.avg().over(order_by=Order.day, last=3)",
       "Order.price.avg().over({ orderBy: Order.day, last: 3 })")
column("over", "count().over()", "count().over()")

# answers whose types are right about empty values
r("answer", """class Named(Model):
    id = Order.id
    name = Customer.name.optional()
orders.join(customers, on=Order.customer_id == Customer.id, how="left").select(Named).explain()""",
  """const Named = shape({ id: Order.id, name: Customer.name.optional() })
await orders.join(customers, Order.customer_id.eq(Customer.id), "left").select(Named).explain()""")
r("answer", """class Totals(Model):
    revenue = Order.price.sum().fill_null(0)
    orders = count()
orders.select(Totals).explain()""",
  """const Totals = shape({ revenue: Order.price.sum().fillNull(0), orders: count() })
await orders.select(Totals).explain()""")
r("answer", """class Best(Model):
    country = Order.country
    revenue = Order.price.sum()
class Placed(Model):
    country = Best.country
    place = rank().over(order_by=Best.revenue.desc())
orders.select(Best).select(Placed).where(Placed.place <= 3).explain()""",
  """const Best = shape({ country: Order.country, revenue: Order.price.sum() })
await orders.select(Best).select({ country: Best.country, place: rank().over({ orderBy: Best.revenue.desc() }) })
  .where(s => s.place.le(3)).explain()""")
