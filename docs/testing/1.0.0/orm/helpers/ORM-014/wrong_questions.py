"""Wrong questions, each one in both languages. A line that starts with "!" has the mistake. 100 count: see the end.

A tuple is (id, area, pyspark_or_pandas_name, names, python, typescript). `names` are the columns or
steps that the message has to name at least one of; they were fixed before any message was seen.
"""

WRONG = []


def q(id, area, names, py, ts, spark=False):
    WRONG.append((id, area, spark, names, py, ts))


# ---------------------------------------------------------------- where and comparisons
q("W01", "where", ["contry"],
  '''(orders
!    .where(Order.contry == "ES")
    .collect())''',
  '''await orders
!  .where(Order.contry.eq("ES"))
  .collect()''')

q("W02", "compare", ["country"],
  '''(orders
    .where(Order.day >= date(2026, 1, 1))
!    .where(Order.country == 5)
    .collect())''',
  '''await orders
  .where(Order.day.ge("2026-01-01"))
!  .where(Order.country.eq(5))
  .collect()''')

q("W03", "compare", ["day"],
  '''(orders
!    .where(Order.day >= 20260101)
    .collect())''',
  '''await orders
!  .where(Order.day.ge(20260101))
  .collect()''')

q("W04", "compare", ["price"],
  '''(orders
!    .where(Order.price > "ten")
    .collect())''',
  '''await orders
!  .where(Order.price.gt("ten"))
  .collect()''')

q("W05", "where", ["price", "where"],
  '''(orders
!    .where(Order.price)
    .collect())''',
  '''await orders
!  .where(Order.price)
  .collect()''')

q("W06", "compare", ["note"],
  '''(orders
!    .where(Order.note == None)
    .collect())''',
  '''await orders
!  .where(Order.note.eq(null))
  .collect()''')

q("W07", "where", ["price", "where", "sum"],
  '''(orders
!    .where(Order.price.sum() > 100)
    .collect())''',
  '''await orders
!  .where(Order.price.sum().gt(100))
  .collect()''')

q("W08", "logic", ["where", "price", "paid", "&"],
  '''(orders
!    .where(Order.price > 10 and Order.paid)
    .collect())''',
  '''await orders
!  .where(Order.price.gt(10) & Order.paid)
  .collect()''')

q("W10", "where", ["where"],
  '''(orders
!    .where("price > 10")
    .collect())''',
  '''await orders
!  .where("price > 10")
  .collect()''')

q("W11", "where", ["Customer", "country"],
  '''(orders
    .where(Order.paid)
!    .where(Customer.country == "ES")
    .collect())''',
  '''await orders
  .where(Order.paid)
!  .where(Customer.country.eq("ES"))
  .collect()''')

q("W12", "compare", ["isin"],
  '''(orders
!    .where(Order.country.isin("ES", "PT"))
    .collect())''',
  '''await orders
!  .where(Order.country.isin("ES", "PT"))
  .collect()''', spark=True)

q("W13", "where", ["filter"],
  '''(orders
!    .filter(Order.price > 10)
    .collect())''',
  '''await orders
!  .filter(Order.price.gt(10))
  .collect()''', spark=True)

q("W14", "compare", ["country", "is_in", "isIn"],
  '''(orders
!    .where(Order.country.is_in([1, 2]))
    .collect())''',
  '''await orders
!  .where(Order.country.isIn([1, 2]))
  .collect()''')

q("W15", "compare", ["country", "is_in", "isIn"],
  '''(orders
!    .where(Order.country.is_in("ES"))
    .collect())''',
  '''await orders
!  .where(Order.country.isIn("ES"))
  .collect()''')

q("W16", "compare", ["price", "between"],
  '''(orders
!    .where(Order.price.between("low", "high"))
    .collect())''',
  '''await orders
!  .where(Order.price.between("low", "high"))
  .collect()''')

q("W17", "compare", ["country", "in", "is_in", "isIn", "where"],
  '''(orders
!    .where(Order.country in ["ES", "PT"])
    .collect())''',
  '''await orders
!  .where(["ES", "PT"].includes(Order.country))
  .collect()''')

q("W18", "compare", ["paid"],
  '''(orders
!    .where(Order.paid == "yes")
    .collect())''',
  '''await orders
!  .where(Order.paid.eq("yes"))
  .collect()''')

# ---------------------------------------------------------------- select
q("S01", "select", ["prise"],
  '''(orders
!    .select(Order.country, Order.prise)
    .collect())''',
  '''await orders
!  .select({ country: Order.country, price: Order.prise })
  .collect()''')

q("S02", "select", ["quantty"],
  '''(orders
    .select(
        Order.country,
!        units=Order.quantty.sum(),
        orders=count(),
    )
    .collect())''',
  '''await orders
  .select({
    country: Order.country,
!    units: Order.quantty.sum(),
    orders: count(),
  })
  .collect()''')

q("S03", "totals", ["price", "sum"],
  '''(orders
!    .select(total=Order.price.sum().sum())
    .collect())''',
  '''await orders
!  .select({ total: Order.price.sum().sum() })
  .collect()''')

q("S04", "select", ["price", "share"],
  '''(orders
    .select(
        Order.country,
!        share=Order.price / Order.price.sum(),
    )
    .collect())''',
  '''await orders
  .select({
    country: Order.country,
!    share: Order.price.div(Order.price.sum()),
  })
  .collect()''')

q("S06", "select", ["price", "select", "mul"],
  '''(orders
!    .select(Order.price * 2)
    .collect())''',
  '''await orders
!  .select(Order.price.mul(2))
  .collect()''')

q("S07", "select", ["country", "select"],
  '''(orders
!    .select("country", "price")
    .collect())''',
  '''await orders
!  .select("country", "price")
  .collect()''')

q("S08", "select", ["select", "over", "total", "place"],
  '''(orders
!    .select(total=Order.price.sum(), place=rank().over(order_by=Order.price))
    .collect())''',
  '''await orders
!  .select({ total: Order.price.sum(), place: rank().over({ orderBy: Order.price }) })
  .collect()''')

q("S09", "select", ["select"],
  '''(orders
    .where(Order.paid)
!    .select()
    .collect())''',
  '''await orders
  .where(Order.paid)
!  .select({})
  .collect()''')

q("S10", "select", ["price"],
  '''(orders
    .select(Order.country, Order.quantity)
!    .where(Order.price > 1)
    .collect())''',
  '''await orders
  .select({ country: Order.country, quantity: Order.quantity })
!  .where(Order.price.gt(1))
  .collect()''')

q("S11", "select", ["revnue"],
  '''(orders
    .select(Order.country, revenue=Order.price.sum())
!    .where(col.revnue > 100)
    .collect())''',
  '''await orders
  .select({ country: Order.country, revenue: Order.price.sum() })
!  .where(s => s.revnue.gt(100))
  .collect()''')

q("S12", "select", ["group_by", "groupBy"],
  '''(orders
!    .groupBy(Order.country)
    .count())''',
  '''await orders
!  .groupBy(Order.country)
  .count()''', spark=True)

q("S13", "select", ["agg"],
  '''(orders
!    .agg(Order.paid, total=Order.price.sum())
    .collect())''',
  '''await orders
!  .agg({ paid: Order.paid, total: Order.price.sum() })
  .collect()''', spark=True)

q("S14", "with_columns", ["withColumn"],
  '''(orders
!    .withColumn("total", Order.price * Order.quantity)
    .collect())''',
  '''await orders
!  .withColumn("total", Order.price.mul(Order.quantity))
  .collect()''', spark=True)

q("S15", "select", ["drop"],
  '''(orders
!    .drop("note")
    .collect())''',
  '''await orders
!  .drop("note")
  .collect()''', spark=True)

q("S16", "select", ["withColumnRenamed"],
  '''(orders
!    .withColumnRenamed("price", "amount")
    .collect())''',
  '''await orders
!  .withColumnRenamed("price", "amount")
  .collect()''', spark=True)

q("S17", "totals", ["alias"],
  '''(orders
!    .select(Order.paid, Order.price.sum().alias("total"))
    .collect())''',
  '''await orders
!  .select({ paid: Order.paid, x: Order.price.sum().alias("total") })
  .collect()''', spark=True)

q("C01", "with_columns", ["total", "with_columns", "withColumns", "price"],
  '''(orders
!    .with_columns(total=Order.price.sum())
    .collect())''',
  '''await orders
!  .withColumns({ total: Order.price.sum() })
  .collect()''')

q("C02", "with_columns", ["with_columns", "withColumns", "price", "mul"],
  '''(orders
!    .with_columns(Order.price * 2)
    .collect())''',
  '''await orders
!  .withColumns(Order.price.mul(2))
  .collect()''')

q("C03", "with_columns", ["gross"],
  '''(orders
!    .with_columns(gross=Order.price * Order.quantity, net=col.gross * 2)
    .collect())''',
  '''await orders
!  .withColumns({ gross: Order.price.mul(Order.quantity), net: s => s.gross.mul(2) })
  .collect()''')

# ---------------------------------------------------------------- join
q("J01", "join", ["customer_id"],
  '''(orders
!    .join(customers, on="customer_id")
    .select(Order.id, Order.price)
    .collect())''',
  '''await orders
!  .join(customers, "customer_id")
  .select({ id: Order.id, price: Order.price })
  .collect()''')

q("J02", "join", ["customer_id", "score"],
  '''(orders
!    .join(customers, on=Order.customer_id == Customer.score)
    .select(Order.id, Order.price)
    .collect())''',
  '''await orders
!  .join(customers, Order.customer_id.eq(Customer.score))
  .select({ id: Order.id, price: Order.price })
  .collect()''')

q("J03", "join", ["outer", "join"],
  '''(orders
!    .join(customers, on=Order.customer_id == Customer.id, how="outer")
    .select(Order.id, Order.price)
    .collect())''',
  '''await orders
!  .join(customers, Order.customer_id.eq(Customer.id), "outer")
  .select({ id: Order.id, price: Order.price })
  .collect()''')

q("J04", "join", ["left_outer", "join"],
  '''(orders
!    .join(customers, on=Order.customer_id == Customer.id, how="left_outer")
    .collect())''',
  '''await orders
!  .join(customers, Order.customer_id.eq(Customer.id), "left_outer")
  .collect()''')

q("J05", "join", ["join"],
  '''(orders
!    .join(customers)
    .select(Order.id, Order.price)
    .collect())''',
  '''await orders
!  .join(customers)
  .select({ id: Order.id, price: Order.price })
  .collect()''')

q("J06", "join", ["Product", "id", "join"],
  '''(orders
!    .join(customers, on=Order.product_id == Product.id)
    .select(Order.id, Order.price)
    .collect())''',
  '''await orders
!  .join(customers, Order.product_id.eq(Product.id))
  .select({ id: Order.id, price: Order.price })
  .collect()''')

q("J07", "join", ["join"],
  '''(orders
!    .join(Customer, on=Order.customer_id == Customer.id)
    .collect())''',
  '''await orders
!  .join(Customer, Order.customer_id.eq(Customer.id))
  .collect()''')

q("J08", "join", ["join", "alias", "orders", "Order"],
  '''(orders
!    .join(orders, on=Order.id == Order.customer_id)
    .select(Order.id, Order.price)
    .collect())''',
  '''await orders
!  .join(orders, Order.id.eq(Order.customer_id))
  .select({ id: Order.id, price: Order.price })
  .collect()''')

q("J09", "join", ["country"],
  '''(orders
    .join(customers, on=Order.customer_id == Customer.id)
!    .select(col.country, col.price)
    .collect())''',
  '''await orders
  .join(customers, Order.customer_id.eq(Customer.id))
!  .select(s => ({ country: s.country, price: s.price }))
  .collect()''')

q("J10", "join", ["name"],
  '''(orders
    .join(customers, on=Order.customer_id == Customer.id, how="semi")
!    .select(Order.id, Customer.name)
    .collect())''',
  '''await orders
  .join(customers, Order.customer_id.eq(Customer.id), "semi")
!  .select({ id: Order.id, name: Customer.name })
  .collect()''')

q("J11", "join", ["join", "id", "customer_id"],
  '''(orders
!    .join(customers, on=[Order.customer_id, Customer.id])
    .collect())''',
  '''await orders
!  .join(customers, [Order.customer_id, Customer.id])
  .collect()''')

# ---------------------------------------------------------------- order_by
q("O01", "order_by", ["pirce"],
  '''(orders
    .where(Order.paid)
!    .order_by(Order.pirce.desc())
    .collect())''',
  '''await orders
  .where(Order.paid)
!  .orderBy(Order.pirce.desc())
  .collect()''')

q("O02", "order_by", ["price", "order_by", "orderBy"],
  '''(orders
!    .order_by("price")
    .collect())''',
  '''await orders
!  .orderBy("price")
  .collect()''')

q("O03", "order_by", ["order_by", "orderBy", "price"],
  '''(orders
!    .order_by(Order.price, ascending=False)
    .collect())''',
  '''await orders
!  .orderBy(Order.price, { ascending: false })
  .collect()''')

q("O04", "order_by", ["price"],
  '''(orders
    .select(Order.country, revenue=Order.price.sum())
!    .order_by(Order.price.desc())
    .collect())''',
  '''await orders
  .select({ country: Order.country, revenue: Order.price.sum() })
!  .orderBy(Order.price.desc())
  .collect()''')

q("O05", "order_by", ["price", "sum", "order_by", "orderBy"],
  '''(orders
!    .order_by(Order.price.sum().desc())
    .collect())''',
  '''await orders
!  .orderBy(Order.price.sum().desc())
  .collect()''')

q("O06", "order_by", ["sort_values", "sortValues"],
  '''(orders
!    .sort_values("price")
    .collect())''',
  '''await orders
!  .sortValues("price")
  .collect()''', spark=True)

# ---------------------------------------------------------------- limit
q("L01", "limit", ["limit"],
  '''(orders
!    .limit(-1)
    .collect())''',
  '''await orders
!  .limit(-1)
  .collect()''')

q("L02", "limit", ["limit"],
  '''(orders
!    .limit("10")
    .collect())''',
  '''await orders
!  .limit("10")
  .collect()''')

q("L03", "limit", ["contry"],
  '''(orders
!    .limit(3, per=Order.contry)
    .collect())''',
  '''await orders
!  .limit(3, { per: Order.contry })
  .collect()''')

q("L04", "limit", ["limit", "sum", "price"],
  '''(orders
!    .limit(3, per=Order.price.sum())
    .collect())''',
  '''await orders
!  .limit(3, { per: Order.price.sum() })
  .collect()''')

q("L05", "limit", ["limit", "offset"],
  '''(orders
!    .limit(10, offset=5)
    .collect())''',
  '''await orders
!  .limit(10, { offset: 5 })
  .collect()''')

q("L06", "limit", ["head"],
  '''(orders
    .order_by(Order.price.desc())
!    .head(10))''',
  '''await orders
  .orderBy(Order.price.desc())
!  .head(10)''', spark=True)

# ---------------------------------------------------------------- distinct
q("D01", "distinct", ["distinct", "country"],
  '''(orders
!    .distinct(Order.country)
    .collect())''',
  '''await orders
!  .distinct(Order.country)
  .collect()''')

q("D02", "distinct", ["dropDuplicates"],
  '''(orders
!    .dropDuplicates(["country"])
    .collect())''',
  '''await orders
!  .dropDuplicates(["country"])
  .collect()''', spark=True)

# ---------------------------------------------------------------- union
q("U01", "union", ["union"],
  '''(orders.select(Order.country, Order.price)
!    .union(orders.select(Order.country))
    .collect())''',
  '''await orders.select({ country: Order.country, price: Order.price })
!  .union(orders.select({ country: Order.country }))
  .collect()''')

q("U02", "union", ["country", "price", "union"],
  '''(orders.select(Order.country, Order.price)
!    .union(orders.select(Order.price, Order.country))
    .collect())''',
  '''await orders.select({ country: Order.country, price: Order.price })
!  .union(orders.select({ price: Order.price, country: Order.country }))
  .collect()''')

q("U03", "union", ["union"],
  '''(orders
!    .union(Order)
    .collect())''',
  '''await orders
!  .union(Order)
  .collect()''')

q("U04", "union", ["union"],
  '''(orders
!    .union([orders, orders])
    .collect())''',
  '''await orders
!  .union([orders, orders])
  .collect()''')

# ---------------------------------------------------------------- explode
q("E01", "explode", ["country", "explode"],
  '''(orders
!    .explode(Order.country)
    .collect())''',
  '''await orders
!  .explode(s => s.country)
  .collect()''')

q("E02", "explode", ["tag"],
  '''(orders
!    .explode(Order.tag)
    .collect())''',
  '''await orders
!  .explode(s => s.tag)
  .collect()''')

q("E03", "explode", ["explode", "tags"],
  '''(orders
!    .explode("tags")
    .collect())''',
  '''await orders
!  .explode("tags")
  .collect()''')

q("E04", "explode", ["tags"],
  '''(orders
    .select(Order.id, Order.country)
!    .explode(Order.tags)
    .collect())''',
  '''await orders
  .select({ id: Order.id, country: Order.country })
!  .explode(s => s.tags)
  .collect()''')

# ---------------------------------------------------------------- files
q("F01", "files", ["contry"],
  '''(db.read("s3://raw/orders/*.parquet", Order)
!    .where(Order.contry == "ES")
    .collect())''',
  '''await db.read("s3://raw/orders/*.parquet", Order)
!  .where(Order.contry.eq("ES"))
  .collect()''')

q("F02", "files", ["format", "read", "txt"],
  '''(
!    db.read("s3://raw/orders/data.txt", Order)
    .collect())''',
  '''await (
!  db.read("s3://raw/orders/data.txt", Order)
).collect()''')

q("F03", "files", ["format", "excel"],
  '''(
!    db.read("s3://raw/orders/*", Order, format="excel")
    .collect())''',
  '''await (
!  db.read("s3://raw/orders/*", Order, { format: "excel" })
).collect()''')

q("F04", "files", ["bad_rows", "badRows", "ignore"],
  '''(
!    db.read("s3://raw/orders/*.csv", Order, bad_rows="ignore")
    .collect())''',
  '''await (
!  db.read("s3://raw/orders/*.csv", Order, { badRows: "ignore" })
).collect()''')

q("F05", "files", ["pge", "page"],
  '''visits = db.read("s3://raw/visits/*.json")
(visits
!    .select(col.pge, visits=count())
    .collect())''',
  '''const raw = await db.read("s3://raw/visits/*.json")
await raw
!  .select(s => ({ page: s.pge, visits: count() }))
  .collect()''')

q("F06", "files", ["s3", "read", "path"],
  '''(
!    db.read("/data/orders.csv", Order)
    .collect())''',
  '''await (
!  db.read("/data/orders.csv", Order)
).collect()''')

q("F07", "files", ["read", "path"],
  '''(
!    db.read(Order, "s3://raw/orders/*.parquet")
    .collect())''',
  '''await (
!  db.read(Order, "s3://raw/orders/*.parquet")
).collect()''')

q("F08", "files", ["bad_rows", "badRows", "keep"],
  '''(
!    orders.load("s3://raw/2026-12-22.csv", bad_rows="keep")
)''',
  '''await (
!  orders.load("s3://raw/2026-12-22.csv", { badRows: "keep" })
)''')

q("F09", "files", ["parquet", "read"],
  '''(
!    db.read.parquet("s3://raw/orders/")
    .collect())''',
  '''await (
!  db.read.parquet("s3://raw/orders/")
).collect()''', spark=True)

# ---------------------------------------------------------------- save
q("V01", "save", ["overwrite", "mode"],
  '''(orders.where(Order.paid)
!    .save("paid_orders", mode="overwrite"))''',
  '''await orders.where(Order.paid)
!  .save("paid_orders", "overwrite")''')

q("V02", "save", ["ignore", "mode"],
  '''(orders.where(Order.paid)
!    .save("paid_orders", mode="ignore"))''',
  '''await orders.where(Order.paid)
!  .save("paid_orders", "ignore")''')

q("V03", "save", ["best countries", "save", "table"],
  '''(orders.where(Order.paid)
!    .save("best countries"))''',
  '''await orders.where(Order.paid)
!  .save("best countries")''')

q("V04", "save", ["job"],
  '''(orders.where(Order.paid)
!    .save("paid_orders", mode="append", job=123))''',
  '''await orders.where(Order.paid)
!  .save("paid_orders", "append", { job: 123 })''')

q("V05", "save", ["saveAsTable"],
  '''(orders.where(Order.paid)
!    .saveAsTable("paid_orders"))''',
  '''await orders.where(Order.paid)
!  .saveAsTable("paid_orders")''', spark=True)

q("V06", "save", ["country", "id"],
  '''(orders.join(customers, on=Order.customer_id == Customer.id)
!    .save("enriched"))''',
  '''await orders.join(customers, Order.customer_id.eq(Customer.id))
!  .save("enriched")''')

# ---------------------------------------------------------------- numbers
q("N01", "numbers", ["country", "sum"],
  '''(orders
!    .select(Order.paid, total=Order.country.sum())
    .collect())''',
  '''await orders
!  .select({ paid: Order.paid, total: Order.country.sum() })
  .collect()''')

q("N02", "numbers", ["country", "add", "+"],
  '''(orders
!    .with_columns(x=Order.country + 1)
    .collect())''',
  '''await orders
!  .withColumns({ x: Order.country.add(1) })
  .collect()''')

q("N03", "numbers", ["day"],
  '''(orders
!    .with_columns(age=date(2026, 12, 22) - Order.day)
    .collect())''',
  '''await orders
!  .withColumns({ age: Order.day.sub("2026-12-22") })
  .collect()''')

q("N04", "numbers", ["price", "round"],
  '''(orders
!    .with_columns(p=Order.price.round("2"))
    .collect())''',
  '''await orders
!  .withColumns({ p: Order.price.round("2") })
  .collect()''')

q("N05", "numbers", ["country", "abs"],
  '''(orders
!    .with_columns(x=abs(Order.country))
    .collect())''',
  '''await orders
!  .withColumns({ x: Order.country.abs() })
  .collect()''')

# ---------------------------------------------------------------- several columns, empty values
q("M01", "several", ["price", "when"],
  '''(orders
!    .with_columns(size=when(Order.price, "big").otherwise("small"))
    .collect())''',
  '''await orders
!  .withColumns({ size: when(Order.price, "big").otherwise("small") })
  .collect()''')

q("M02", "several", ["when", "otherwise", "size", "text", "int"],
  '''(orders
!    .with_columns(size=when(Order.price > 100, "big").otherwise(0))
    .collect())''',
  '''await orders
!  .withColumns({ size: when(Order.price.gt(100), "big").otherwise(0) })
  .collect()''')

q("M03", "several", ["country", "price", "greatest"],
  '''(orders
!    .with_columns(top=greatest(Order.price, Order.country))
    .collect())''',
  '''await orders
!  .withColumns({ top: greatest(Order.price, Order.country) })
  .collect()''')

q("M04", "several", ["quantity", "concat"],
  '''(orders
!    .with_columns(label=concat(Order.country, "-", Order.quantity))
    .collect())''',
  '''await orders
!  .withColumns({ label: concat(Order.country, "-", Order.quantity) })
  .collect()''')

q("M05", "empty", ["note", "fill_null", "fillNull"],
  '''(orders
!    .with_columns(note=Order.note.fill_null(0))
    .collect())''',
  '''await orders
!  .withColumns({ note: Order.note.fillNull(0) })
  .collect()''')

q("M06", "empty", ["quantity", "null_if", "nullIf"],
  '''(orders
!    .with_columns(unit=Order.price / Order.quantity.null_if("0"))
    .collect())''',
  '''await orders
!  .withColumns({ unit: Order.price.div(Order.quantity.nullIf("0")) })
  .collect()''')

q("M07", "empty", ["fillna"],
  '''(orders
!    .with_columns(note=Order.note.fillna(""))
    .collect())''',
  '''await orders
!  .withColumns({ note: Order.note.fillna("") })
  .collect()''', spark=True)

# ---------------------------------------------------------------- text
q("T01", "text", ["quantity", "lower"],
  '''(orders
!    .with_columns(x=Order.quantity.lower())
    .collect())''',
  '''await orders
!  .withColumns({ x: Order.quantity.lower() })
  .collect()''')

q("T02", "text", ["country", "contains"],
  '''(orders
!    .where(Order.country.contains(5))
    .collect())''',
  '''await orders
!  .where(Order.country.contains(5))
  .collect()''')

q("T03", "text", ["startswith"],
  '''(orders
!    .where(Order.country.startswith("E"))
    .collect())''',
  '''await orders
!  .where(Order.country.startswith("E"))
  .collect()''', spark=True)

q("T04", "text", ["substring"],
  '''(orders
!    .with_columns(code=Order.country.substring(1, 2))
    .collect())''',
  '''await orders
!  .withColumns({ code: Order.country.substring(1, 2) })
  .collect()''', spark=True)

q("T05", "text", ["split"],
  '''(orders
!    .with_columns(words=Order.note.split())
    .collect())''',
  '''await orders
!  .withColumns({ words: Order.note.split() })
  .collect()''')

q("T06", "text", ["country", "matches", "pattern"],
  '''(orders
!    .where(Order.country.matches("(ES"))
    .collect())''',
  '''await orders
!  .where(Order.country.matches("(ES"))
  .collect()''')

# ---------------------------------------------------------------- dates
q("A01", "dates", ["country", "year"],
  '''(orders
!    .with_columns(y=Order.country.year())
    .collect())''',
  '''await orders
!  .withColumns({ y: Order.country.year() })
  .collect()''')

q("A02", "dates", ["months", "month", "trunc"],
  '''(orders
    .select(
!        month=Order.day.trunc("months"),
        revenue=Order.price.sum(),
    )
    .collect())''',
  '''await orders
  .select({
!    month: Order.day.trunc("months"),
    revenue: Order.price.sum(),
  })
  .collect()''')

q("A03", "dates", ["day", "hour"],
  '''(orders
!    .with_columns(h=Order.day.hour())
    .collect())''',
  '''await orders
!  .withColumns({ h: Order.day.hour() })
  .collect()''')

q("A04", "dates", ["hour", "trunc", "trunc_time", "truncTime"],
  '''(orders
!    .with_columns(h=Order.at.trunc("hour"))
    .collect())''',
  '''await orders
!  .withColumns({ h: Order.at.trunc("hour") })
  .collect()''')

q("A05", "dates", ["format", "%Y-%m", "day"],
  '''(orders
!    .with_columns(m=Order.day.format("%Y-%m"))
    .collect())''',
  '''await orders
!  .withColumns({ m: Order.day.format("%Y-%m") })
  .collect()''')

q("A06", "dates", ["Europe/Madird", "zone", "in_zone", "inZone"],
  '''(orders
!    .with_columns(local=Order.at.in_zone("Europe/Madird"))
    .collect())''',
  '''await orders
!  .withColumns({ local: Order.at.inZone("Europe/Madird") })
  .collect()''')

q("A07", "dates", ["datediff"],
  '''(orders
!    .with_columns(age=Order.day.datediff(date(2026, 12, 22)))
    .collect())''',
  '''await orders
!  .withColumns({ age: Order.day.datediff("2026-12-22") })
  .collect()''', spark=True)

q("A08", "dates", ["day", "add_days", "addDays"],
  '''(orders
!    .with_columns(due=Order.day.add_days("30"))
    .collect())''',
  '''await orders
!  .withColumns({ due: Order.day.addDays("30") })
  .collect()''')

# ---------------------------------------------------------------- conversions
q("K01", "convert", ["to_decimal", "toDecimal", "price", "digits"],
  '''(orders
!    .with_columns(p=Order.price.to_decimal(2, 4))
    .collect())''',
  '''await orders
!  .withColumns({ p: Order.price.toDecimal(2, 4) })
  .collect()''')

q("K02", "convert", ["cast"],
  '''(orders
!    .with_columns(q=Order.note.cast("int"))
    .collect())''',
  '''await orders
!  .withColumns({ q: Order.note.cast("int") })
  .collect()''', spark=True)

q("K03", "convert", ["quantity", "to_date", "toDate"],
  '''(orders
!    .with_columns(d=Order.quantity.to_date())
    .collect())''',
  '''await orders
!  .withColumns({ d: Order.quantity.toDate() })
  .collect()''')

q("K04", "convert", ["errors", "ignore", "to_int", "toInt"],
  '''(orders
!    .with_columns(n=Order.note.to_int(errors="ignore"))
    .collect())''',
  '''await orders
!  .withColumns({ n: Order.note.toInt({ errors: "ignore" }) })
  .collect()''')

# ---------------------------------------------------------------- lists and records
q("R01", "lists", ["country", "list_length", "listLength"],
  '''(orders
!    .with_columns(n=Order.country.list_length())
    .collect())''',
  '''await orders
!  .withColumns({ n: Order.country.listLength() })
  .collect()''')

q("R02", "lists", ["tags", "list_contains", "listContains"],
  '''(orders
!    .where(Order.tags.list_contains(5))
    .collect())''',
  '''await orders
!  .where(Order.tags.listContains(5))
  .collect()''')

q("R03", "lists", ["cty"],
  '''(orders
!    .with_columns(city=Order.ship.field("cty"))
    .collect())''',
  '''await orders
!  .withColumns({ city: Order.ship.field("cty") })
  .collect()''')

q("R04", "lists", ["size"],
  '''(orders
!    .with_columns(n=Order.tags.size())
    .collect())''',
  '''await orders
!  .withColumns({ n: Order.tags.size() })
  .collect()''', spark=True)

# ---------------------------------------------------------------- totals
q("G01", "totals", ["day", "avg"],
  '''(orders
!    .select(Order.paid, middle=Order.day.avg())
    .collect())''',
  '''await orders
!  .select({ paid: Order.paid, middle: Order.day.avg() })
  .collect()''')

q("G02", "totals", ["percentile", "50"],
  '''(orders
!    .select(Order.country, median=Order.price.percentile(50))
    .collect())''',
  '''await orders
!  .select({ country: Order.country, median: Order.price.percentile(50) })
  .collect()''')

q("G03", "totals", ["count"],
  '''(orders
!    .select(Order.country, n=count(Order.id))
    .collect())''',
  '''await orders
!  .select({ country: Order.country, n: count(Order.id) })
  .collect()''')

q("G04", "totals", ["mean"],
  '''(orders
!    .select(Order.country, typical=Order.price.mean())
    .collect())''',
  '''await orders
!  .select({ country: Order.country, typical: Order.price.mean() })
  .collect()''', spark=True)

q("G05", "totals", ["nunique"],
  '''(orders
!    .select(Order.country, buyers=Order.customer_id.nunique())
    .collect())''',
  '''await orders
!  .select({ country: Order.country, buyers: Order.customer_id.nunique() })
  .collect()''', spark=True)

q("G06", "totals", ["country", "any"],
  '''(orders
!    .select(Order.paid, found=Order.country.any())
    .collect())''',
  '''await orders
!  .select({ paid: Order.paid, found: Order.country.any() })
  .collect()''')

q("G07", "totals", ["country", "correlation"],
  '''(orders
!    .select(link=Order.price.correlation(Order.country))
    .collect())''',
  '''await orders
!  .select({ link: Order.price.correlation(Order.country) })
  .collect()''')

# ---------------------------------------------------------------- over
q("X01", "over", ["rank", "over", "order_by", "orderBy"],
  '''(orders
!    .select(Order.id, place=rank())
    .collect())''',
  '''await orders
!  .select({ id: Order.id, place: rank() })
  .collect()''')

q("X02", "over", ["rank", "order_by", "orderBy"],
  '''(orders
!    .select(Order.id, place=rank().over(Order.country))
    .collect())''',
  '''await orders
!  .select({ id: Order.id, place: rank().over({ per: Order.country }) })
  .collect()''')

q("X03", "over", ["previous", "over", "price"],
  '''(orders
!    .with_columns(before=Order.price.previous())
    .collect())''',
  '''await orders
!  .withColumns({ before: Order.price.previous() })
  .collect()''')

q("X04", "over", ["lag"],
  '''(orders
!    .with_columns(before=Order.price.lag(1).over(Order.country, order_by=Order.day))
    .collect())''',
  '''await orders
!  .withColumns({ before: Order.price.lag(1).over({ per: Order.country, orderBy: Order.day }) })
  .collect()''', spark=True)

q("X05", "over", ["price", "order_by", "orderBy", "over"],
  '''(orders
!    .with_columns(running=Order.price.sum().over(Order.country, order_by="day"))
    .collect())''',
  '''await orders
!  .withColumns({ running: Order.price.sum().over({ per: Order.country, orderBy: "day" }) })
  .collect()''')

q("X06", "over", ["partition_by", "partitionBy", "over"],
  '''(orders
!    .with_columns(total=Order.price.sum().over(partition_by=Order.country))
    .collect())''',
  '''await orders
!  .withColumns({ total: Order.price.sum().over({ partitionBy: Order.country }) })
  .collect()''')

q("X07", "over", ["last", "order_by", "orderBy"],
  '''(orders
!    .with_columns(week=Order.price.sum().over(Order.country, last=7))
    .collect())''',
  '''await orders
!  .withColumns({ week: Order.price.sum().over({ per: Order.country, last: 7 }) })
  .collect()''')

q("X08", "over", ["rank", "place", "where", "over"],
  '''(orders
!    .where(rank().over(Order.country, order_by=Order.price) <= 3)
    .collect())''',
  '''await orders
!  .where(rank().over({ per: Order.country, orderBy: Order.price }).le(3))
  .collect()''')

q("X09", "over", ["price", "over"],
  '''(orders
!    .with_columns(x=Order.price.over(Order.country))
    .collect())''',
  '''await orders
!  .withColumns({ x: Order.price.over({ per: Order.country }) })
  .collect()''')

q("X10", "over", ["buckets"],
  '''(orders
!    .select(Order.id, quarter=buckets(0).over(order_by=Order.price))
    .collect())''',
  '''await orders
!  .select({ id: Order.id, quarter: buckets(0).over({ orderBy: Order.price }) })
  .collect()''')

# ---------------------------------------------------------------- answers that can be empty
q("Y01", "answer", ["name"],
  '''class Named(Model):
    id = Order.id
!    name = Customer.name
(orders
    .join(customers, on=Order.customer_id == Customer.id, how="left")
!    .select(Named)
    .collect())''',
  '''const Named = shape({
  id: Order.id,
!  name: Customer.name,
})
await orders
  .join(customers, Order.customer_id.eq(Customer.id), "left")
!  .select(Named)
  .collect()''')

q("Y02", "answer", ["revenue"],
  '''class Totals(Model):
!    revenue = Order.price.sum()
    orders = count()
(orders
!    .select(Totals)
    .collect())''',
  '''const Totals = shape({
!  revenue: Order.price.sum(),
  orders: count(),
})
await orders
!  .select(Totals)
  .collect()''')

q("Y03", "answer", ["price"],
  '''class Priced(Model):
!    price = Order.price
    name = Customer.name
(orders
    .join(customers, on=Order.customer_id == Customer.id, how="right")
!    .select(Priced)
    .collect())''',
  '''const Priced = shape({
!  price: Order.price,
  name: Customer.name,
})
await orders
  .join(customers, Order.customer_id.eq(Customer.id), "right")
!  .select(Priced)
  .collect()''')


# ---------------------------------------------------------------- second set
# Written after the first run, to bring the counted questions to 75 that neither plan-vectors.json nor the
# ORMs' tests ask in any form.
def z(id, area, names, py, ts, spark=False):
    q(id, area, names, py, ts, spark)


def one(id, area, names, step_py, step_ts, spark=False):
    """One wrong step on the orders table, then a request."""
    q(id, area, names, f"(orders\n!    {step_py}\n    .collect())", f"await orders\n!  {step_ts}\n  .collect()", spark)


q("Z01", "join", ["merge"],
  '(orders\n!    .merge(customers, on="country")\n    .select(Order.id, Order.price)\n    .collect())',
  'await orders\n!  .merge(customers, "country")\n  .select({ id: Order.id, price: Order.price })\n  .collect()', True)
one("Z02", "order_by", ["sort"], ".sort(Order.price.desc())", ".sort(Order.price.desc())", True)
one("Z03", "text", ["rlike"], '.where(Order.country.rlike("^E"))', '.where(Order.country.rlike("^E"))', True)
one("Z04", "empty", ["isNotNull"], ".where(Order.note.isNotNull())", ".where(Order.note.isNotNull())", True)
one("Z05", "totals", ["approx_count_distinct", "approxCountDistinct"],
    ".select(Order.country, buyers=Order.customer_id.approx_count_distinct())",
    ".select({ country: Order.country, buyers: Order.customer_id.approxCountDistinct() })", True)
one("Z06", "totals", ["quantile"], ".select(Order.country, median=Order.price.quantile(0.5))",
    ".select({ country: Order.country, median: Order.price.quantile(0.5) })", True)
one("Z07", "dates", ["dt"], ".with_columns(y=Order.day.dt.year)", ".withColumns({ y: Order.day.dt.year })", True)
one("Z08", "totals", ["collect_list", "collectList"], ".select(Order.country, ids=Order.id.collect_list())",
    ".select({ country: Order.country, ids: Order.id.collectList() })", True)
one("Z09", "limit", ["limit"], ".limit()", ".limit()")
one("Z10", "lists", ["tags"], '.where(Order.tags == "new")', '.where(Order.tags.eq("new"))')
one("Z11", "totals", ["paid", "sum"], ".select(Order.country, total=Order.paid.sum())",
    ".select({ country: Order.country, total: Order.paid.sum() })")
one("Z12", "text", ["replace"], '.with_columns(x=Order.country.replace("E"))',
    '.withColumns({ x: Order.country.replace("E") })')
one("Z13", "dates", ["day", "in_zone", "inZone"], '.with_columns(x=Order.day.in_zone("UTC"))',
    '.withColumns({ x: Order.day.inZone("UTC") })')
one("Z14", "lists", ["country", "field"], '.with_columns(x=Order.country.field("city"))',
    '.withColumns({ x: Order.country.field("city") })')
one("Z15", "lists", ["list_get", "listGet"], ".with_columns(x=Order.tags.list_get(-1))",
    ".withColumns({ x: Order.tags.listGet(-1) })")
one("Z16", "several", ["when"], ".with_columns(x=when(Order.paid))", ".withColumns({ x: when(Order.paid) })")
q("Z17", "save", ["save", "name"], "(orders.where(Order.paid)\n!    .save())",
  "await orders.where(Order.paid)\n!  .save()")
one("Z18", "where", ["price", "desc", "where"], ".where(Order.price.desc())", ".where(Order.price.desc())")
one("Z19", "where", ["where"], ".where()", ".where()")
one("Z20", "order_by", ["order_by", "orderBy"], ".order_by()", ".orderBy()")
one("Z21", "totals", ["percentile"], ".select(Order.country, x=Order.price.percentile())",
    ".select({ country: Order.country, x: Order.price.percentile() })")
one("Z22", "dates", ["country", "add_months", "addMonths"], ".with_columns(x=Order.country.add_months(1))",
    ".withColumns({ x: Order.country.addMonths(1) })")
q("Z23", "files", ["path", "s3", "load", "data"], '(\n!    orders.load("/data/orders.csv")\n)',
  'await (\n!  orders.load("/data/orders.csv")\n)')

# ---------------------------------------------------------------- what counts
# The 100 of the record. The first 30 are the only ones that plan-vectors.json asks in some form.
REPEATED = "W01 W02 W07 W08 S01 S04 S08 C01 J01 J02 J09 O01 O04 L01 U01 F02 V01 V03 N01 M02 A02 R03 X02 Y01 Y02"
NEW = """W14 S13 S15 C03 J05 J10 O03 O06 L05 L06 D01 U03 E03 F04 F06 F08 V04 V05 M01 M07 T02 T03 T04 A07 K04
R04 G03 G04 G05 X06 W16 S09 S16 C02 J11 O05 L04 U04 F03 F07 F09 N04 N05 M06 T06 A06 K03 G07 X10 T05 A08 G06
Z01 Z02 Z03 Z04 Z05 Z06 Z07 Z08 Z09 Z10 Z11 Z12 Z13 Z14 Z15 Z16 Z17 Z18 Z19 Z20 Z21 Z22 Z23"""
EXTRA = frozenset(each[0] for each in WRONG) - frozenset(REPEATED.split()) - frozenset(NEW.split())
