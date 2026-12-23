#--- r01 every column of a table
for order in db.table(Order):
    reveal_type(order.id)
    reveal_type(order.customer_id)
    reveal_type(order.country)
    reveal_type(order.price)
    reveal_type(order.quantity)
    reveal_type(order.day)
    reveal_type(order.paid_at)
    reveal_type(order.note)
    reveal_type(order.express)
    reveal_type(order.weight)
    reveal_type(order.tags)
#--- r02 where
for order in db.table(Order).where(Order.price > 22):
    reveal_type(order.id)
    reveal_type(order.price)
#--- r03 and, or, not
orders = db.table(Order)
big = (Order.price > Decimal("10.00")) & ~(Order.country == "FR")
for order in orders.where(big | Order.express, Order.quantity.between(1, 10)):
    reveal_type(order.country)
    reveal_type(order.express)
    reveal_type(order.weight)
#--- r04 order_by and limit
for order in db.table(Order).order_by(Order.price.desc(), Order.id).limit(10, skip=1):
    reveal_type(order.quantity)
    reveal_type(order.day)
#--- r05 collect
rows = db.table(Order).collect()
reveal_type(rows)
for order in rows:
    reveal_type(order)
    print(order.price * order.quantity)
#--- r06 first
orders = db.table(Order)
for wanted in ["o1", "nobody"]:
    found = orders.where(Order.id == wanted).first()
    reveal_type(found)
    if found is not None:
        reveal_type(found.price)
#--- r07 get by key
orders = db.table(Order)
for wanted in ["o1", "nobody"]:
    found = orders.get(wanted)
    reveal_type(found)
    if found:
        reveal_type(found.day)
#--- r08 count
total = db.table(Order).where(Order.express).count()
reveal_type(total)
#--- r09 insert
customers = db.table(Customer)
customers.insert(Customer(id="c3", name="Cy", country="FR", joined=date(2026, 3, 1), vip=False))
added = customers.insert_many(
    Customer(id=each, name=each.upper(), country="ES", joined=date(2026, 3, 2), vip=True, score=0.5)
    for each in ["c4", "c5"]
)
reveal_type(added)
#--- r10 update, upsert, delete
customers = db.table(Customer)
changed = customers.update("c1", {"name": "Ann", "score": None})
reveal_type(changed)
customers.upsert(Customer(id="c2", name="Bea", country="PT", joined=date(2026, 1, 1), vip=True))
gone = customers.delete("c2")
reveal_type(gone)
#--- r11 create a table
products = db.create_table(Product)
products.insert(Product(sku=1, title="Pen", price=Decimal("1.50"), stock=10))
for product in products.where(Product.stock > 0):
    reveal_type(product.sku)
    reveal_type(product.title)
    reveal_type(product.price)
    reveal_type(product.stock)
#--- r12 record column
for order in db.table(Order):
    address = order.address
    reveal_type(address)
    if address is not None:
        reveal_type(address.city)
        reveal_type(address.zip)
#--- r13 list column
for order in db.table(Order).where(Order.tags.list_contains("a")):
    reveal_type(order.tags)
    for tag in order.tags:
        reveal_type(tag)
#--- r14 columns that can be empty
for order in db.table(Order).where(Order.note.is_null() | Order.paid_at.is_null()):
    reveal_type(order.note)
    reveal_type(order.paid_at)
    if order.note is not None:
        print(order.note.upper())
    if order.paid_at is not None:
        print(order.paid_at.year)
#--- r15 another table
for customer in db.table(Customer):
    reveal_type(customer.name)
    reveal_type(customer.joined)
    reveal_type(customer.vip)
    reveal_type(customer.score)
    if customer.score is not None:
        print(customer.score * 2)
#--- r16 int key
product = db.table(Product).get(1)
if product is not None:
    reveal_type(product.sku)
    reveal_type(product.price)
#--- r17 bytes and timestamps
for event in db.table(Event).where(Event.kind == "click", Event.ms > 5):
    reveal_type(event.id)
    reveal_type(event.at)
    reveal_type(event.payload)
    reveal_type(event.ms)
#--- r18 one column, distinct
for row in db.table(Order).select(Order.country).distinct():
    reveal_type(row.country)
#--- r19 totals by group, named in select
best = db.table(Order).where(Order.day >= date(2026, 1, 1)).select(
    Order.country, revenue=Order.price.sum(), orders=count()
)
for row in best:
    reveal_type(row.country)
    reveal_type(row.revenue)
    reveal_type(row.orders)
#--- r20 totals by group, answer class
class ByCountry(Model):
    country = Order.country
    revenue = Order.price.sum()
    orders = count()


for row in db.table(Order).select(ByCountry):
    reveal_type(row.country)
    reveal_type(row.revenue)
    reveal_type(row.orders)
#--- r21 more totals
class Summary(Model):
    country = Order.country
    mean = Order.price.avg()
    mean_quantity = Order.quantity.avg()
    lowest = Order.price.min()
    latest = Order.day.max()
    units = Order.quantity.sum()
    heaviest = Order.weight.max()
    buyers = Order.customer_id.count_distinct()


for row in db.table(Order).select(Summary):
    reveal_type(row.mean)
    reveal_type(row.mean_quantity)
    reveal_type(row.lowest)
    reveal_type(row.latest)
    reveal_type(row.units)
    reveal_type(row.heaviest)
    reveal_type(row.buyers)
#--- r22 totals without a group
class Totals(Model):
    revenue = Order.price.sum().fill_null(0)
    latest = Order.day.max().optional()
    orders = count()


for wanted in ["ES", "XX"]:
    for row in db.table(Order).where(Order.country == wanted).select(Totals):
        reveal_type(row.revenue)
        reveal_type(row.latest)
        reveal_type(row.orders)
#--- r23 calculations
class Line(Model):
    id = Order.id
    total = Order.price * Order.quantity
    heavy = Order.weight > 1.0
    unit = Order.price / Order.quantity
    double = Order.quantity * 2
    half = Order.quantity / 2
    whole = Order.quantity // 2
    grams = Order.weight * 1000.0


for row in db.table(Order).select(Line):
    reveal_type(row.total)
    reveal_type(row.heavy)
    reveal_type(row.unit)
    reveal_type(row.double)
    reveal_type(row.half)
    reveal_type(row.whole)
    reveal_type(row.grams)
#--- r24 dates
class When_(Model):
    month = Order.day.trunc("month")
    year = Order.day.year()
    weekday = Order.day.weekday()
    due = Order.day.add_days(7)
    end = Order.day.last_day()
    label = Order.day.format("yyyy-MM")


for row in db.table(Order).select(When_):
    reveal_type(row.month)
    reveal_type(row.year)
    reveal_type(row.weekday)
    reveal_type(row.due)
    reveal_type(row.end)
    reveal_type(row.label)
#--- r25 text
class Words(Model):
    loud = Order.country.upper()
    size = Order.id.length()
    start = Order.id.slice(1, 1)
    spanish = Order.country.starts_with("E")
    parts = Order.id.split("-")


for row in db.table(Order).select(Words):
    reveal_type(row.loud)
    reveal_type(row.size)
    reveal_type(row.start)
    reveal_type(row.spanish)
    reveal_type(row.parts)
#--- r26 fill empty values
class Clean(Model):
    note = Order.note.fill_null("none")
    unpaid = Order.paid_at.is_null()


for row in db.table(Order).select(Clean):
    reveal_type(row.note)
    reveal_type(row.unpaid)
#--- r27 when
class Sized(Model):
    size = when(Order.price > 22, "big").otherwise("small")
    rush = when(Order.express, 1).optional()


for row in db.table(Order).select(Sized):
    reveal_type(row.size)
    reveal_type(row.rush)
#--- r28 conversions
class Converted(Model):
    text = Order.quantity.to_text()
    real = Order.quantity.to_float()
    cents = Order.price.to_int()
    exact = Order.quantity.to_decimal(12, 2)
    number = Order.id.to_int(errors="null").optional()
    moment = Order.day.to_timestamp()


for row in db.table(Order).select(Converted):
    reveal_type(row.text)
    reveal_type(row.real)
    reveal_type(row.cents)
    reveal_type(row.exact)
    reveal_type(row.number)
    reveal_type(row.moment)
#--- r29 several columns
class Mixed(Model):
    most = greatest(Order.quantity, 2)
    least_weight = least(Order.weight, 1.0)
    code = concat(Order.country, "-", Order.id)


for row in db.table(Order).select(Mixed):
    reveal_type(row.most)
    reveal_type(row.least_weight)
    reveal_type(row.code)
#--- r30 with_columns
for row in db.table(Order).with_columns(total=Order.price * Order.quantity):
    reveal_type(row.id)
    reveal_type(row.total)
    reveal_type(row.note)
#--- r31 filter and sort totals
class ByCountry(Model):
    country = Order.country
    revenue = Order.price.sum()


big = db.table(Order).select(ByCountry).where(ByCountry.revenue > 10).order_by(ByCountry.revenue.desc())
for row in big:
    reveal_type(row.country)
    reveal_type(row.revenue)
#--- r32 a column of the step before
names = (
    db.table(Order)
    .select(Order.country, revenue=Order.price.sum())
    .where(col.revenue > 10)
    .order_by(col.revenue.desc())
)
for row in names.collect():
    reveal_type(row.country)
    reveal_type(row.revenue)
#--- r33 answers in a chain
class Sales(Model):
    country = Order.country
    month = Order.day.trunc("month")
    revenue = Order.price.sum()


class Ranked(Model):
    month = Sales.month
    country = Sales.country
    place = rank().over(Sales.month, order_by=Sales.revenue.desc())


for row in db.table(Order).select(Sales).select(Ranked).where(Ranked.place <= 3):
    reveal_type(row.month)
    reveal_type(row.place)
    reveal_type(row.country)
#--- r34 totals next to each row
class History(Model):
    id = Order.id
    before = Order.price.previous().over(Order.country, order_by=Order.day).optional()
    running = Order.price.sum().over(Order.country, order_by=Order.day)
    week = Order.price.sum().over(Order.country, order_by=Order.day, last=timedelta(days=7))
    share = Order.price / Order.price.sum().over(Order.country)


for row in db.table(Order).select(History):
    reveal_type(row.before)
    reveal_type(row.running)
    reveal_type(row.week)
    reveal_type(row.share)
#--- r35 ranks
class Places(Model):
    id = Order.id
    number = row_number().over(Order.country, order_by=Order.price)
    dense = dense_rank().over(order_by=Order.price.desc())
    bucket = buckets(4).over(order_by=Order.price)


for row in db.table(Order).select(Places):
    reveal_type(row.number)
    reveal_type(row.dense)
    reveal_type(row.bucket)
#--- r36 first rows of each group
for order in db.table(Order).order_by(Order.price.desc()).limit(1, per=Order.country):
    reveal_type(order.country)
    reveal_type(order.price)
#--- r37 join into an answer class
class Named(Model):
    name = Customer.name
    price = Order.price


named = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id).select(Named)
for row in named:
    reveal_type(row.name)
    reveal_type(row.price)
#--- r38 join and pick columns
customers = db.table(Customer)
named = db.table(Order).join(customers, on=Order.country == Customer.country).select(Customer.name, Order.price)
for row in named:
    reveal_type(row.name)
    reveal_type(row.price)
#--- r39 left join, optional
class Named(Model):
    order = Order.id
    name = Customer.name.optional()


for row in db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left").select(Named):
    reveal_type(row.order)
    reveal_type(row.name)
#--- r40 left join, filled
class Named(Model):
    order = Order.id
    name = Customer.name.fill_null("unknown")


for row in db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left").select(Named):
    reveal_type(row.name)
#--- r41 right join
class Named(Model):
    order = Order.id.optional()
    price = Order.price.optional()
    name = Customer.name


for row in db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="right").select(Named):
    reveal_type(row.order)
    reveal_type(row.price)
    reveal_type(row.name)
#--- r42 full join
class Both(Model):
    order = Order.id.optional()
    name = Customer.name.optional()


for row in db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="full").select(Both):
    reveal_type(row.order)
    reveal_type(row.name)
#--- r43 semi join
known = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="semi")
for order in known:
    reveal_type(order.id)
    reveal_type(order.price)
    reveal_type(order.note)
#--- r44 anti join
strangers = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="anti")
rows = strangers.collect()
reveal_type(rows)
for order in rows:
    reveal_type(order.customer_id)
#--- r45 join by the name of a column
class Neighbours(Model):
    country = Order.country
    order = Order.id
    name = Customer.name


for row in db.table(Order).join(db.table(Customer), on="country").select(Neighbours):
    reveal_type(row.country)
    reveal_type(row.order)
    reveal_type(row.name)
#--- r46 join, then totals
class PerName(Model):
    name = Customer.name
    revenue = Order.price.sum()
    last = Order.day.max()


joined = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
for row in joined.select(PerName).order_by(PerName.revenue.desc()):
    reveal_type(row.name)
    reveal_type(row.revenue)
    reveal_type(row.last)
#--- r47 three tables
class Bought(Model):
    name = Customer.name
    title = Product.title
    price = Product.price


joined = (
    db.table(Order)
    .join(db.table(Customer), on=Order.customer_id == Customer.id)
    .join(db.table(Product), on=Order.quantity == Product.sku)
)
for row in joined.select(Bought):
    reveal_type(row.name)
    reveal_type(row.title)
    reveal_type(row.price)
#--- r48 a table with itself
Other = Order.alias()


class Pair(Model):
    first = Order.id
    second = Other.id


pairs = db.table(Order).join(db.table(Other), on=(Order.customer_id == Other.customer_id) & (Order.id < Other.id))
for row in pairs.select(Pair):
    reveal_type(row.first)
    reveal_type(row.second)
#--- r49 union
orders = db.table(Order)
both = orders.where(Order.country == "ES").union(orders.where(Order.country == "PT"))
for order in both:
    reveal_type(order.id)
    reveal_type(order.country)
#--- r50 explode
for row in db.table(Order).explode(Order.tags):
    reveal_type(row.id)
    reveal_type(row.tags)
#--- r51 count the items of a list
for row in db.table(Order).explode(Order.tags).select(col.tags, orders=count()):
    reveal_type(row.tags)
    reveal_type(row.orders)
#--- r52 files with a model
raw = db.read("s3://raw/orders/*.parquet", Order)
for order in raw.where(Order.price > 0):
    reveal_type(order.id)
    reveal_type(order.price)
    reveal_type(order.paid_at)
#--- r53 files, keeping bad rows
for row in db.read("s3://raw/orders/*.csv", Order, bad_rows="keep"):
    reveal_type(row.bad_row)
    reveal_type(row.id)
    reveal_type(row.price)
#--- r54 files into tables
orders = db.table(Order)
loaded = orders.load("s3://raw/2026-12-22.csv")
reveal_type(loaded.files)
reveal_type(loaded.rows)
reveal_type(loaded.bad_rows)
saved = db.read("s3://raw/orders/*.csv", Order, bad_rows="skip").save("clean_orders", mode="replace")
reveal_type(saved)
#--- r55 explain
orders = db.table(Order)
plan = orders.where(Order.price > 0).explain()
reveal_type(plan)
orders.limit(2).show()
#--- r56 save a report
class Report(Model):
    country = Order.country
    revenue = Order.price.sum()


saved = db.table(Order).select(Report).save("report", mode="append", job="2026-12-22")
reveal_type(saved)
#--- r57 what the table is
orders = db.table(Order)
reveal_type(orders.name)
reveal_type(orders.id)
for name in ["orders", "daily"]:
    reveal_type(db.table(name).key)
reveal_type(orders.types)
#--- r58 dates and moments in filters
class Ages(Model):
    id = Order.id
    waited = Order.day.days_until(date(2026, 12, 31))
    later = Order.paid_at.add_seconds(60).optional()
    soon = Order.day + timedelta(days=7)


recent = db.table(Order).where(
    Order.day >= date(2026, 1, 1),
    Order.paid_at.is_null() | (Order.paid_at < datetime(2027, 1, 1, tzinfo=timezone.utc)),
)
for row in recent.select(Ages):
    reveal_type(row.waited)
    reveal_type(row.later)
    reveal_type(row.soon)
#--- r59 statistics
class Stats(Model):
    country = Order.country
    typical = Order.price.percentile(0.5)
    spread = Order.weight.stddev().optional()
    wide = Order.quantity.variance().optional()
    tied = Order.weight.correlation(Order.quantity).optional()
    customers = Order.customer_id.count_distinct(error=0.01)
    some = Order.express.any()
    every = Order.express.all()
    cheapest = Order.id.min_by(Order.price)
    dearest = Order.id.max_by(Order.price)
    ids = Order.id.to_list()


for row in db.table(Order).select(Stats):
    reveal_type(row.typical)
    reveal_type(row.spread)
    reveal_type(row.wide)
    reveal_type(row.tied)
    reveal_type(row.customers)
    reveal_type(row.some)
    reveal_type(row.every)
    reveal_type(row.cheapest)
    reveal_type(row.dearest)
    reveal_type(row.ids)
#--- r60 first row of an answer
class Sales(Model):
    country = Order.country
    revenue = Order.price.sum()


for wanted in ["ES", "XX"]:
    best = db.table(Order).where(Order.country == wanted).select(Sales).order_by(Sales.revenue.desc()).first()
    reveal_type(best)
    if best is not None:
        reveal_type(best.revenue)
    reveal_type(db.table(Order).select(Sales).count())
