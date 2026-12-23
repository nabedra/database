# Each program has one mistake, on the line marked WRONG. The text after the mark is the line
# as it should be: the check also runs that corrected program, which must be clean.
# Categories: a wrong column, b wrong type, c null forgotten, d wrong column of a joined table,
# e total used as a plain column, f result attribute that doesn't exist.
#--- a01 typo in a filter
for order in db.table(Order).where(Order.prise > 10):  # WRONG: for order in db.table(Order).where(Order.price > 10):
    print(order.id)
#--- a02 typo in select
db.table(Order).select(Order.contry).show()  # WRONG: db.table(Order).select(Order.country).show()
#--- a03 typo in order_by
orders = db.table(Order)
orders.order_by(Order.dya.desc()).show()  # WRONG: orders.order_by(Order.day.desc()).show()
#--- a04 a column that another language calls so
orders = db.table(Order)
orders.select(Order.county, total=count()).show()  # WRONG: orders.select(Order.country, total=count()).show()
#--- a05 typo in a join condition
orders = db.table(Order)
both = orders.join(db.table(Customer), on=Order.custumer_id == Customer.id)  # WRONG: both = orders.join(db.table(Customer), on=Order.customer_id == Customer.id)
print(both.count())
#--- a06 typo while inserting
db.table(Customer).insert(Customer(id="c3", nme="Cy", country="FR", joined=date(2026, 1, 1), vip=False))  # WRONG: db.table(Customer).insert(Customer(id="c3", name="Cy", country="FR", joined=date(2026, 1, 1), vip=False))
#--- a07 typo in the name of a column to update
db.table(Customer).update("c1", {"nmae": "Cy"})  # WRONG: db.table(Customer).update("c1", {"name": "Cy"})
#--- a08 typo in a column of the step before
best = db.table(Order).select(Order.country, revenue=Order.price.sum())
best.order_by(col.revenu.desc()).show()  # WRONG: best.order_by(col.revenue.desc()).show()
#--- a09 join by a name only one side has
orders = db.table(Order)
both = orders.join(db.table(Customer), on="customer_id")  # WRONG: both = orders.join(db.table(Customer), on=Order.customer_id == Customer.id)
print(both.count())
#--- a10 typo in a window
class Ranked(Model):
    id = Order.id
    place = rank().over(Order.countr, order_by=Order.price)  # WRONG:     place = rank().over(Order.country, order_by=Order.price)


db.table(Order).select(Ranked).show()
#--- b01 text for a number
orders = db.table(Order)
orders.where(Order.price > "22").show()  # WRONG: orders.where(Order.price > 22).show()
#--- b02 number for a text
orders = db.table(Order)
orders.where(Order.country == 34).show()  # WRONG: orders.where(Order.country == "ES").show()
#--- b03 text for a date
orders = db.table(Order)
orders.where(Order.day >= "2026-01-01").show()  # WRONG: orders.where(Order.day >= date(2026, 1, 1)).show()
#--- b04 inserting text into a number
db.table(Product).insert(Product(sku=1, title="Pen", price=Decimal("1.5"), stock="2"))  # WRONG: db.table(Product).insert(Product(sku=1, title="Pen", price=Decimal("1.5"), stock=2))
#--- b05 inserting a float into a decimal
db.table(Product).insert(Product(sku=1, title="Pen", price=1.5, stock=2))  # WRONG: db.table(Product).insert(Product(sku=1, title="Pen", price=Decimal("1.5"), stock=2))
#--- b06 adding up a text
db.table(Order).select(total=Order.country.sum()).show()  # WRONG: db.table(Order).select(total=Order.quantity.sum()).show()
#--- b07 a text method on a number
db.table(Order).select(low=Order.quantity.lower()).show()  # WRONG: db.table(Order).select(low=Order.country.lower()).show()
#--- b08 decimal times float
for order in db.table(Order):
    print(order.price * 1.21)  # WRONG:     print(order.price * Decimal("1.21"))
#--- b09 joining a number with a text
orders = db.table(Order)
both = orders.join(db.table(Customer), on=Order.quantity == Customer.name)  # WRONG: both = orders.join(db.table(Customer), on=Order.customer_id == Customer.name)
print(both.count())
#--- b10 update with the wrong type
db.table(Customer).update("c1", {"vip": "yes"})  # WRONG: db.table(Customer).update("c1", {"vip": True})
#--- c01 method on a text that can be empty
for order in db.table(Order):
    print(order.note.upper())  # WRONG:     print((order.note or "").upper())
#--- c02 part of a moment that can be empty
for order in db.table(Order):
    print(order.paid_at.year)  # WRONG:     print(order.paid_at.year if order.paid_at else None)
#--- c03 arithmetic on a number that can be empty
for customer in db.table(Customer):
    print(customer.score * 2)  # WRONG:     print((customer.score or 0.0) * 2)
#--- c04 get may find nothing
order = db.table(Order).get("o1")
print(order.price)  # WRONG: print(order.price if order else None)
#--- c05 first may find nothing
dearest = db.table(Order).order_by(Order.price.desc()).first()
print(dearest.id)  # WRONG: print(dearest.id if dearest else None)
#--- c06 a record that can be empty
for order in db.table(Order):
    print(order.address.city)  # WRONG:     print(order.address.city if order.address else None)
#--- c07 a column of a left join
class Named(Model):
    order = Order.id
    name = Customer.name.optional()


for row in db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left").select(Named):
    print(row.name.upper())  # WRONG:     print((row.name or "").upper())
#--- c08 a total of no rows
class Totals(Model):
    revenue = Order.price.sum().optional()


for row in db.table(Order).where(Order.country == "XX").select(Totals):
    print(row.revenue + Decimal(1))  # WRONG:     print((row.revenue or Decimal(0)) + Decimal(1))
#--- c09 left join without saying that it can be empty
class Named(Model):
    order = Order.id
    name = Customer.name  # ALSO:     name = Customer.name.optional()


both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left")
both.select(Named).show()  # WRONG: both.select(Named).show()
#--- c10 there is no row before the first
class History(Model):
    id = Order.id
    before = Order.price.previous().over(order_by=Order.day).optional()


for row in db.table(Order).select(History):
    print(row.before + Decimal(1))  # WRONG:     print((row.before or Decimal(0)) + Decimal(1))
#--- d01 a column the joined table lacks
both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
both.select(Customer.price).show()  # WRONG: both.select(Order.price).show()
#--- d02 the column of the other table
both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
both.select(Order.name).show()  # WRONG: both.select(Customer.name).show()
#--- d03 the key of the joined table has another name
orders = db.table(Order)
both = orders.join(db.table(Customer), on=Order.customer_id == Customer.customer_id)  # WRONG: both = orders.join(db.table(Customer), on=Order.customer_id == Customer.id)
print(both.count())
#--- d04 a table that was not joined
both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
both.select(Customer.name, Product.title).show()  # WRONG: both.select(Customer.name, Order.price).show()
#--- d05 the far side of a semi join
known = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="semi")
known.select(Order.id, Customer.name).show()  # WRONG: known.select(Order.id, Order.price).show()
#--- d06 a column of the far side of an anti join
for row in db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="anti"):
    print(row.name)  # WRONG:     print(row.id)
#--- d07 typo in a column of the joined table
both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
both.select(Customer.name, Order.price).order_by(Customer.nmae).show()  # WRONG: both.select(Customer.name, Order.price).order_by(Customer.name).show()
#--- d08 the joined table calls it otherwise
both = db.table(Order).join(db.table(Product), on=Order.quantity == Product.sku)
both.select(Order.id, Product.name).show()  # WRONG: both.select(Order.id, Product.title).show()
#--- d09 typo on the second name of a table
Other = Order.alias()
pairs = db.table(Order).join(db.table(Other), on=Order.customer_id == Other.customer_id)
pairs.select(first=Order.id, second=Other.idd).show()  # WRONG: pairs.select(first=Order.id, second=Other.id).show()
#--- d10 a column of the joined table asked of this one
both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
both.where(Order.vip).select(Order.id).show()  # WRONG: both.where(Customer.vip).select(Order.id).show()
#--- e01 filtering rows by a total
orders = db.table(Order)
orders.where(Order.price.sum() > 100).show()  # WRONG: orders.where(Order.price > 100).show()
#--- e02 a total as a new column
orders = db.table(Order)
orders.with_columns(total=Order.price.sum()).show()  # WRONG: orders.with_columns(total=Order.price * Order.quantity).show()
#--- e03 a total of a total
db.table(Order).select(total=Order.price.sum().sum()).show()  # WRONG: db.table(Order).select(total=Order.price.sum()).show()
#--- e04 sorting a table by a total
orders = db.table(Order)
orders.order_by(count().desc()).show()  # WRONG: orders.order_by(Order.price.desc()).show()
#--- e05 groups of a limit by a total
orders = db.table(Order)
orders.limit(3, per=Order.price.sum()).show()  # WRONG: orders.limit(3, per=Order.country).show()
#--- e06 joining on a total
orders = db.table(Order)
both = orders.join(db.table(Customer), on=count() > 1)  # WRONG: both = orders.join(db.table(Customer), on=Order.customer_id == Customer.id)
print(both.count())
#--- e07 filtering groups before there are any
orders = db.table(Order)
orders.where(count() > 1).show()  # WRONG: orders.where(Order.quantity > 1).show()
#--- e08 the rows with the largest quantity
orders = db.table(Order)
orders.where(Order.quantity == Order.quantity.max()).show()  # WRONG: orders.order_by(Order.quantity.desc()).limit(1).show()
#--- e09 a share without over()
orders = db.table(Order)
orders.with_columns(share=Order.price / Order.price.sum()).show()  # WRONG: orders.with_columns(share=Order.price / Order.price.sum().over()).show()
#--- e10 a total times a column
orders = db.table(Order)
orders.select(Order.country, revenue=Order.price.sum() * Order.quantity).show()  # WRONG: orders.select(Order.country, revenue=(Order.price * Order.quantity).sum()).show()
#--- f01 typo on a row
for order in db.table(Order):
    print(order.prise)  # WRONG:     print(order.price)
#--- f02 typo on a row of an answer class
class ByCountry(Model):
    country = Order.country
    revenue = Order.price.sum()


for row in db.table(Order).select(ByCountry):
    print(row.revenu)  # WRONG:     print(row.revenue)
#--- f03 a column the answer doesn't have
class ByCountry(Model):
    country = Order.country
    revenue = Order.price.sum()


for row in db.table(Order).select(ByCountry):
    print(row.price)  # WRONG:     print(row.revenue)
#--- f04 typo on a row of named columns
for row in db.table(Order).select(Order.country, revenue=Order.price.sum()):
    print(row.revenu)  # WRONG:     print(row.revenue)
#--- f05 typo on a new column
for row in db.table(Order).with_columns(total=Order.price * Order.quantity):
    print(row.totl)  # WRONG:     print(row.total)
#--- f06 typo on a joined row
both = db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id)
for row in both.select(Customer.name, Order.price):
    print(row.nmae)  # WRONG:     print(row.name)
#--- f07 typo on the first row
found = db.table(Order).first()
if found is not None:
    print(found.contry)  # WRONG:     print(found.country)
#--- f08 what load() returns
loaded = db.table(Order).load("s3://raw/2026-12-22.csv")
print(loaded.file)  # WRONG: print(loaded.files)
#--- f09 an attribute a row never had
customer = db.table(Customer).get("c1")
if customer is not None:
    print(customer.full_name)  # WRONG:     print(customer.name)
#--- f10 a short name for a column
rows = db.table(Order).collect()
print(rows[0].qty)  # WRONG: print(rows[0].quantity)
