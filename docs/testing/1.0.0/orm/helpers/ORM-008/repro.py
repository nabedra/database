"""Not part of the 60: what a user meets when the documented forms give rows without types."""
from decimal import Decimal

from nabedra import Database, count
from shop import Order

db = Database("http://127.0.0.1:18608/py/x", token="t", mode="olap")

# The first query of "Ask questions" in the README, and using what it returns.
for row in db.table(Order).select(Order.country, revenue=Order.price.sum(), orders=count()):
    print(row.country.upper())
    print(row.revenue + Decimal(1))
    print(row.orders + 1)
