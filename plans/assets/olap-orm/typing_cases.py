"""What an editor and a type checker see. Lines marked WRONG must be reported, all others must not.

Run mypy --strict and pyright over this file and compare the lines.
"""
from datetime import date, timedelta
from decimal import Decimal
from typing import assert_type

from sketch import Column, Database, Model, Row, col, column, count, rank, when


class Order(Model, table="orders", key="id"):
    id: Column[str]
    customer_id: Column[str]
    country: Column[str]
    price: Column[Decimal]
    quantity: Column[int]
    at: Column[date]
    coupon: Column[str | None] = column(default=None)


class Customer(Model, table="customers", key="id"):
    id: Column[str]
    name: Column[str]


total = Order.price * Order.quantity


class Sales(Model):
    country = Order.country
    month = Order.at.trunc("month")
    revenue = total.sum()
    buyers = Order.customer_id.count_distinct()


class Ranked(Model):
    country = Sales.country
    revenue = Sales.revenue
    place = rank().over(Sales.month, order_by=Sales.revenue.desc())
    week = Sales.revenue.sum().over(Sales.country, order_by=Sales.month, last=timedelta(days=7))


def right(db: Database) -> None:
    orders, customers = db.table(Order), db.table(Customer)
    row = orders.collect()[0]
    assert_type(row, Order)
    assert_type(row.price, Decimal)
    assert_type(row.coupon, str | None)
    Order(id="a", customer_id="c", country="ES", price=Decimal(5), quantity=1, at=date(2026, 1, 1))
    sale = orders.where(Order.price > 10, Order.at >= date(2026, 1, 1)).select(Sales).collect()[0]
    assert_type(sale.revenue, Decimal)
    assert_type(sale.month, date)
    assert_type(sale.buyers, int)
    best = orders.select(Sales).select(Ranked).where(Ranked.place <= 10)
    assert_type(best.collect()[0].place, int)
    orders.select(Sales).order_by(Sales.revenue.desc()).limit(3, per=Sales.month)
    joined = orders.join(customers, on=Order.customer_id == Customer.id, how="left")
    assert_type(joined.collect(), list[Row])
    assert_type(orders.join(customers, on="id", how="semi").collect(), list[Order])
    size = when(Order.price > 100, "big").when(Order.price > 10, "medium").otherwise("small")
    assert_type(size, Column[str])
    assert_type(Order.coupon.fill_null("none"), Column[str])
    assert_type(Customer.name.optional(), Column[str | None])
    db.read("orders/*.parquet").where(col.price > 5).select(country=col.country, revenue=col.price.sum())
    for each in orders.where(Order.country.is_in(["ES", "PT"]) | Order.coupon.is_null()):
        assert_type(each, Order)


def wrong(db: Database) -> None:
    orders = db.table(Order)
    orders.where(Order.contry == "ES")  # WRONG
    orders.where(Order.price > "10")  # WRONG
    orders.where(Order.country == 5)  # WRONG
    orders.where(Order.at > 2026)  # WRONG
    orders.where(Order.price)  # WRONG
    orders.where("country = 'ES'")  # WRONG
    orders.select(Sales).collect()[0].revenu  # WRONG
    orders.select(Sales).collect()[0].revenue.upper()  # WRONG
    orders.select(Sales).where(Sales.buyers > "3")  # WRONG
    Order.country.sum()  # WRONG
    Order.price + Order.country  # WRONG
    Order.price.contains("5")  # WRONG
    Order.quantity.trunc("month")  # WRONG
    Order.at.trunc("mounth")  # WRONG
    orders.collect()[0].coupon.upper()  # WRONG
    Order(id="a", customer_id="c", country="ES", price="5", quantity=1, at=date(2026, 1, 1))  # WRONG
    Order(id="a", country="ES", price=Decimal(5), quantity=1, at=date(2026, 1, 1))  # WRONG
    orders.join(db.table(Customer), on=Order.id == Customer.id, how="lefft")  # WRONG
    orders.group_by(Order.country)  # WRONG
    when(Order.price > 1, "big").otherwise(5)  # WRONG
    orders.limit("3")  # WRONG
    orders.order_by("price")  # WRONG
    orders.select(revenue="sum")  # WRONG
    Order.price > 5 & Order.quantity < 3  # WRONG
