"""What an editor and a type checker see. Each line marked WRONG must be reported, and no other line."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import assert_type

from nabedra import (
    Column, Database, Model, Row, Table, Value, buckets, col, column, concat, count, dense_rank, greatest, least, rank,
    row_number, when,
)


class Address(Model):
    city: Column[str]
    zip: Column[str | None]


class Order(Model, table="orders", key="id"):
    id: Column[str]
    customer_id: Column[str]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    quantity: Column[int]
    at: Column[date]
    paid_at: Column[datetime]
    weight: Column[float]
    coupon: Column[str | None] = column(default=None)
    discount: Column[Decimal | None] = column(default=None, digits=12, scale=2)
    stars: Column[int | None] = column(default=None)
    tags: Column[list[str]]
    address: Column[Address]


class Customer(Model, table="customers", key="id"):
    id: Column[str]
    name: Column[str]


total = Order.price * Order.quantity
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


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


def rows(db: Database) -> None:
    orders, customers = db.table(Order), db.table(Customer)
    assert_type(orders, Table[Order])
    row = orders.collect()[0]
    assert_type(row, Order)
    assert_type(row.price, Decimal)
    assert_type(row.coupon, str | None)
    assert_type(row.tags, list[str])
    assert_type(row.address.city, str)
    assert_type(orders.first(), Order | None)
    assert_type(orders.get("a"), Order | None)
    assert_type(orders.count(), int)
    made = Order(id="a", customer_id="c", country="ES", price=Decimal(5), quantity=1, at=date(2026, 1, 1), paid_at=NOW,
                 weight=1.5, tags=["new"], address=Address(city="Vigo", zip=None))
    orders.insert(made, made)
    assert_type(orders.insert_many([made]), int)
    sale = orders.where(Order.price > 10, Order.at >= date(2026, 1, 1)).select(Sales).collect()[0]
    assert_type(sale.revenue, Decimal)
    assert_type(sale.month, date)
    assert_type(sale.buyers, int)
    best = orders.select(Sales).select(Ranked).where(Ranked.place <= 10)
    assert_type(best.collect()[0].place, int)
    assert_type(best.collect()[0].week, Decimal)
    orders.select(Sales).order_by(Sales.revenue.desc()).limit(3, per=Sales.month, skip=3)
    joined = orders.join(customers, on=Order.customer_id == Customer.id, how="left")
    assert_type(joined.collect(), list[Row])
    assert_type(orders.join(customers, on="id", how="semi").collect(), list[Order])
    for each in orders.where(Order.country.is_in(["ES", "PT"]) | Order.coupon.is_null()):
        assert_type(each, Order)
    assert_type(db.read("s3://raw/*.parquet", Order).collect(), list[Order])
    assert_type(db.read("s3://raw/*.csv", Order, bad_rows="keep").collect(), list[Row])
    assert_type(db.table("orders").collect()[0]["price"], Value)
    orders.select(Sales).save("sales", mode="replace", job="2026-12-22")
    with orders.stream(batch_rows=64) as batches:
        for batch in batches:
            assert_type(batch, list[Order])


def columns() -> None:
    assert_type(total, Column[Decimal])
    assert_type(Order.quantity * 2, Column[int])
    assert_type(Order.quantity * 0.5, Column[float])
    assert_type(Order.quantity * Decimal("0.5"), Column[Decimal])
    assert_type(Order.quantity / 2, Column[float])
    assert_type(1 - Order.price, Column[Decimal])
    assert_type(Order.weight + Order.quantity, Column[float])
    assert_type(Order.price - Order.discount, Column[Decimal | None])
    assert_type(Order.discount * 2, Column[Decimal | None])
    assert_type(Order.at + timedelta(days=7), Column[date])
    assert_type(Order.paid_at - timedelta(hours=1), Column[datetime])
    assert_type(-Order.quantity, Column[int])
    assert_type(Order.stars.abs(), Column[int | None])
    assert_type(Order.price.round(1), Column[Decimal])
    assert_type(Order.price.floor(), Column[int])
    assert_type(Order.weight.sqrt(), Column[float])
    assert_type(Order.quantity ** 2, Column[float])
    assert_type(Order.quantity // 2, Column[int])
    assert_type(Order.country.lower(), Column[str])
    assert_type(Order.coupon.lower(), Column[str | None])
    assert_type(Order.coupon.length(), Column[int | None])
    assert_type(Order.country.split("/"), Column[list[str]])
    assert_type(Order.country.extract("a"), Column[str | None])
    assert_type(concat(Order.country, "-", Order.id), Column[str])
    assert_type(concat(Order.country, Order.coupon), Column[str | None])
    assert_type(Order.paid_at.year(), Column[int])
    assert_type(Order.paid_at.trunc("day"), Column[date])
    assert_type(Order.paid_at.trunc_time("hour"), Column[datetime])
    assert_type(Order.at.add_months(1), Column[date])
    assert_type(Order.at.days_until(date(2026, 12, 31)), Column[int])
    assert_type(Order.country.to_int(), Column[int])
    assert_type(Order.country.to_int(errors="null"), Column[int | None])
    assert_type(Order.country.to_decimal(12, 2), Column[Decimal])
    assert_type(Order.coupon.to_date(), Column[date | None])
    assert_type(Order.coupon.fill_null("none"), Column[str])
    assert_type(Order.discount.fill_null(0), Column[Decimal])
    assert_type(Order.stars.fill_null(0), Column[int])
    assert_type(Order.quantity.null_if(0), Column[int | None])
    assert_type(Customer.name.optional(), Column[str | None])
    assert_type(Order.tags.list_get(0), Column[str | None])
    assert_type(Order.tags.list_length(), Column[int])
    assert_type(Order.address.field(Address.city), Column[str])
    assert_type(Order.address.field(Address.zip), Column[str | None])
    assert_type(greatest(Order.price, total), Column[Decimal])
    assert_type(least(Order.quantity, 10), Column[int])
    size = when(Order.price > 100, "big").when(Order.price > 10, "medium").otherwise("small")
    assert_type(size, Column[str])
    assert_type(when(Order.price > 100, Order.price).otherwise(0), Column[Decimal])
    assert_type(Order.price == Order.discount, Column[bool])
    assert_type((Order.price > 5) & ~(Order.coupon == "X"), Column[bool])


def totals() -> None:
    assert_type(count(), Column[int])
    assert_type(Order.coupon.count(), Column[int])
    assert_type(Order.quantity.sum(), Column[int])
    assert_type(Order.stars.sum(), Column[int | None])
    assert_type(Order.quantity.avg(), Column[float])
    assert_type(Order.price.avg(), Column[Decimal])
    assert_type(Order.quantity.percentile(0.5), Column[float])
    assert_type(Order.at.max(), Column[date])
    assert_type(Order.weight.stddev(), Column[float | None])
    assert_type(Order.coupon.to_list(), Column[list[str]])
    assert_type(Order.country.max_by(Order.price), Column[str])
    assert_type(Order.price.previous().over(order_by=Order.at), Column[Decimal | None])
    assert_type(Order.quantity.previous(default=0).over(order_by=Order.at), Column[int])
    assert_type(dense_rank().over(order_by=[Order.at, Order.price.desc()]), Column[int])
    assert_type(row_number().over(order_by=Order.at), Column[int])
    assert_type(buckets(4).over(order_by=Order.at), Column[int])


def by_name(db: Database) -> None:
    raw = db.read("orders/*.parquet")
    (raw.where(col.price > 5, col["unit price"] != 3, col.name.contains("a") | col.at.is_null())
        .select(country=col.country, revenue=col.price.sum(), month=col.at.trunc("month"), half=col.price / 2)
        .with_columns(rank=rank().over(col.month, order_by=col.revenue.desc()), name=col.country.fill_null("?").upper())
        .order_by(col.revenue.desc(), col.country)
        .limit(3, per=[col.month]))


def wrong(db: Database) -> None:
    orders, customers = db.table(Order), db.table(Customer)
    orders.where(Order.contry == "ES")  # WRONG
    orders.where(Order.price > "10")  # WRONG
    orders.where(Order.price > 0.5)  # WRONG
    orders.where(Order.country == 5)  # WRONG
    orders.where(Order.country == Order.quantity)  # WRONG
    orders.where(Order.at > 2026)  # WRONG
    orders.where(Order.at > "2026-01-01")  # WRONG
    orders.where(Order.price)  # WRONG
    orders.where("country = 'ES'")  # WRONG
    orders.where(Order.country.is_in("ES", "PT"))  # WRONG
    orders.where(Order.quantity.is_in(["1"]))  # WRONG
    orders.where(Order.price.between("1", "2"))  # WRONG
    orders.select(Sales).collect()[0].revenu  # WRONG
    orders.select(Sales).collect()[0].revenue.upper()  # WRONG
    orders.select(Sales).where(Sales.buyers > "3")  # WRONG
    orders.select(Sales).collect()[0].price  # WRONG
    Order.country.sum()  # WRONG
    Order.at.avg()  # WRONG
    Order.country.stddev()  # WRONG
    Order.country.percentile(0.5)  # WRONG
    Order.quantity.any()  # WRONG
    Order.price + Order.country  # WRONG
    Order.price * 0.5  # WRONG
    Order.price * Order.weight  # WRONG
    Order.country + "x"  # WRONG
    Order.at + 7  # WRONG
    -Order.country  # WRONG
    Order.price.contains("5")  # WRONG
    Order.country.contains(5)  # WRONG
    Order.price.lower()  # WRONG
    Order.country.slice("0")  # WRONG
    Order.quantity.trunc("month")  # WRONG
    Order.at.trunc("mounth")  # WRONG
    Order.at.trunc("hour")  # WRONG
    Order.at.hour()  # WRONG
    Order.country.year()  # WRONG
    Order.at.days_until("2026-12-31")  # WRONG
    Order.country.to_int(errors="none")  # WRONG
    Order.country.to_decimal(12)  # WRONG
    Order.coupon.fill_null(0)  # WRONG
    Order.stars.fill_null("0")  # WRONG
    Order.country.list_get(0)  # WRONG
    Order.tags.list_contains(3)  # WRONG
    concat(Order.country, Order.price)  # WRONG
    orders.collect()[0].coupon.upper()  # WRONG
    orders.collect()[0].discount + 1  # WRONG
    orders.first().price  # WRONG
    Order(id="a", customer_id="c", country="ES", price="5", quantity=1, at=date(2026, 1, 1), paid_at=NOW, weight=1.0, tags=[], address=Address(city="", zip=None))  # WRONG  # noqa: E501
    Order(id="a", country="ES")  # WRONG
    Address(city="Vigo", zip=5)  # WRONG
    orders.insert(Customer(id="a", name="Ana"))  # WRONG
    orders.insert({"id": "a"})  # WRONG
    orders.get(1.5)  # WRONG
    orders.join(customers, on=Order.id == Customer.id, how="lefft")  # WRONG
    orders.join(Customer, on=Order.id == Customer.id)  # WRONG
    orders.join(customers, on=Customer.name)  # WRONG
    orders.union(customers)  # WRONG
    orders.group_by(Order.country)  # WRONG
    orders.filter(Order.price > 5)  # WRONG
    when(Order.price > 1, "big").otherwise(5)  # WRONG
    when(Order.price, "big")  # WRONG
    orders.limit("3")  # WRONG
    orders.limit(3, per="country")  # WRONG
    orders.order_by("price")  # WRONG
    orders.select(revenue="sum")  # WRONG
    orders.select("country")  # WRONG
    orders.select(price=Order.price.desc())  # WRONG
    orders.with_columns(Order.price * 2)  # WRONG
    orders.save("copy", mode="overwrite")  # WRONG
    Order.price.sum().over(order_by="at")  # WRONG
    Order.price.sum().over(order_by=Order.at, last="7 days")  # WRONG
    db.table(Order.price)  # WRONG
    db.read("orders.csv", Order, bad_rows="ignore")  # WRONG
    Order.price > 5 & Order.quantity < 3  # WRONG
