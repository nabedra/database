"""cases.py for AsyncDatabase: what is awaited has the type that Database gives. Lines marked WRONG must be reported."""
from datetime import date
from decimal import Decimal
from typing import assert_type

from cases import Address, Customer, NOW, Order, Ranked, Sales
from nabedra import AsyncDatabase, AsyncQuery, AsyncTable, Database, Loaded, Row, TableInfo, Value, col


async def rows(db: AsyncDatabase) -> None:
    orders, customers = db.table(Order), db.table(Customer)
    assert_type(orders, AsyncTable[Order])
    assert_type(await db.create_table(Order), AsyncTable[Order])
    row = (await orders.collect())[0]
    assert_type(row, Order)
    assert_type(row.price, Decimal)
    assert_type(await orders.first(), Order | None)
    assert_type(await orders.get("a"), Order | None)
    assert_type(await orders.count(), int)
    assert_type(await orders.explain(), str)
    assert_type(await orders.describe(), TableInfo)
    made = Order(id="a", customer_id="c", country="ES", price=Decimal(5), quantity=1, at=date(2026, 1, 1), paid_at=NOW,
                 weight=1.5, tags=["new"], address=Address(city="Vigo", zip=None))
    await orders.insert(made, made)
    assert_type(await orders.insert_many([made]), int)
    assert_type(await orders.update("a", {"quantity": 2}), bool)
    assert_type(await orders.delete("a"), bool)
    assert_type(await orders.load("s3://raw/*.csv"), Loaded)
    assert_type(await orders.export("s3://lake/orders"), int)
    sales = orders.where(Order.price > 10).select(Sales)
    assert_type(sales, AsyncQuery[Sales])
    assert_type((await sales.collect())[0].revenue, Decimal)
    best = sales.select(Ranked).where(Ranked.place <= 10).order_by(Ranked.place).limit(3)
    assert_type((await best.collect())[0].week, Decimal)
    joined = orders.join(customers, on=Order.customer_id == Customer.id, how="left")
    assert_type(await joined.collect(), list[Row])
    assert_type(await orders.join(customers, on="id", how="semi").collect(), list[Order])
    async for each in orders.where(Order.country.is_in(["ES", "PT"])):
        assert_type(each, Order)
    assert_type(await db.read("s3://raw/*.parquet", Order).collect(), list[Order])
    assert_type(await db.read("s3://raw/*.csv", Order, bad_rows="keep").collect(), list[Row])
    raw = await db.read("s3://raw/*.csv")
    assert_type(raw, AsyncQuery[Row])
    assert_type(await raw.where(col.price > 5).select(col.country).collect(), list[Row])
    named = await db.table("orders")
    assert_type(named, AsyncTable[Row])
    assert_type((await named.collect())[0]["price"], Value)
    assert_type(await db.tables(), list[AsyncTable[Row]])
    assert_type(await sales.save("sales", mode="replace", job="2026-12-22"), int)
    async with orders.stream(batch_rows=64) as batches:
        async for batch in batches:
            assert_type(batch, list[Order])


async def wrong(db: AsyncDatabase, other: Database) -> None:
    orders = db.table(Order)
    orders.collect()[0]  # WRONG
    orders.count() + 1  # WRONG
    for _ in orders:  # WRONG
        pass
    (await orders.first()).price  # WRONG
    (await orders.collect())[0].contry  # WRONG
    db.table("orders").where(col.price > 5)  # WRONG
    db.read("s3://raw/*.csv").where(col.price > 5)  # WRONG
    await orders.insert(Customer(id="a", name="Ana"))  # WRONG
    orders.join(other.table(Customer), on=Order.customer_id == Customer.id)  # WRONG
    orders.union(other.table(Order))  # WRONG
    await orders.save("copy", mode="overwrite")  # WRONG
    with db:  # WRONG
        pass
