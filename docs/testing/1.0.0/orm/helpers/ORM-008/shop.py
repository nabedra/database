from datetime import date, datetime
from decimal import Decimal

from nabedra import Column, Model, column


class Address(Model):
    city: Column[str]
    zip: Column[str | None]


class Order(Model, table="orders", key="id"):
    id: Column[str]
    customer_id: Column[str]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    quantity: Column[int]
    day: Column[date]
    paid_at: Column[datetime | None] = column(default=None)
    note: Column[str | None] = column(default=None)
    express: Column[bool]
    weight: Column[float]
    tags: Column[list[str]] = column(default=[])
    address: Column[Address | None] = column(default=None)


class Customer(Model, table="customers", key="id"):
    id: Column[str]
    name: Column[str]
    country: Column[str]
    joined: Column[date]
    vip: Column[bool]
    score: Column[float | None] = column(default=None)


class Product(Model, table="products", key="sku"):
    sku: Column[int]
    title: Column[str]
    price: Column[Decimal]
    stock: Column[int]


class Event(Model, table="events", key="id"):
    id: Column[int]
    user_id: Column[str]
    kind: Column[str]
    at: Column[datetime]
    payload: Column[bytes]
    ms: Column[int]
