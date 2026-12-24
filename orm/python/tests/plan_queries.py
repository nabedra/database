"""Right questions, one function each. plan_vectors.py keeps the plan each one must send.

Both type checkers read this file in strict mode, so it also shows that right programs have no complaint.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from nabedra import (
    Column, Database, Model, Query, Row, buckets, col, column, concat, count, dense_rank, greatest, least, rank,
    row_number, when,
)


class Order(Model, table="orders", key="id"):
    id: Column[str]
    customer_id: Column[str]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    quantity: Column[int]
    at: Column[date]
    coupon: Column[str | None] = column(default=None)


class Customer(Model, table="customers", key="id"):
    id: Column[str]
    name: Column[str]
    country: Column[str]


class Address(Model):
    city: Column[str]
    zip: Column[str | None]


class Visit(Model, table="visits", key="id"):
    id: Column[int]
    started: Column[datetime]
    ended: Column[datetime | None]
    page: Column[str]
    seconds: Column[float]
    weight: Column[float | None]
    paid: Column[bool]
    tags: Column[list[str]]
    address: Column[Address]
    body: Column[bytes]


class Reading(Model, table="readings", key="id"):
    id: Column[int]
    place: Column[int] = column(bits=16)
    level: Column[int] = column(bits=32)
    heat: Column[float] = column(bits=32)
    near: Column[list[int]] = column(bits=8)
    marks: Column[list[int | None]] = column(bits=8)


class Sales(Model):
    country = Order.country
    month = Order.at.trunc("month")
    revenue = (Order.price * Order.quantity).sum()
    buyers = Order.customer_id.count_distinct()


# Steps

def whole_table(db: Database) -> Query[Order]:
    return db.table(Order)


def where_all(db: Database) -> Query[Order]:
    return db.table(Order).where(Order.price > Decimal("10.00"), Order.country == "ES").where(Order.quantity >= 2)


def where_any(db: Database) -> Query[Order]:
    return db.table(Order).where(Order.country.is_in(["ES", "PT"]) | Order.coupon.is_null(), ~(Order.price < 5))


def the_example_of_the_plan(db: Database) -> Query[Sales]:
    return (db.table(Order)
        .where(Order.at >= date(2026, 1, 1))
        .select(Sales)
        .order_by(Sales.revenue.desc())
        .limit(10, per=Sales.month))


def select_columns_and_calculations(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.id, Order.price, total=Order.price * Order.quantity)


def select_totals_without_groups(db: Database) -> Query[Row]:
    return db.table(Order).select(orders=count(), revenue=Order.price.sum(), dearest=Order.price.max())


def a_column_keeps_its_model_after_select(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.country, orders=count()).order_by(Order.country, col.orders.desc())


def select_a_model_by_name(db: Database) -> Query[Customer]:
    return db.table(Order).select(id=Order.customer_id, name=Order.country, country=Order.country).select(Customer)


def with_columns_adds_and_replaces(db: Database) -> Query[Row]:
    return db.table(Order).with_columns(price=Order.price * 2, total=Order.price * Order.quantity)


def columns_by_name(db: Database) -> Query[Row]:
    return (db.table(Order)
        .where(col.price > 5, col["country"] != "ES")
        .select(country=col.country, revenue=col.price.sum())
        .where(col.revenue > 100))


def join_inner(db: Database) -> Query[Row]:
    return (db.table(Order)
        .join(db.table(Customer), on=Order.customer_id == Customer.id)
        .select(Order.id, Customer.name))


def join_left_with_an_optional_answer(db: Database) -> Query[Model]:
    class Buyer(Model):
        order = Order.id
        name = Customer.name.optional()
        known = Customer.name.fill_null("?")

    return db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left").select(Buyer)


def join_right(db: Database) -> Query[Row]:
    return (db.table(Order)
        .join(db.table(Customer), on=Order.customer_id == Customer.id, how="right")
        .select(Customer.id, price=Order.price))


def join_full(db: Database) -> Query[Row]:
    return (db.table(Order)
        .join(db.table(Customer), on=(Order.customer_id == Customer.id) & (Order.country == Customer.country), how="full")
        .select(order=Order.id, customer=Customer.id))


def join_semi(db: Database) -> Query[Order]:
    return db.table(Order).join(db.table(Customer).where(Customer.country == "PT"),
                                on=Order.customer_id == Customer.id, how="semi")


def join_anti(db: Database) -> Query[Order]:
    return db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="anti")


def join_by_name_keeps_the_column_once(db: Database) -> Query[Row]:
    people = db.table(Customer).select(customer_id=Customer.id, name=Customer.name)
    return db.table(Order).select(Order.customer_id, Order.price).join(people, on="customer_id")


def join_by_name_right(db: Database) -> Query[Row]:
    people = db.table(Customer).select(customer_id=Customer.id, name=Customer.name)
    return db.table(Order).select(Order.price, Order.customer_id).join(people, on="customer_id", how="right")


def join_by_name_full(db: Database) -> Query[Row]:
    people = db.table(Customer).select(customer_id=Customer.id, name=Customer.name)
    return db.table(Order).select(Order.customer_id, Order.price).join(people, on="customer_id", how="full")


def join_by_name_semi(db: Database) -> Query[Order]:
    return db.table(Order).join(db.table(Customer), on="country", how="semi")


def join_with_itself(db: Database) -> Query[Row]:
    Other = Order.alias()
    return (db.table(Order)
        .join(db.table(Other), on=(Order.country == Other.country) & (Order.price < Other.price))
        .select(Order.id, dearer=Other.id))


def order_by_several(db: Database) -> Query[Order]:
    return db.table(Order).order_by(Order.country, Order.price.desc(), Order.coupon.asc(nulls_first=True),
                                    Order.at.desc(nulls_first=True))


def limit_and_skip(db: Database) -> Query[Order]:
    return db.table(Order).order_by(Order.id).limit(20, skip=40)


def limit_per_several(db: Database) -> Query[Order]:
    return db.table(Order).order_by(Order.price.desc()).limit(3, per=[Order.country, Order.at.year()])


def distinct_rows(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.country).distinct()


def union_of_two(db: Database) -> Query[Row]:
    return (db.table(Order).select(place=Order.country, amount=Order.quantity)
        .union(db.table(Customer).select(place=Customer.country, amount=Customer.name.length()))
        .distinct())


def explode_a_list(db: Database) -> Query[Row]:
    return db.table(Visit).explode(Visit.tags).select(tag=col.tags, visits=count()).order_by(col.visits.desc())


def explode_split_text(db: Database) -> Query[Row]:
    return db.table(Visit).with_columns(word=Visit.page.split("/")).explode(col.word).select(col.word)


def two_totals_in_two_steps(db: Database) -> Query[Row]:
    return (db.table(Order)
        .select(Order.customer_id, spent=Order.price.sum())
        .select(average=col.spent.avg(), customers=count()))


def filter_after_a_total(db: Database) -> Query[Sales]:
    return db.table(Order).select(Sales).where(Sales.revenue > 1000, Sales.buyers >= 10)


# Files

def read_parquet_with_a_model(db: Database) -> Query[Order]:
    return db.read("s3://raw/orders/*.parquet", Order).where(Order.quantity > 1)


def read_csv_and_skip_bad_rows(db: Database) -> Query[Order]:
    return db.read("s3://raw/orders/*.csv.gz", Order, bad_rows="skip")


def read_json_and_keep_bad_rows(db: Database) -> Query[Row]:
    return db.read("s3://raw/customers/*.jsonl", Customer, bad_rows="keep").where(~col.bad_row.is_null())


def read_with_a_given_format(db: Database) -> Query[Customer]:
    return db.read("s3://raw/customers/2026", Customer, format="csv")


def join_files_with_a_table(db: Database) -> Query[Row]:
    return (db.table(Order)
        .join(db.read("s3://raw/customers.parquet", Customer), on=Order.customer_id == Customer.id)
        .select(Order.id, Customer.name))


# Totals over other rows

def over_everything(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.id, share=Order.price / Order.price.sum().over())


def over_groups(db: Database) -> Query[Row]:
    return db.table(Order).with_columns(usual=Order.price.avg().over(Order.country, Order.at.year()))


def over_the_rows_so_far(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.id, so_far=Order.quantity.sum().over(Order.country, order_by=Order.at))


def over_the_last_rows(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.id, recent=Order.price.max().over(order_by=[Order.at, Order.id.desc()], last=7))


def over_the_last_days(db: Database) -> Query[Row]:
    return (db.table(Order)
        .select(Order.at, sold=Order.quantity.sum())
        .select(Order.at, week=col.sold.sum().over(order_by=Order.at, last=timedelta(days=7))))


def ranks(db: Database) -> Query[Row]:
    dearest = Order.price.desc()
    return db.table(Order).select(
        Order.id,
        place=rank().over(Order.country, order_by=dearest),
        dense=dense_rank().over(Order.country, order_by=dearest),
        number=row_number().over(order_by=Order.id),
        quarter=buckets(4).over(order_by=dearest),
    )


def neighbours(db: Database) -> Query[Row]:
    return db.table(Order).select(
        Order.id,
        before=Order.price.previous().over(Order.customer_id, order_by=Order.at),
        two_before=Order.quantity.previous(2, default=0).over(Order.customer_id, order_by=Order.at),
        after=Order.price.next().over(Order.customer_id, order_by=Order.at),
        opening=Order.price.first().over(Order.customer_id, order_by=Order.at),
        latest=Order.price.last().over(Order.customer_id, order_by=Order.at),
    )


# Functions

def math_on_decimals_and_ints(db: Database) -> Query[Row]:
    return db.table(Order).select(
        plus=Order.price + 1, minus=1 - Order.price, times=Order.price * Decimal("1.21"), over=Order.price / 3,
        rest=Order.price % 10, half=Order.quantity // 2, ratio=Order.quantity / 2, taxed=Order.quantity * Decimal("0.21"),
        negative=-Order.price, size=abs(Order.price), whole=Order.price.round(), tenths=Order.price.round(1),
        floor=Order.price.floor(), ceil=Order.price.ceil(), sign=Order.price.sign(),
    )


def math_on_small_numbers(db: Database) -> Query[Row]:
    place, heat = Reading.place, Reading.heat
    return db.table(Reading).select(
        half=place // 2, more=place + 1, less=1000 - place, times=place * 3, rest=place % 10, ratio=place / 2,
        both=Reading.level // place, part=place * 0.5, exact=place * Decimal("0.05"), total=place.sum().over(),
        most=greatest(place, 5), filled=place.null_if(100000).fill_null(0), kind=when(place > 100000, 1).otherwise(place),
        warm=heat * 0.5, warmer=heat + 1, cold=heat / 2)


def rounding_a_decimal(db: Database) -> Query[Row]:
    """9999999999.99 rounds to 10000000000, which has a digit more. What comes after keeps that type."""
    return db.table(Order).select(
        whole=Order.price.round(), tens=Order.price.round(-1), same=Order.price.round(5), mean=Order.price.round().avg().over(),
        up=Order.price.round() > Order.price, either=when(Order.quantity > 1, Order.price.round()).otherwise(Order.price))


def lists_of_small_numbers(db: Database) -> Query[Row]:
    """Two lists of one item type are one type, also when only one of them can have empty items."""
    near, marks = Reading.near, Reading.marks
    return db.table(Reading).select(
        has=marks.list_contains(7), never=marks.list_contains(300), first=near.list_get(0), same=near == marks, alike=marks.same_as(near),
        either=when(Reading.place > 0, near).otherwise(marks), other=when(Reading.place > 0, marks).otherwise(near),
        before=near.list_get(0).previous(default=0).over(order_by=Reading.id))


def union_of_lists(db: Database) -> Query[Row]:
    return (db.table(Reading).select(Reading.id, seen=Reading.near)
        .union(db.table(Reading).select(Reading.id, seen=Reading.marks)))


def not_a_number_as_a_value(db: Database) -> Query[Row]:
    """A value alone is a column too: as a group, and in what over() looks at."""
    nan = float("nan")
    return db.table(Visit).select(odd=Visit.seconds.is_in([nan]), visits=count(), most=when(Visit.paid, nan).otherwise(0.0).max())


def infinities_in_totals(db: Database) -> Query[Row]:
    """Between two infinities there is no number, and a column that never changes goes with no other."""
    high, low = float("inf"), float("-inf")
    return db.table(Visit).select(
        up=when(Visit.paid, high).otherwise(Visit.seconds).percentile(0.5),
        down=when(Visit.paid, low).otherwise(Visit.seconds).percentile(0.5),
        both=when(Visit.paid, high).otherwise(low).percentile(0.3), all=when(Visit.paid, high).percentile(0.25),
        still=(Visit.id - Visit.id).correlation(when(Visit.paid, high).otherwise(Visit.seconds)),
        moves=Visit.id.correlation(when(Visit.paid, high).otherwise(Visit.seconds)))


def a_filter_after_what_fails(db: Database) -> Query[Row]:
    """The visit with id 1 divides by zero, and the filter removes it, whatever the server does first."""
    return (db.table(Visit).with_columns(share=Visit.id / (Visit.id - 1), place=row_number().over(order_by=Visit.id))
        .explode(Visit.tags).where(Visit.id.to_float().ceil() > 1).select(col.share, col.place))


def an_empty_condition_before_what_fails(db: Database) -> Query[Row]:
    return (db.table(Order).where(Order.coupon != "X").where(Order.quantity / Order.coupon.fill_null("").length() > 1)
            .select(Order.id))


def a_filter_on_one_side_of_a_full_join(db: Database) -> Query[Row]:
    return (db.table(Order).with_columns(share=Order.quantity / (Order.quantity - 1))
            .join(db.table(Customer), on=Order.customer_id == Customer.id, how="full")
            .where(Order.quantity.to_float() > 1, Order.quantity.fill_null(0) > 1).select(Order.id, col.share))


def a_full_join_that_asks_one_side_only(db: Database) -> Query[Row]:
    """A customer without an order has neither of the two columns, though the join wants them equal."""
    return (db.table(Order).join(db.table(Customer), on=Order.coupon == Order.country, how="full")
            .select(name=Customer.name, either=Order.coupon.fill_null(Order.country)))


def a_value_next_to_a_total(db: Database) -> Query[Row]:
    """The value is no group, so there is one row also without orders, and the total can be empty."""
    return (db.table(Order).where(Order.quantity > 1000)
            .select(label=concat("all ", "orders"), revenue=Order.price.sum().optional(), orders=count()))


def windows_over_values(db: Database) -> Query[Row]:
    nan = float("nan")
    return db.table(Visit).select(
        Visit.id, place=row_number().over(order_by=[Visit.seconds == nan, Visit.id]),
        total=Visit.weight.fill_null(nan).sum().over(Visit.page))


def math_on_floats(db: Database) -> Query[Row]:
    x = Visit.seconds
    return db.table(Visit).select(
        root=x.sqrt(), square=x ** 2, cube=x.pow(3), e=x.exp(), ln=x.ln(), log10=x.log10(), log2=x.log2(),
        sin=x.sin(), cos=x.cos(), tan=x.tan(), angle=x.atan2(1.5), sized=x.abs() * 0.5 + 1, id_too=Visit.id * 0.5,
        weighted=x * Visit.weight,
    )


def comparisons(db: Database) -> Query[Row]:
    return db.table(Order).select(
        eq=Order.country == "ES", ne=Order.country != "ES", lt=Order.price < 10, le=Order.price <= Decimal("9.99"),
        gt=Order.quantity > 1, ge=Order.at >= date(2026, 1, 31), between=Order.price.between(5, Decimal("7.5")),
        one_of=Order.quantity.is_in([1, 2, 3]), empty=Order.coupon.is_null(), same=Order.coupon.same_as("X"),
        greatest=greatest(Order.price, Order.price * 2), least=least(Order.quantity, 10),
        coupon=Order.coupon == Order.country,
    )


def conditions(db: Database) -> Query[Row]:
    cheap, spanish = Order.price < 10, Order.country == "ES"
    size = when(Order.price > 100, "big").when(Order.price > 10, "medium").otherwise("small")
    return db.table(Order).select(
        both=cheap & spanish, either=cheap | spanish, neither=~(cheap | spanish), size=size,
        maybe=when(spanish, Order.price), money=when(spanish, Order.price).otherwise(0),
        mixed=when(spanish, 1).otherwise(Decimal("0.5")),
    )


def empty_values(db: Database) -> Query[Row]:
    return db.table(Order).select(
        coupon=Order.coupon.fill_null("none"), first=Order.coupon.fill_null(Order.country),
        safe=Order.price / Order.quantity.null_if(0),
    )


def text_functions(db: Database) -> Query[Row]:
    page = Visit.page
    return db.table(Visit).select(
        lower=page.lower(), upper=page.upper(), title=page.title(), trim=page.trim(), start=page.trim_start(),
        end=page.trim_end(), length=page.length(), contains=page.contains("shop"), starts=page.starts_with("/"),
        ends=page.ends_with(".html"), find=page.find("?"), matches=page.matches(r"^/\d+"),
        extract=page.extract(r"/(\w+)/(\d+)", 2), whole=page.extract(r"\d+"), replace=page.replace("-", " "),
        digits=page.replace_matches(r"\D+", ""), slice=page.slice(0, 2), rest=page.slice(1), split=page.split("/"),
        joined=concat(page, "#", Visit.address.field(Address.city)), left=page.pad_start(10, "0"), right=page.pad_end(10),
        repeat=page.repeat(2), reverse=page.reverse(), sha=page.sha256(),
    )


def date_functions(db: Database) -> Query[Row]:
    at, started = Order.at, Visit.started
    return (db.table(Order).join(db.table(Visit), on=Order.quantity == Visit.id).select(
        year=at.year(), quarter=at.quarter(), month=at.month(), week=at.week(), day=at.day(), weekday=at.weekday(),
        day_of_year=at.day_of_year(), first=at.trunc("quarter"), last=at.last_day(), next_week=at + timedelta(days=7),
        week_ago=at - timedelta(days=7), later=at.add_days(Order.quantity), next_month=at.add_months(1),
        days=at.days_until(date(2026, 12, 31)), months=at.months_until(date(2026, 12, 31)), text=at.format("dd/MM/yyyy"),
        hour=started.hour(), minute=started.minute(), second=started.second(), hourly=started.trunc_time("hour"),
        started_on=started.trunc("day"), soon=started.add_seconds(90), sooner=started - timedelta(minutes=5),
        took=started.seconds_until(Visit.ended), there=started.in_zone("Europe/Madrid"),
        old=started < datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=timezone.utc),
    ))


def conversions(db: Database) -> Query[Row]:
    page = Visit.page
    return db.table(Visit).select(
        text=Visit.id.to_text(), number=page.to_int(), number_or_not=page.to_int(errors="null"), real=page.to_float(),
        money=page.to_decimal(12, 2), money_or_not=page.to_decimal(12, 2, errors="null"), yes=page.to_bool(),
        day=Visit.started.to_date(), day_from_text=page.to_date("dd/MM/yyyy", errors="null"),
        plain_day=page.to_date(errors="null"), moment=page.to_timestamp(), since_1970=Visit.id.to_timestamp(),
    )


def lists_and_records(db: Database) -> Query[Row]:
    return db.table(Visit).select(
        many=Visit.tags.list_length(), news=Visit.tags.list_contains("new"), first=Visit.tags.list_get(0),
        city=Visit.address.field(Address.city), zip=Visit.address.field("zip"), body=Visit.body == b"\x00\xff",
    )


def totals(db: Database) -> Query[Row]:
    return db.table(Visit).select(
        Visit.page, visits=count(), ended=Visit.ended.count(), days=Visit.started.trunc("day").count_distinct(),
        about=Visit.id.count_distinct(error=0.01), pairs=Visit.id.count_distinct(Visit.page), total=Visit.seconds.sum(),
        ids=Visit.id.sum(), mean=Visit.id.avg(), shortest=Visit.seconds.min(), longest=Visit.seconds.max(),
        median=Visit.seconds.percentile(0.5), p95=Visit.id.percentile(0.95, error=0.01), spread=Visit.seconds.stddev(),
        variance=Visit.seconds.variance(), together=Visit.seconds.correlation(Visit.weight), any_paid=Visit.paid.any(),
        all_paid=Visit.paid.all(), first_page=Visit.address.min_by(Visit.started), last_id=Visit.id.max_by(Visit.started),
        ids_list=Visit.id.to_list(),
    )


def totals_of_decimals(db: Database) -> Query[Row]:
    return db.table(Order).select(Order.country, total=Order.price.sum(), mean=Order.price.avg(),
                                  median=Order.price.percentile(0.5), net=(Order.price * Decimal("0.79")).sum() / count())


# OLTP

def oltp_filter_sort_and_limit(db: Database) -> Query[Row]:
    return (db.table(Customer)
        .where(Customer.country.is_in(["ES", "PT"]), ~Customer.name.is_null())
        .select(Customer.id, person=Customer.name)
        .order_by(Customer.id.desc())
        .limit(10, skip=20))
