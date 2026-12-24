"""Wrong questions, one function each, with the message both ORMs must give.

{0}, {1}... in a message are what the languages write differently: Python first, then TypeScript.
Type checkers don't read this file: they already refuse most of it.
"""
from datetime import date, datetime, timedelta
from decimal import Decimal

from nabedra import Column, Model, buckets, col, column, concat, count, greatest, rank, when
from plan_queries import Customer, Order, Reading, Visit


def wrong(message, *names, only=False):
    def keep(function):
        function.mistake = {"message": message, "names": names, "only": only}
        return function
    return keep


ORDER = ("Order", "orders")


# Columns

@wrong('{0} has no column "contry". Did you mean "country"?', ORDER)
def a_misspelled_column(db):
    db.table(Order).where(Order.contry == "ES")


@wrong('{0} has no column "colour". It has: id, customer_id, country, price, quantity, at, coupon.', ORDER)
def a_column_that_is_not_there(db):
    db.table(Order).where(Order.colour == "red")


@wrong('There is no column "revenu" in this step. Did you mean "revenue"?')
def a_misspelled_name_of_this_step(db):
    db.table(Order).select(Order.country, revenue=Order.price.sum()).order_by(col.revenu)


@wrong('There is no column "stock" in this step. It has: country, revenue.')
def a_name_that_is_not_in_this_step(db):
    db.table(Order).select(Order.country, revenue=Order.price.sum()).where(col.stock > 1)


@wrong("{0}.name is not in this step. Did you forget to join {0}?", ("Customer", "customers"))
def a_table_that_was_not_joined(db):
    db.table(Order).where(Customer.name == "Ana")


@wrong("{0}.price is no longer here: this step has country, orders. Add it to the select() before.", ORDER)
def a_column_that_select_left_out(db):
    db.table(Order).select(Order.country, orders=count()).where(Order.price > 5)


@wrong("{0}.price was replaced in an earlier step. Write {1} for the new one.", ORDER, ("col.price", "s => s.price"))
def a_column_that_was_replaced(db):
    db.table(Order).with_columns(price=Order.price * 2).where(Order.price > 5)


@wrong('Two tables have a column "country". Write {0}.country or {1}.country.', ORDER, ("Customer", "customers"))
def a_name_that_two_tables_have(db):
    db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id).where(col.country == "ES")


@wrong('select() has two columns called "id". Give one another name: {0}.',
       ("select(other_id=...)", "select({ other_id: ... })"), only=True)
def two_columns_with_one_name(db):
    db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id).select(Order.id, Customer.id)


@wrong('Two tables have a column "id". Pick the columns with select() after the join, and give one of them another name.')
def an_answer_with_two_equal_names(db):
    db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id).collect()


@wrong('A calculation needs a name. Write {0} for the calculation on "price".', ("select(total=...)", "select({ total: ... })"),
       only=True)
def a_calculation_without_a_name(db):
    db.table(Order).select(Order.country, Order.price.sum())


# Types

@wrong('"country" is text, so it can\'t be compared with 5. Write "5".')
def a_text_compared_with_a_number(db):
    db.table(Order).where(Order.country == 5)


@wrong('"price" is a decimal, so it can\'t be compared with "10". Write Decimal("10").', only=True)
def a_decimal_compared_with_a_text(db):
    db.table(Order).where(Order.price > "10")


@wrong('"at" is a date, so it can\'t be compared with 2026. Write {0}.', ("date(2026, 1, 1)", '"2026-01-01"'))
def a_date_compared_with_a_year(db):
    db.table(Order).where(Order.at >= 2026)


@wrong('"at" is a date, so it can\'t be compared with "2026-03-01". Write date(2026, 3, 1).', only=True)
def a_date_compared_with_a_text(db):
    db.table(Order).where(Order.at >= "2026-03-01")


@wrong('2026-01-01T00:00:00 has no time zone, so it could be several moments. Write datetime(..., tzinfo=timezone.utc).',
       only=True)
def a_moment_without_a_time_zone(db):
    db.table(Visit).where(Visit.started >= datetime(2026, 1, 1))


@wrong('"price" is a decimal and "country" is text, so they can\'t be compared. Convert "country" with {0}.',
       (".to_decimal(12, 2)", ".toDecimal(12, 2)"))
def two_columns_of_different_types(db):
    db.table(Order).where(Order.price == Order.country)


@wrong('"price" is a decimal and 0.5 is a float, and mixing them loses digits. Write Decimal("0.5").', only=True)
def a_decimal_with_a_float_value(db):
    db.table(Order).select(half=Order.price * 0.5)


@wrong('"seconds" is a float and "price" is a decimal, and mixing them loses digits. Convert one with {0} or {1}.',
       (".to_decimal(12, 2)", ".toDecimal(12, 2)"), (".to_float()", ".toFloat()"))
def a_float_with_a_decimal(db):
    (db.table(Order).join(db.table(Visit), on=Order.quantity == Visit.id)
        .select(both=Visit.seconds * Order.price))


@wrong('sum() needs a number, and "country" is text. Write {0} or {1} first.', (".to_decimal(12, 2)", ".toDecimal(12, 2)"),
       (".to_float()", ".toFloat()"))
def the_sum_of_a_text(db):
    db.table(Order).select(total=Order.country.sum())


@wrong('avg() needs a number, and "at" is a date. Take a part of it first, such as .year().')
def the_average_of_a_date(db):
    db.table(Order).select(mean=Order.at.avg())


@wrong('contains() needs text, and "price" is a decimal. Write {0} first.', (".to_text()", ".toText()"))
def a_text_function_on_a_number(db):
    db.table(Order).where(Order.price.contains("5"))


@wrong('year() needs a date or a timestamp, and "country" is text. Write {0} first.', (".to_date()", ".toDate()"))
def a_date_function_on_a_text(db):
    db.table(Order).select(year=Order.country.year())


@wrong('hour() needs a timestamp, and "at" is a date. Write {0} first.', (".to_timestamp()", ".toTimestamp()"))
def the_hour_of_a_date(db):
    db.table(Order).select(hour=Order.at.hour())


@wrong("+ adds numbers, and \"country\" is text. Write concat(a, b) to join texts.")
def two_texts_added(db):
    db.table(Order).select(both=Order.country + Order.id)


@wrong("Dates aren't subtracted here. Write {0}.", ("start.days_until(end)", "start.daysUntil(end)"))
def two_dates_subtracted(db):
    db.table(Order).select(days=date(2026, 12, 31) - Order.at)


@wrong('"at" is a date, and a number could be days or months. Write {0} or {1}.', (".add_days(1)", ".addDays(1)"),
       (".add_months(1)", ".addMonths(1)"))
def a_date_plus_a_number(db):
    db.table(Order).select(later=Order.at + 7)


@wrong('concat() needs text, and "price" is a decimal. Write {0} first.', (".to_text()", ".toText()"))
def a_number_joined_to_a_text(db):
    db.table(Order).select(label=concat(Order.country, Order.price))


@wrong('when() gives text in one case and 5 in another. Write "5".')
def a_when_with_two_types(db):
    db.table(Order).select(size=when(Order.price > 100, "big").otherwise(5))


@wrong('"coupon" is text and "price" is a decimal, so they can\'t fill one column. Convert "price" with {0}.',
       (".to_text()", ".toText()"))
def an_empty_text_filled_with_a_number(db):
    db.table(Order).select(coupon=Order.coupon.fill_null(Order.price))


@wrong('"country" is text and "price" is a decimal, so they can\'t be compared. Convert "price" with {0}.',
       (".to_text()", ".toText()"))
def the_greatest_of_two_types(db):
    db.table(Order).select(most=greatest(Order.country, Order.price))


@wrong('An item of "tags" is text, so it can\'t be compared with 3. Write "3".')
def a_list_that_has_other_items(db):
    db.table(Visit).where(Visit.tags.list_contains(3))



@wrong('The type of "amount" isn\'t possible. A decimal has 1 to 38 digits, and its scale is part of them. 39 and 0 don\'t fit. '
       "Write {0}.", ("column(digits=12, scale=2)", "decimal(12, 2)"))
def a_column_with_too_many_digits(db):
    class Price(Model, table="prices", key="id"):
        id: Column[int]
        amount: Column[Decimal] = column(digits=39, scale=0)

    db.create_table(Price)


@wrong('{0}() needs a list, and "page" is text. Write .split(",") first.', ("list_length", "listLength"))
def the_length_of_a_list_that_is_a_text(db):
    db.table(Visit).select(many=Visit.page.list_length())


@wrong('"address" has no field "town". It has: city, zip.')
def a_field_that_is_not_there(db):
    db.table(Visit).select(town=Visit.address.field("town"))


# Options of functions

@wrong('trunc() has no unit "mounth". Did you mean "month"?')
def a_misspelled_unit(db):
    db.table(Order).select(month=Order.at.trunc("mounth"))


@wrong('trunc() gives a date, which has no hour. Write {0}.', ('.trunc_time("hour")', '.truncTime("hour")'))
def the_hour_as_a_date(db):
    db.table(Visit).select(hour=Visit.started.trunc("hour"))


@wrong("percentile() takes a part from 0 to 1, not 95. Write percentile(0.95).")
def a_percentile_out_of_a_hundred(db):
    db.table(Order).select(high=Order.price.percentile(95))


@wrong("A decimal has 1 to 38 digits, and its scale is part of them. 2 and 12 don't fit. Write {0}(12, 2).",
       ("to_decimal", "toDecimal"))
def digits_and_scale_the_wrong_way_round(db):
    db.table(Order).select(price=Order.country.to_decimal(2, 12))


@wrong("slice() counts from 0, not -3. For the last characters write {0}.",
       ("column.reverse().slice(0, 3).reverse()", "column.reverse().slice(0, 3).reverse()"))
def a_slice_from_the_end(db):
    db.table(Order).select(last=Order.country.slice(-3))


@wrong('format() has no % signs in its patterns. Write "yyyy-MM-dd HH:mm:ss".')
def a_pattern_with_percent_signs(db):
    db.table(Order).select(day=Order.at.format("%Y-%m-%d"))


@wrong('{0}() needs a list. Write {0}(["ES"]).', ("is_in", "isIn"))
def one_value_instead_of_a_list(db):
    db.table(Order).where(Order.country.is_in("ES"))


@wrong("{0}() never finds an empty value. Write {1}.", ("is_in", "isIn"),
       ("column.is_in([...]) | column.is_null()", "column.isIn([...]).or(column.isNull())"))
def an_empty_value_in_a_list(db):
    db.table(Order).where(Order.coupon.is_in(["A", None]))


# Conditions

@wrong("Nothing equals an empty value. Write {0}.", ("column.is_null()", "column.isNull()"))
def equal_to_nothing(db):
    db.table(Order).where(Order.coupon == None)  # noqa: E711


@wrong("Nothing equals an empty value. Write {0}.", ("~column.is_null()", "column.isNull().not()"))
def different_from_nothing(db):
    db.table(Order).where(Order.coupon != None)  # noqa: E711


@wrong('where() needs a condition, and "price" is a decimal. Write a comparison, such as {0}.',
       ("column > 0", "column.gt(0)"))
def a_column_that_is_not_a_condition(db):
    db.table(Order).where(Order.price)


@wrong("where() takes conditions, not text. Write it with columns, such as {0}.",
       ('col.country == "ES"', 's => s.country.eq("ES")'))
def a_condition_in_sql(db):
    db.table(Order).where("country = 'ES'")


NO_TRUTH = ("A column has no value yet, so and, or, not, if and in can't use it. Write a & b, a | b, ~a, "
            "when(a, x).otherwise(y), column.between(1, 5) or column.is_in([...]).")


@wrong(NO_TRUTH, only=True)
def two_conditions_with_and(db):
    db.table(Order).where(Order.price > 5 and Order.quantity > 1)


@wrong(NO_TRUTH, only=True)
def a_condition_with_not(db):
    db.table(Order).where(not Order.country == "ES")


@wrong(NO_TRUTH, only=True)
def a_column_with_if(db):
    db.table(Order).select(size="big" if Order.price > 100 else "small")


@wrong(NO_TRUTH, only=True)
def a_column_in_a_list(db):
    db.table(Order).where(Order.country in ["ES", "PT"])


@wrong("& joins two conditions, and 5 is a value. Put each comparison in brackets: (a > 5) & (b < 3).", only=True)
def comparisons_without_brackets(db):
    db.table(Order).where(Order.price > 5 & Order.quantity < 3)


@wrong("where() looks at one row at a time. Put the total or rank in select() first, then use its name in where().")
def a_total_in_where(db):
    db.table(Order).where(Order.price.sum() > 100)


# Totals

@wrong('"total" is a total, which joins rows into one. Put it in select(), or write {0} to keep every row.',
       ("column.sum().over()", "column.sum().over()"))
def a_total_in_with_columns(db):
    db.table(Order).with_columns(total=Order.price.sum())


@wrong("max() is a total of a total, which takes two steps. Put the first one in select(), and this one in the next select().")
def a_total_of_a_total(db):
    db.table(Order).select(most=Order.price.sum().max())


@wrong("This mixes a total with a column of each row. Write {0} to have the total next to each row.",
       ("column.sum().over()", "column.sum().over()"))
def a_total_with_a_row(db):
    db.table(Order).select(share=Order.price / Order.price.sum())


@wrong('"share" looks at other rows with over(), and other columns are totals. Put the totals in this select(), and over() '
       "in the next one.")
def totals_and_over_in_one_step(db):
    db.table(Order).select(Order.country, total=Order.price.sum(), share=Order.price.max().over())


@wrong(".over() goes right after a total or a rank. Write column.sum().over(...).")
def over_without_a_total(db):
    db.table(Order).select(price=Order.price.over(Order.country))


@wrong("{0}() needs an order. Write {1}.", ("rank", "rank"), (".over(order_by=column)", ".over({ orderBy: column })"))
def a_rank_without_an_order(db):
    db.table(Order).select(place=rank().over(Order.country))


@wrong("rank() needs to know which rows it looks at. Write {0}.",
       ("rank().over(order_by=column)", "rank().over({ orderBy: column })"))
def a_rank_without_over(db):
    db.table(Order).select(place=rank())


@wrong("{0} needs an order: the last rows of what? Write {1}.", ("last=", "last"),
       (".over(order_by=column, last=7)", ".over({ orderBy: column, last: 7 })"))
def the_last_rows_without_an_order(db):
    db.table(Order).select(week=Order.price.sum().over(last=7))


@wrong("{0} needs an order by one date or timestamp. Write {1} for the last 7 rows.",
       ("last=timedelta(...)", "last: { days }"), ("last=7", "last: 7"))
def the_last_days_in_the_order_of_a_text(db):
    db.table(Order).select(week=Order.price.sum().over(order_by=Order.country, last=timedelta(days=7)))


# Other steps

@wrong("{0} takes columns, not text. Write {1}.", ("order_by()", "orderBy()"), ("col.price", "s => s.price"))
def an_order_by_text(db):
    db.table(Order).order_by("price")


@wrong("limit() needs a whole number from 0, not -1. Write limit(10).")
def a_negative_limit(db):
    db.table(Order).limit(-1)


@wrong('There is no join "lefft". Did you mean "left"?')
def a_misspelled_join(db):
    db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="lefft")


@wrong('on="customer_id" needs that column on both sides, and the right one has id, name, country. Write {0}.',
       ("on=Order.customer_id == Customer.id", "orders.customer_id.eq(customers.id)"))
def a_join_on_a_name_of_one_side(db):
    db.table(Order).join(db.table(Customer), on="customer_id")


@wrong("Both sides have the columns of {0}. Use a second name for one: Other = {1}, then db.table(Other).", ORDER,
       ("Order.alias()", "alias(orders)"))
def a_table_joined_with_itself(db):
    db.table(Order).join(db.table(Order), on=Order.id == Order.id)


@wrong("join() needs a query. Write {0}.", ("join(db.table(Customer), on=...)", "join(db.table(customers), ...)"))
def a_join_with_a_model(db):
    db.table(Order).join(Customer, on=Order.customer_id == Customer.id)


@wrong("union() needs the same columns on both sides, and there are 7 here and 3 there. Pick them with select() on each side.")
def a_union_with_other_columns(db):
    db.table(Order).union(db.table(Customer))


@wrong('union() needs the same types on both sides. Column 2 is "price", a decimal, here and "name", text, there. '
       "Put them in the same order with select() on each side.")
def a_union_with_other_types(db):
    db.table(Order).select(Order.id, Order.price).union(db.table(Customer).select(Customer.id, Customer.name))


@wrong('explode() needs a list, and "country" is text. Write {0}.',
       ('with_columns(part=column.split(",")).explode(col.part)',
        'withColumns({ part: column.split(",") }).explode(s => s.part)'))
def an_explode_of_a_text(db):
    db.table(Order).explode(Order.country)


# Empty values in a typed answer

@wrong('"name" can be empty when the join finds no row. Add .optional() or {0}.', ('.fill_null("")', '.fillNull("")'))
def a_left_join_in_a_filled_answer(db):
    class Buyer(Model):
        name = Customer.name

    db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left").select(Buyer)


@wrong('"revenue" can be empty when there are no rows. Add .optional() or {0}.', (".fill_null(0)", ".fillNull(0)"))
def a_total_of_nothing(db):
    class Total(Model):
        revenue = Order.price.sum()

    db.table(Order).select(Total)


@wrong('"cheap" can be empty. Add .optional() or {0}.', (".fill_null(False)", ".fillNull(false)"))
def a_comparison_with_an_empty_value(db):
    class Flag(Model):
        cheap = Order.coupon == "CHEAP"

    db.table(Order).select(Flag)


@wrong('"note" can be empty, and Noted says it can\'t. Write note: Column[... | None].', only=True)
def a_declared_column_that_can_be_empty(db):
    class Noted(Model):
        note: Column[str]

    db.table(Order).select(note=Order.coupon).select(Noted)


@wrong('"total" is a decimal here, and an int in Totals. Change its type in Totals, or convert the column before.', only=True)
def a_declared_column_of_another_type(db):
    class Totals(Model):
        total: Column[int]

    db.table(Order).select(Order.id, total=Order.price).select(Totals)


# Files and saving

@wrong('The name "orders.dat" doesn\'t say what kind of files these are. Write {0}, {1} or {2}.',
       ('format="parquet"', '{ format: "parquet" }'), ('format="csv"', '{ format: "csv" }'),
       ('format="json"', '{ format: "json" }'))
def files_of_an_unknown_kind(db):
    db.read("s3://raw/orders.dat", Order)


@wrong('{0} is {1} here.', ('mode="overwrite"', 'mode "overwrite"'), ('mode="replace"', '"replace"'))
def the_mode_of_pyspark(db):
    db.table(Order).save("orders_copy", mode="overwrite")


@wrong('"best countries" can\'t be the name of a table. Use letters, digits and _, such as save("best_countries").')
def a_table_name_with_a_space(db):
    db.table(Order).save("best countries")


# The names of PySpark and pandas

@wrong("groupBy() is {0}: what isn't a total is a group here.",
       ("select(country=..., total=...)", "select({ country: ..., total: ... })"))
def group_by(db):
    db.table(Order).groupBy("country").sum("price")


@wrong("filter() is where(condition) here.")
def filter_(db):
    db.table(Order).filter(Order.price > 5)


@wrong("withColumn() is {0} here.", ("with_columns(name=...)", "withColumns({ name: ... })"))
def with_column(db):
    db.table(Order).withColumn("total", Order.price * 2)


@wrong("toPandas() is to_pandas() here.", only=True)
def to_pandas(db):
    db.table(Order).toPandas()


@wrong("dropDuplicates() is distinct() here.")
def drop_duplicates(db):
    db.table(Order).dropDuplicates()


@wrong("isin() is {0} here.", (".is_in([...])", ".isIn([...])"))
def isin(db):
    db.table(Order).where(Order.country.isin("ES", "PT"))


@wrong("cast() is {0} here.", (".to_int(), .to_float(), .to_decimal(12, 2), .to_text() or .to_date()",
                               ".toInt(), .toFloat(), .toDecimal(12, 2), .toText() or .toDate()"))
def cast(db):
    db.table(Order).select(price=Order.price.cast("double"))


@wrong("alias() is {0} here.", ("select(new_name=column)", "select({ newName: column })"))
def alias(db):
    db.table(Order).select(Order.price.alias("cost"))


@wrong("lag() is .previous() here.")
def lag(db):
    db.table(Order).select(before=Order.price.lag(1))


@wrong('{0} is {1} here.', ('how="left_semi"', 'join "left_semi"'), ('how="semi"', '"semi"'))
def left_semi(db):
    db.table(Order).join(db.table(Customer), on=Order.customer_id == Customer.id, how="left_semi")


@wrong("col is not a function here. Write col.price or col[\"price\"].", only=True)
def col_as_a_function(db):
    db.table(Order).where(col("price") > 5)


@wrong("100000 doesn't fit in an int of 16 bits. Convert the column with {0}.", (".to_int()", ".toInt()"))
def a_value_too_large_for_the_column(db):
    db.table(Reading).select(more=Reading.place + 100000)


# OLTP

OLTP = ("{0} needs an OLAP table. This database is OLTP, which takes where(), select() of plain columns, {1} "
        "and limit(). For the rest open an OLAP one: {2}.")
ORDER_BY = ("order_by()", "orderBy()")
OPEN = ('Database(url, mode="olap")', 'new Database(url, { mode: "olap" })')


@wrong(OLTP, ("join()", "join()"), ORDER_BY, OPEN)
def oltp_join(db):
    db.table(Customer).join(db.table(Order), on=Order.customer_id == Customer.id)


@wrong(OLTP, ("A calculation or a total in select()", "A calculation or a total in select()"), ORDER_BY, OPEN)
def oltp_total(db):
    db.table(Customer).select(Customer.country, people=count())


@wrong(OLTP, ("contains() in a condition", "contains() in a condition"), ORDER_BY, OPEN)
def oltp_text_function(db):
    db.table(Customer).where(Customer.name.contains("a"))


@wrong(OLTP, ("limit(per=...)", "limit() with per"), ORDER_BY, OPEN)
def oltp_limit_per(db):
    db.table(Customer).limit(3, per=Customer.country)
