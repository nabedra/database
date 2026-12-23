"""The 22 questions of TPC-H, one query each. plan_vectors.py keeps the plan each one must send."""
from datetime import date
from decimal import Decimal

from nabedra import Column, Database, Model, Query, col, column, count, when


class Region(Model, table="region", key="regionkey"):
    regionkey: Column[int]
    name: Column[str]


class Nation(Model, table="nation", key="nationkey"):
    nationkey: Column[int]
    name: Column[str]
    regionkey: Column[int]


class Supplier(Model, table="supplier", key="suppkey"):
    suppkey: Column[int]
    name: Column[str]
    address: Column[str]
    nationkey: Column[int]
    phone: Column[str]
    acctbal: Column[Decimal] = column(digits=15, scale=2)
    comment: Column[str]


class Customer(Model, table="customer", key="custkey"):
    custkey: Column[int]
    name: Column[str]
    address: Column[str]
    nationkey: Column[int]
    phone: Column[str]
    acctbal: Column[Decimal] = column(digits=15, scale=2)
    mktsegment: Column[str]
    comment: Column[str]


class Part(Model, table="part", key="partkey"):
    partkey: Column[int]
    name: Column[str]
    mfgr: Column[str]
    brand: Column[str]
    type: Column[str]
    size: Column[int]
    container: Column[str]


class PartSupp(Model, table="partsupp"):
    partkey: Column[int]
    suppkey: Column[int]
    availqty: Column[int]
    supplycost: Column[Decimal] = column(digits=15, scale=2)


class Order(Model, table="orders", key="orderkey"):
    orderkey: Column[int]
    custkey: Column[int]
    orderstatus: Column[str]
    totalprice: Column[Decimal] = column(digits=15, scale=2)
    orderdate: Column[date]
    orderpriority: Column[str]
    shippriority: Column[int]
    comment: Column[str]


class Line(Model, table="lineitem"):
    orderkey: Column[int]
    partkey: Column[int]
    suppkey: Column[int]
    quantity: Column[Decimal] = column(digits=15, scale=2)
    extendedprice: Column[Decimal] = column(digits=15, scale=2)
    discount: Column[Decimal] = column(digits=15, scale=2)
    tax: Column[Decimal] = column(digits=15, scale=2)
    returnflag: Column[str]
    linestatus: Column[str]
    shipdate: Column[date]
    commitdate: Column[date]
    receiptdate: Column[date]
    shipinstruct: Column[str]
    shipmode: Column[str]


net = Line.extendedprice * (1 - Line.discount)


def q1(db: Database) -> Query[object]:
    class Summary(Model):
        returnflag = Line.returnflag
        linestatus = Line.linestatus
        quantity = Line.quantity.sum()
        base_price = Line.extendedprice.sum()
        net_price = net.sum()
        charge = (net * (1 + Line.tax)).sum()
        avg_quantity = Line.quantity.avg()
        avg_price = Line.extendedprice.avg()
        avg_discount = Line.discount.avg()
        lines = count()

    return (db.table(Line)
        .where(Line.shipdate <= date(1998, 9, 2))
        .select(Summary)
        .order_by(Summary.returnflag, Summary.linestatus))


def q2(db: Database) -> Query[object]:
    class Offer(Model):
        acctbal = Supplier.acctbal
        supplier = Supplier.name
        nation = Nation.name
        partkey = Part.partkey
        mfgr = Part.mfgr
        address = Supplier.address
        phone = Supplier.phone
        comment = Supplier.comment
        cost = PartSupp.supplycost
        cheapest = PartSupp.supplycost.min().over(Part.partkey)

    return (db.table(Part)
        .join(db.table(PartSupp), on=Part.partkey == PartSupp.partkey)
        .join(db.table(Supplier), on=PartSupp.suppkey == Supplier.suppkey)
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .join(db.table(Region), on=Nation.regionkey == Region.regionkey)
        .where(Part.size == 15, Part.type.ends_with("BRASS"), Region.name == "EUROPE")
        .select(Offer)
        .where(Offer.cost == Offer.cheapest)
        .select(Offer.acctbal, Offer.supplier, Offer.nation, Offer.partkey, Offer.mfgr, Offer.address, Offer.phone,
                Offer.comment)
        .order_by(Offer.acctbal.desc(), Offer.nation, Offer.supplier, Offer.partkey)
        .limit(100))


def q3(db: Database) -> Query[object]:
    class Unshipped(Model):
        orderkey = Line.orderkey
        revenue = net.sum()
        orderdate = Order.orderdate
        shippriority = Order.shippriority

    return (db.table(Customer)
        .join(db.table(Order), on=Customer.custkey == Order.custkey)
        .join(db.table(Line), on=Line.orderkey == Order.orderkey)
        .where(Customer.mktsegment == "BUILDING", Order.orderdate < date(1995, 3, 15),
               Line.shipdate > date(1995, 3, 15))
        .select(Unshipped)
        .order_by(Unshipped.revenue.desc(), Unshipped.orderdate)
        .limit(10))


def q4(db: Database) -> Query[object]:
    late = db.table(Line).where(Line.commitdate < Line.receiptdate)
    return (db.table(Order)
        .where(Order.orderdate >= date(1993, 7, 1), Order.orderdate < date(1993, 10, 1))
        .join(late, on=Order.orderkey == Line.orderkey, how="semi")
        .select(Order.orderpriority, orders=count())
        .order_by(Order.orderpriority))


def q5(db: Database) -> Query[object]:
    class Local(Model):
        nation = Nation.name
        revenue = net.sum()

    return (db.table(Customer)
        .join(db.table(Order), on=Customer.custkey == Order.custkey)
        .join(db.table(Line), on=Line.orderkey == Order.orderkey)
        .join(db.table(Supplier), on=(Line.suppkey == Supplier.suppkey) & (Customer.nationkey == Supplier.nationkey))
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .join(db.table(Region), on=Nation.regionkey == Region.regionkey)
        .where(Region.name == "ASIA", Order.orderdate >= date(1994, 1, 1), Order.orderdate < date(1995, 1, 1))
        .select(Local)
        .order_by(Local.revenue.desc()))


def q6(db: Database) -> Query[object]:
    class Forecast(Model):
        revenue = (Line.extendedprice * Line.discount).sum().optional()

    return (db.table(Line)
        .where(Line.shipdate >= date(1994, 1, 1), Line.shipdate < date(1995, 1, 1),
               Line.discount.between(Decimal("0.05"), Decimal("0.07")), Line.quantity < 24)
        .select(Forecast))


def q7(db: Database) -> Query[object]:
    Buyer = Nation.alias()

    class Shipping(Model):
        supp_nation = Nation.name
        cust_nation = Buyer.name
        year = Line.shipdate.year()
        revenue = net.sum()

    france_germany = (Nation.name == "FRANCE") & (Buyer.name == "GERMANY")
    germany_france = (Nation.name == "GERMANY") & (Buyer.name == "FRANCE")
    return (db.table(Supplier)
        .join(db.table(Line), on=Supplier.suppkey == Line.suppkey)
        .join(db.table(Order), on=Order.orderkey == Line.orderkey)
        .join(db.table(Customer), on=Customer.custkey == Order.custkey)
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .join(db.table(Buyer), on=Customer.nationkey == Buyer.nationkey)
        .where(france_germany | germany_france, Line.shipdate.between(date(1995, 1, 1), date(1996, 12, 31)))
        .select(Shipping)
        .order_by(Shipping.supp_nation, Shipping.cust_nation, Shipping.year))


def q8(db: Database) -> Query[object]:
    Seller = Nation.alias()

    class Share(Model):
        year = Order.orderdate.year()
        share = when(Seller.name == "BRAZIL", net).otherwise(Decimal(0)).sum() / net.sum()

    return (db.table(Part)
        .join(db.table(Line), on=Part.partkey == Line.partkey)
        .join(db.table(Supplier), on=Supplier.suppkey == Line.suppkey)
        .join(db.table(Order), on=Line.orderkey == Order.orderkey)
        .join(db.table(Customer), on=Order.custkey == Customer.custkey)
        .join(db.table(Nation), on=Customer.nationkey == Nation.nationkey)
        .join(db.table(Region), on=Nation.regionkey == Region.regionkey)
        .join(db.table(Seller), on=Supplier.nationkey == Seller.nationkey)
        .where(Region.name == "AMERICA", Order.orderdate.between(date(1995, 1, 1), date(1996, 12, 31)),
               Part.type == "ECONOMY ANODIZED STEEL")
        .select(Share)
        .order_by(Share.year))


def q9(db: Database) -> Query[object]:
    class Profit(Model):
        nation = Nation.name
        year = Order.orderdate.year()
        profit = (net - PartSupp.supplycost * Line.quantity).sum()

    return (db.table(Part)
        .join(db.table(Line), on=Part.partkey == Line.partkey)
        .join(db.table(Supplier), on=Supplier.suppkey == Line.suppkey)
        .join(db.table(PartSupp), on=(PartSupp.suppkey == Line.suppkey) & (PartSupp.partkey == Line.partkey))
        .join(db.table(Order), on=Order.orderkey == Line.orderkey)
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .where(Part.name.contains("green"))
        .select(Profit)
        .order_by(Profit.nation, Profit.year.desc()))


def q10(db: Database) -> Query[object]:
    class Returned(Model):
        custkey = Customer.custkey
        name = Customer.name
        revenue = net.sum()
        acctbal = Customer.acctbal
        nation = Nation.name
        address = Customer.address
        phone = Customer.phone
        comment = Customer.comment

    return (db.table(Customer)
        .join(db.table(Order), on=Customer.custkey == Order.custkey)
        .join(db.table(Line), on=Line.orderkey == Order.orderkey)
        .join(db.table(Nation), on=Customer.nationkey == Nation.nationkey)
        .where(Order.orderdate >= date(1993, 10, 1), Order.orderdate < date(1994, 1, 1), Line.returnflag == "R")
        .select(Returned)
        .order_by(Returned.revenue.desc())
        .limit(20))


def q11(db: Database) -> Query[object]:
    class Stock(Model):
        partkey = PartSupp.partkey
        value = (PartSupp.supplycost * PartSupp.availqty).sum()

    class Compared(Model):
        partkey = Stock.partkey
        value = Stock.value
        all_parts = Stock.value.sum().over()

    return (db.table(PartSupp)
        .join(db.table(Supplier), on=PartSupp.suppkey == Supplier.suppkey)
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .where(Nation.name == "GERMANY")
        .select(Stock)
        .select(Compared)
        .where(Compared.value > Compared.all_parts * Decimal("0.0001"))
        .select(Compared.partkey, Compared.value)
        .order_by(Compared.value.desc()))


def q12(db: Database) -> Query[object]:
    urgent = Order.orderpriority.is_in(["1-URGENT", "2-HIGH"])

    class Modes(Model):
        shipmode = Line.shipmode
        high = when(urgent, 1).otherwise(0).sum()
        low = when(urgent, 0).otherwise(1).sum()

    return (db.table(Order)
        .join(db.table(Line), on=Order.orderkey == Line.orderkey)
        .where(Line.shipmode.is_in(["MAIL", "SHIP"]), Line.commitdate < Line.receiptdate,
               Line.shipdate < Line.commitdate, Line.receiptdate >= date(1994, 1, 1),
               Line.receiptdate < date(1995, 1, 1))
        .select(Modes)
        .order_by(Modes.shipmode))


def q13(db: Database) -> Query[object]:
    class Placed(Model):
        custkey = Customer.custkey
        orders = Order.orderkey.count()

    class Spread(Model):
        orders = Placed.orders
        customers = count()

    normal = db.table(Order).where(~Order.comment.matches("special.*requests"))
    return (db.table(Customer)
        .join(normal, on=Customer.custkey == Order.custkey, how="left")
        .select(Placed)
        .select(Spread)
        .order_by(Spread.customers.desc(), Spread.orders.desc()))


def q14(db: Database) -> Query[object]:
    promo = when(Part.type.starts_with("PROMO"), net).otherwise(Decimal(0))

    class Promo(Model):
        percent = (100 * promo.sum() / net.sum()).optional()

    return (db.table(Line)
        .join(db.table(Part), on=Line.partkey == Part.partkey)
        .where(Line.shipdate >= date(1995, 9, 1), Line.shipdate < date(1995, 10, 1))
        .select(Promo))


def q15(db: Database) -> Query[object]:
    class Sold(Model):
        suppkey = Line.suppkey
        revenue = net.sum()

    class Best(Model):
        suppkey = Sold.suppkey
        revenue = Sold.revenue
        highest = Sold.revenue.max().over()

    sold = (db.table(Line)
        .where(Line.shipdate >= date(1996, 1, 1), Line.shipdate < date(1996, 4, 1))
        .select(Sold)
        .select(Best)
        .where(Best.revenue == Best.highest))
    return (db.table(Supplier)
        .join(sold, on=Supplier.suppkey == Best.suppkey)
        .select(Supplier.suppkey, Supplier.name, Supplier.address, Supplier.phone, Best.revenue)
        .order_by(Supplier.suppkey))


def q16(db: Database) -> Query[object]:
    class Choice(Model):
        brand = Part.brand
        type = Part.type
        size = Part.size
        suppliers = PartSupp.suppkey.count_distinct()

    complaints = db.table(Supplier).where(Supplier.comment.matches("Customer.*Complaints"))
    return (db.table(PartSupp)
        .join(db.table(Part), on=Part.partkey == PartSupp.partkey)
        .where(Part.brand != "Brand#45", ~Part.type.starts_with("MEDIUM POLISHED"),
               Part.size.is_in([49, 14, 23, 45, 19, 3, 36, 9]))
        .join(complaints, on=PartSupp.suppkey == Supplier.suppkey, how="anti")
        .select(Choice)
        .order_by(Choice.suppliers.desc(), Choice.brand, Choice.type, Choice.size))


def q17(db: Database) -> Query[object]:
    class Small(Model):
        price = Line.extendedprice
        quantity = Line.quantity
        usual = Line.quantity.avg().over(Line.partkey)

    return (db.table(Line)
        .join(db.table(Part), on=Part.partkey == Line.partkey)
        .where(Part.brand == "Brand#23", Part.container == "MED BOX")
        .select(Small)
        .where(Small.quantity < Small.usual * Decimal("0.2"))
        .select(yearly=(Small.price.sum() / 7).optional()))


def q18(db: Database) -> Query[object]:
    class Size(Model):
        orderkey = Line.orderkey
        quantity = Line.quantity.sum()

    return (db.table(Customer)
        .join(db.table(Order), on=Customer.custkey == Order.custkey)
        .join(db.table(Line).select(Size).where(Size.quantity > 300), on=Order.orderkey == Size.orderkey)
        .select(Customer.name, Customer.custkey, Order.orderkey, Order.orderdate, Order.totalprice, Size.quantity)
        .order_by(Order.totalprice.desc(), Order.orderdate)
        .limit(100))


def q19(db: Database) -> Query[object]:
    def fits(brand: str, containers: list[str], low: int, size: int) -> Column[bool]:
        return ((Part.brand == brand) & Part.container.is_in(containers)
                & Line.quantity.between(Decimal(low), Decimal(low + 10)) & Part.size.between(1, size))

    return (db.table(Line)
        .join(db.table(Part), on=Part.partkey == Line.partkey)
        .where(Line.shipmode.is_in(["AIR", "AIR REG"]), Line.shipinstruct == "DELIVER IN PERSON",
               fits("Brand#12", ["SM CASE", "SM BOX", "SM PACK", "SM PKG"], 1, 5)
               | fits("Brand#23", ["MED BAG", "MED BOX", "MED PKG", "MED PACK"], 10, 10)
               | fits("Brand#34", ["LG CASE", "LG BOX", "LG PACK", "LG PKG"], 20, 15))
        .select(revenue=net.sum().optional()))


def q20(db: Database) -> Query[object]:
    class Shipped(Model):
        partkey = Line.partkey
        suppkey = Line.suppkey
        quantity = Line.quantity.sum()

    shipped = (db.table(Line)
        .where(Line.shipdate >= date(1994, 1, 1), Line.shipdate < date(1995, 1, 1))
        .select(Shipped))
    surplus = (db.table(PartSupp)
        .join(db.table(Part).where(Part.name.starts_with("forest")), on=PartSupp.partkey == Part.partkey, how="semi")
        .join(shipped, on=(PartSupp.partkey == Shipped.partkey) & (PartSupp.suppkey == Shipped.suppkey))
        .where(PartSupp.availqty * Decimal("1.0") > Shipped.quantity * Decimal("0.5")))
    return (db.table(Supplier)
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .where(Nation.name == "CANADA")
        .join(surplus, on=Supplier.suppkey == PartSupp.suppkey, how="semi")
        .select(Supplier.name, Supplier.address)
        .order_by(Supplier.name))


def q21(db: Database) -> Query[object]:
    Other, Late = Line.alias(), Line.alias()
    others = db.table(Other)
    late_others = db.table(Late).where(Late.receiptdate > Late.commitdate)
    return (db.table(Supplier)
        .join(db.table(Line), on=Supplier.suppkey == Line.suppkey)
        .join(db.table(Order), on=Order.orderkey == Line.orderkey)
        .join(db.table(Nation), on=Supplier.nationkey == Nation.nationkey)
        .where(Order.orderstatus == "F", Line.receiptdate > Line.commitdate, Nation.name == "SAUDI ARABIA")
        .join(others, on=(Other.orderkey == Line.orderkey) & (Other.suppkey != Line.suppkey), how="semi")
        .join(late_others, on=(Late.orderkey == Line.orderkey) & (Late.suppkey != Line.suppkey), how="anti")
        .select(supplier=Supplier.name, waiting=count())
        .order_by(col.waiting.desc(), Supplier.name)
        .limit(100))


def q22(db: Database) -> Query[object]:
    prefix = Customer.phone.slice(0, 2)

    class Caller(Model):
        custkey = Customer.custkey
        code = prefix
        acctbal = Customer.acctbal
        usual = when(Customer.acctbal > 0, Customer.acctbal).avg().over()

    class Quiet(Model):
        code = Caller.code
        customers = count()
        acctbal = Caller.acctbal.sum()

    return (db.table(Customer)
        .where(prefix.is_in(["13", "31", "23", "29", "30", "18", "17"]))
        .select(Caller)
        .where(Caller.acctbal > Caller.usual.fill_null(Decimal(0)))
        .join(db.table(Order), on=Caller.custkey == Order.custkey, how="anti")
        .select(Quiet)
        .order_by(Quiet.code))
