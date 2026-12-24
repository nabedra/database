"""The 22 questions of TPC-H in the Python ORM, written by the tester from the text of the specification.

Each function takes `t`, which gives the query of a model: `t(Orders)` is a table of the database or
the files of a bucket. One question is one query: nothing is collected on the way.
"""
from collections.abc import Callable
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

from nabedra import Column, Model, Query, col, column, count, when


class Part(Model, table="part", key="p_partkey"):
    p_partkey: Column[int]
    p_name: Column[str]
    p_mfgr: Column[str]
    p_brand: Column[str]
    p_type: Column[str]
    p_size: Column[int]
    p_container: Column[str]
    p_retailprice: Column[Decimal] = column(digits=15, scale=2)
    p_comment: Column[str]


class Supplier(Model, table="supplier", key="s_suppkey"):
    s_suppkey: Column[int]
    s_name: Column[str]
    s_address: Column[str]
    s_nationkey: Column[int]
    s_phone: Column[str]
    s_acctbal: Column[Decimal] = column(digits=15, scale=2)
    s_comment: Column[str]


class Partsupp(Model, table="partsupp"):
    ps_partkey: Column[int]
    ps_suppkey: Column[int]
    ps_availqty: Column[int]
    ps_supplycost: Column[Decimal] = column(digits=15, scale=2)
    ps_comment: Column[str]


class Customer(Model, table="customer", key="c_custkey"):
    c_custkey: Column[int]
    c_name: Column[str]
    c_address: Column[str]
    c_nationkey: Column[int]
    c_phone: Column[str]
    c_acctbal: Column[Decimal] = column(digits=15, scale=2)
    c_mktsegment: Column[str]
    c_comment: Column[str]


class Orders(Model, table="orders", key="o_orderkey"):
    o_orderkey: Column[int]
    o_custkey: Column[int]
    o_orderstatus: Column[str]
    o_totalprice: Column[Decimal] = column(digits=15, scale=2)
    o_orderdate: Column[date]
    o_orderpriority: Column[str]
    o_clerk: Column[str]
    o_shippriority: Column[int]
    o_comment: Column[str]


class Lineitem(Model, table="lineitem"):
    l_orderkey: Column[int]
    l_partkey: Column[int]
    l_suppkey: Column[int]
    l_linenumber: Column[int]
    l_quantity: Column[Decimal] = column(digits=15, scale=2)
    l_extendedprice: Column[Decimal] = column(digits=15, scale=2)
    l_discount: Column[Decimal] = column(digits=15, scale=2)
    l_tax: Column[Decimal] = column(digits=15, scale=2)
    l_returnflag: Column[str]
    l_linestatus: Column[str]
    l_shipdate: Column[date]
    l_commitdate: Column[date]
    l_receiptdate: Column[date]
    l_shipinstruct: Column[str]
    l_shipmode: Column[str]
    l_comment: Column[str]


class Nation(Model, table="nation", key="n_nationkey"):
    n_nationkey: Column[int]
    n_name: Column[str]
    n_regionkey: Column[int]
    n_comment: Column[str]


class Region(Model, table="region", key="r_regionkey"):
    r_regionkey: Column[int]
    r_name: Column[str]
    r_comment: Column[str]


MODELS = (Part, Supplier, Partsupp, Customer, Orders, Lineitem, Nation, Region)
Tables = Callable[[type[Model]], Query[Any]]
C, L, N, O, P, PS, R, S = Customer, Lineitem, Nation, Orders, Part, Partsupp, Region, Supplier


def q01(t: Tables, sf: float) -> Query[Any]:
    discounted = L.l_extendedprice * (1 - L.l_discount)
    return (t(L)
            .where(L.l_shipdate <= date(1998, 12, 1) - timedelta(days=90))
            .select(L.l_returnflag, L.l_linestatus,
                    sum_qty=L.l_quantity.sum(),
                    sum_base_price=L.l_extendedprice.sum(),
                    sum_disc_price=discounted.sum(),
                    sum_charge=(discounted * (1 + L.l_tax)).sum(),
                    avg_qty=L.l_quantity.avg(),
                    avg_price=L.l_extendedprice.avg(),
                    avg_disc=L.l_discount.avg(),
                    count_order=count())
            .order_by(L.l_returnflag, L.l_linestatus))


def q02(t: Tables, sf: float) -> Query[Any]:
    return (t(P).where(P.p_size == 15, P.p_type.ends_with("BRASS"))
            .join(t(PS), on=P.p_partkey == PS.ps_partkey)
            .join(t(S), on=PS.ps_suppkey == S.s_suppkey)
            .join(t(N), on=S.s_nationkey == N.n_nationkey)
            .join(t(R).where(R.r_name == "EUROPE"), on=N.n_regionkey == R.r_regionkey)
            .with_columns(cheapest=PS.ps_supplycost.min().over(P.p_partkey))
            .where(PS.ps_supplycost == col.cheapest)
            .select(S.s_acctbal, S.s_name, N.n_name, P.p_partkey, P.p_mfgr, S.s_address, S.s_phone, S.s_comment)
            .order_by(S.s_acctbal.desc(), N.n_name, S.s_name, P.p_partkey)
            .limit(100))


def q03(t: Tables, sf: float) -> Query[Any]:
    return (t(C).where(C.c_mktsegment == "BUILDING")
            .join(t(O).where(O.o_orderdate < date(1995, 3, 15)), on=C.c_custkey == O.o_custkey)
            .join(t(L).where(L.l_shipdate > date(1995, 3, 15)), on=O.o_orderkey == L.l_orderkey)
            .select(L.l_orderkey, O.o_orderdate, O.o_shippriority,
                    revenue=(L.l_extendedprice * (1 - L.l_discount)).sum())
            .order_by(col.revenue.desc(), O.o_orderdate)
            .limit(10))


def q04(t: Tables, sf: float) -> Query[Any]:
    late = t(L).where(L.l_commitdate < L.l_receiptdate)
    return (t(O).where(O.o_orderdate >= date(1993, 7, 1), O.o_orderdate < date(1993, 10, 1))
            .join(late, on=O.o_orderkey == L.l_orderkey, how="semi")
            .select(O.o_orderpriority, order_count=count())
            .order_by(O.o_orderpriority))


def q05(t: Tables, sf: float) -> Query[Any]:
    return (t(C)
            .join(t(O).where(O.o_orderdate >= date(1994, 1, 1), O.o_orderdate < date(1995, 1, 1)),
                  on=C.c_custkey == O.o_custkey)
            .join(t(L), on=O.o_orderkey == L.l_orderkey)
            .join(t(S), on=(L.l_suppkey == S.s_suppkey) & (C.c_nationkey == S.s_nationkey))
            .join(t(N), on=S.s_nationkey == N.n_nationkey)
            .join(t(R).where(R.r_name == "ASIA"), on=N.n_regionkey == R.r_regionkey)
            .select(N.n_name, revenue=(L.l_extendedprice * (1 - L.l_discount)).sum())
            .order_by(col.revenue.desc()))


def q06(t: Tables, sf: float) -> Query[Any]:
    return (t(L)
            .where(L.l_shipdate >= date(1994, 1, 1), L.l_shipdate < date(1995, 1, 1),
                   L.l_discount.between(Decimal("0.05"), Decimal("0.07")), L.l_quantity < 24)
            .select(revenue=(L.l_extendedprice * L.l_discount).sum()))


def q07(t: Tables, sf: float) -> Query[Any]:
    From, To = N.alias(), N.alias()
    return (t(S)
            .join(t(L).where(L.l_shipdate.between(date(1995, 1, 1), date(1996, 12, 31))), on=S.s_suppkey == L.l_suppkey)
            .join(t(O), on=L.l_orderkey == O.o_orderkey)
            .join(t(C), on=O.o_custkey == C.c_custkey)
            .join(t(From), on=S.s_nationkey == From.n_nationkey)
            .join(t(To), on=C.c_nationkey == To.n_nationkey)
            .where(((From.n_name == "FRANCE") & (To.n_name == "GERMANY"))
                   | ((From.n_name == "GERMANY") & (To.n_name == "FRANCE")))
            .select(supp_nation=From.n_name, cust_nation=To.n_name, l_year=L.l_shipdate.year(),
                    revenue=(L.l_extendedprice * (1 - L.l_discount)).sum())
            .order_by(col.supp_nation, col.cust_nation, col.l_year))


def q08(t: Tables, sf: float) -> Query[Any]:
    Buyer, Seller = N.alias(), N.alias()
    volume = L.l_extendedprice * (1 - L.l_discount)
    return (t(P).where(P.p_type == "ECONOMY ANODIZED STEEL")
            .join(t(L), on=P.p_partkey == L.l_partkey)
            .join(t(S), on=L.l_suppkey == S.s_suppkey)
            .join(t(O).where(O.o_orderdate.between(date(1995, 1, 1), date(1996, 12, 31))), on=L.l_orderkey == O.o_orderkey)
            .join(t(C), on=O.o_custkey == C.c_custkey)
            .join(t(Buyer), on=C.c_nationkey == Buyer.n_nationkey)
            .join(t(R).where(R.r_name == "AMERICA"), on=Buyer.n_regionkey == R.r_regionkey)
            .join(t(Seller), on=S.s_nationkey == Seller.n_nationkey)
            .select(o_year=O.o_orderdate.year(),
                    mkt_share=when(Seller.n_name == "BRAZIL", volume).otherwise(0).sum() / volume.sum())
            .order_by(col.o_year))


def q09(t: Tables, sf: float) -> Query[Any]:
    profit = L.l_extendedprice * (1 - L.l_discount) - PS.ps_supplycost * L.l_quantity
    return (t(P).where(P.p_name.contains("green"))
            .join(t(L), on=P.p_partkey == L.l_partkey)
            .join(t(S), on=L.l_suppkey == S.s_suppkey)
            .join(t(PS), on=(PS.ps_suppkey == L.l_suppkey) & (PS.ps_partkey == L.l_partkey))
            .join(t(O), on=L.l_orderkey == O.o_orderkey)
            .join(t(N), on=S.s_nationkey == N.n_nationkey)
            .select(nation=N.n_name, o_year=O.o_orderdate.year(), sum_profit=profit.sum())
            .order_by(col.nation, col.o_year.desc()))


def q10(t: Tables, sf: float) -> Query[Any]:
    return (t(C)
            .join(t(O).where(O.o_orderdate >= date(1993, 10, 1), O.o_orderdate < date(1994, 1, 1)),
                  on=C.c_custkey == O.o_custkey)
            .join(t(L).where(L.l_returnflag == "R"), on=O.o_orderkey == L.l_orderkey)
            .join(t(N), on=C.c_nationkey == N.n_nationkey)
            .select(C.c_custkey, C.c_name, C.c_acctbal, C.c_phone, N.n_name, C.c_address, C.c_comment,
                    revenue=(L.l_extendedprice * (1 - L.l_discount)).sum())
            .order_by(col.revenue.desc())
            .limit(20))


def q11(t: Tables, sf: float) -> Query[Any]:
    fraction = Decimal("0.0001") / Decimal(str(sf))
    return (t(PS)
            .join(t(S), on=PS.ps_suppkey == S.s_suppkey)
            .join(t(N).where(N.n_name == "GERMANY"), on=S.s_nationkey == N.n_nationkey)
            .select(PS.ps_partkey, value=(PS.ps_supplycost * PS.ps_availqty).sum())
            .with_columns(of_all=col.value.sum().over())
            .where(col.value > col.of_all * fraction)
            .select(PS.ps_partkey, col.value)
            .order_by(col.value.desc()))


def q12(t: Tables, sf: float) -> Query[Any]:
    urgent = O.o_orderpriority.is_in(["1-URGENT", "2-HIGH"])
    lines = t(L).where(L.l_shipmode.is_in(["MAIL", "SHIP"]), L.l_commitdate < L.l_receiptdate,
                       L.l_shipdate < L.l_commitdate,
                       L.l_receiptdate >= date(1994, 1, 1), L.l_receiptdate < date(1995, 1, 1))
    return (t(O)
            .join(lines, on=O.o_orderkey == L.l_orderkey)
            .select(L.l_shipmode,
                    high_line_count=when(urgent, 1).otherwise(0).sum(),
                    low_line_count=when(~urgent, 1).otherwise(0).sum())
            .order_by(L.l_shipmode))


def q13(t: Tables, sf: float) -> Query[Any]:
    wanted = t(O).where(~O.o_comment.matches("special.*requests"))
    return (t(C)
            .join(wanted, on=C.c_custkey == O.o_custkey, how="left")
            .select(C.c_custkey, c_count=O.o_orderkey.count())
            .select(col.c_count, custdist=count())
            .order_by(col.custdist.desc(), col.c_count.desc()))


def q14(t: Tables, sf: float) -> Query[Any]:
    revenue = L.l_extendedprice * (1 - L.l_discount)
    promo = when(P.p_type.starts_with("PROMO"), revenue).otherwise(0)
    return (t(L).where(L.l_shipdate >= date(1995, 9, 1), L.l_shipdate < date(1995, 10, 1))
            .join(t(P), on=L.l_partkey == P.p_partkey)
            .select(promo_revenue=Decimal("100.00") * promo.sum() / revenue.sum()))


def q15(t: Tables, sf: float) -> Query[Any]:
    revenue = (t(L).where(L.l_shipdate >= date(1996, 1, 1), L.l_shipdate < date(1996, 4, 1))
               .select(L.l_suppkey, total_revenue=(L.l_extendedprice * (1 - L.l_discount)).sum())
               .with_columns(best=col.total_revenue.max().over())
               .where(col.total_revenue == col.best))
    return (t(S)
            .join(revenue, on=S.s_suppkey == L.l_suppkey)
            .select(S.s_suppkey, S.s_name, S.s_address, S.s_phone, col.total_revenue)
            .order_by(S.s_suppkey))


def q16(t: Tables, sf: float) -> Query[Any]:
    complained = t(S).where(S.s_comment.matches("Customer.*Complaints"))
    return (t(PS)
            .join(t(P).where(P.p_brand != "Brand#45", ~P.p_type.starts_with("MEDIUM POLISHED"),
                             P.p_size.is_in([49, 14, 23, 45, 19, 3, 36, 9])),
                  on=PS.ps_partkey == P.p_partkey)
            .join(complained, on=PS.ps_suppkey == S.s_suppkey, how="anti")
            .select(P.p_brand, P.p_type, P.p_size, supplier_cnt=PS.ps_suppkey.count_distinct())
            .order_by(col.supplier_cnt.desc(), P.p_brand, P.p_type, P.p_size))


def q17(t: Tables, sf: float) -> Query[Any]:
    return (t(L)
            .join(t(P).where(P.p_brand == "Brand#23", P.p_container == "MED BOX"), on=L.l_partkey == P.p_partkey)
            .with_columns(usual=L.l_quantity.avg().over(L.l_partkey))
            .where(L.l_quantity < Decimal("0.2") * col.usual)
            .select(avg_yearly=L.l_extendedprice.sum() / Decimal("7.0")))


def q18(t: Tables, sf: float) -> Query[Any]:
    large = (t(L).select(L.l_orderkey, total_quantity=L.l_quantity.sum())
             .where(col.total_quantity > 300))
    return (t(O)
            .join(large, on=O.o_orderkey == L.l_orderkey)
            .join(t(C), on=O.o_custkey == C.c_custkey)
            .select(C.c_name, C.c_custkey, O.o_orderkey, O.o_orderdate, O.o_totalprice, col.total_quantity)
            .order_by(O.o_totalprice.desc(), O.o_orderdate)
            .limit(100))


def q19(t: Tables, sf: float) -> Query[Any]:
    def wanted(brand: str, containers: list[str], least: int, size: int) -> Any:
        return ((P.p_brand == brand) & P.p_container.is_in(containers)
                & L.l_quantity.between(least, least + 10) & P.p_size.between(1, size))

    return (t(L).where(L.l_shipmode.is_in(["AIR", "AIR REG"]), L.l_shipinstruct == "DELIVER IN PERSON")
            .join(t(P), on=L.l_partkey == P.p_partkey)
            .where(wanted("Brand#12", ["SM CASE", "SM BOX", "SM PACK", "SM PKG"], 1, 5)
                   | wanted("Brand#23", ["MED BAG", "MED BOX", "MED PKG", "MED PACK"], 10, 10)
                   | wanted("Brand#34", ["LG CASE", "LG BOX", "LG PACK", "LG PKG"], 20, 15))
            .select(revenue=(L.l_extendedprice * (1 - L.l_discount)).sum()))


def q20(t: Tables, sf: float) -> Query[Any]:
    shipped = (t(L).where(L.l_shipdate >= date(1994, 1, 1), L.l_shipdate < date(1995, 1, 1))
               .select(L.l_partkey, L.l_suppkey, quantity=L.l_quantity.sum()))
    excess = (t(PS)
              .join(t(P).where(P.p_name.starts_with("forest")), on=PS.ps_partkey == P.p_partkey, how="semi")
              .join(shipped, on=(PS.ps_partkey == L.l_partkey) & (PS.ps_suppkey == L.l_suppkey))
              .where(PS.ps_availqty > Decimal("0.5") * col.quantity))
    return (t(S)
            .join(t(N).where(N.n_name == "CANADA"), on=S.s_nationkey == N.n_nationkey)
            .join(excess, on=S.s_suppkey == PS.ps_suppkey, how="semi")
            .select(S.s_name, S.s_address)
            .order_by(S.s_name))


def q21(t: Tables, sf: float) -> Query[Any]:
    Other, Late = L.alias(), L.alias()
    late = t(Late).where(Late.l_receiptdate > Late.l_commitdate)
    return (t(S)
            .join(t(N).where(N.n_name == "SAUDI ARABIA"), on=S.s_nationkey == N.n_nationkey)
            .join(t(L).where(L.l_receiptdate > L.l_commitdate), on=S.s_suppkey == L.l_suppkey)
            .join(t(O).where(O.o_orderstatus == "F"), on=L.l_orderkey == O.o_orderkey)
            .join(t(Other), on=(Other.l_orderkey == L.l_orderkey) & (Other.l_suppkey != L.l_suppkey), how="semi")
            .join(late, on=(Late.l_orderkey == L.l_orderkey) & (Late.l_suppkey != L.l_suppkey), how="anti")
            .select(S.s_name, numwait=count())
            .order_by(col.numwait.desc(), S.s_name)
            .limit(100))


def q22(t: Tables, sf: float) -> Query[Any]:
    code = C.c_phone.slice(0, 2)
    return (t(C).where(code.is_in(["13", "31", "23", "29", "30", "18", "17"]))
            .with_columns(usual=when(C.c_acctbal > 0, C.c_acctbal).avg().over())
            .where(C.c_acctbal > col.usual)
            .join(t(O), on=C.c_custkey == O.o_custkey, how="anti")
            .select(cntrycode=code, numcust=count(), totacctbal=C.c_acctbal.sum())
            .order_by(col.cntrycode))


QUERIES = [q01, q02, q03, q04, q05, q06, q07, q08, q09, q10, q11, q12, q13, q14, q15, q16, q17, q18, q19, q20, q21, q22]
