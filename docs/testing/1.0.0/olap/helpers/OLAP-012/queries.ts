// The 22 questions of TPC-H in the TypeScript ORM, written by the tester from the text of the specification.
//
// Each function takes `t`, which gives the query of a model: a table of the database or the files of a
// bucket. One question is one query: nothing is collected on the way.
import { alias, count, date, decimal, int, model, text, value, when, type Query, type Shape } from "nabedra"

/** The name of the table of each model, for whoever makes `t`. */
export const names = new Map<object, string>()

function named<S extends object>(name: string, made: S): S {
  names.set(made, name)
  return made
}

/** The same table a second time. */
function again<S extends Shape>(original: S): S {
  return named(names.get(original)!, alias(original))
}

const money = () => decimal(15, 2)

export const Part = named("part", model("part", {
  p_partkey: int(), p_name: text(), p_mfgr: text(), p_brand: text(), p_type: text(), p_size: int(),
  p_container: text(), p_retailprice: money(), p_comment: text(),
}, { key: "p_partkey" }))

export const Supplier = named("supplier", model("supplier", {
  s_suppkey: int(), s_name: text(), s_address: text(), s_nationkey: int(), s_phone: text(), s_acctbal: money(),
  s_comment: text(),
}, { key: "s_suppkey" }))

export const Partsupp = named("partsupp", model("partsupp", {
  ps_partkey: int(), ps_suppkey: int(), ps_availqty: int(), ps_supplycost: money(), ps_comment: text(),
}))

export const Customer = named("customer", model("customer", {
  c_custkey: int(), c_name: text(), c_address: text(), c_nationkey: int(), c_phone: text(), c_acctbal: money(),
  c_mktsegment: text(), c_comment: text(),
}, { key: "c_custkey" }))

export const Orders = named("orders", model("orders", {
  o_orderkey: int(), o_custkey: int(), o_orderstatus: text(), o_totalprice: money(), o_orderdate: date(),
  o_orderpriority: text(), o_clerk: text(), o_shippriority: int(), o_comment: text(),
}, { key: "o_orderkey" }))

export const Lineitem = named("lineitem", model("lineitem", {
  l_orderkey: int(), l_partkey: int(), l_suppkey: int(), l_linenumber: int(), l_quantity: money(),
  l_extendedprice: money(), l_discount: money(), l_tax: money(), l_returnflag: text(), l_linestatus: text(),
  l_shipdate: date(), l_commitdate: date(), l_receiptdate: date(), l_shipinstruct: text(), l_shipmode: text(),
  l_comment: text(),
}))

export const Nation = named("nation", model("nation", {
  n_nationkey: int(), n_name: text(), n_regionkey: int(), n_comment: text(),
}, { key: "n_nationkey" }))

export const Region = named("region", model("region", {
  r_regionkey: int(), r_name: text(), r_comment: text(),
}, { key: "r_regionkey" }))

export const MODELS = [Part, Supplier, Partsupp, Customer, Orders, Lineitem, Nation, Region] as const

export type Tables = <S extends Shape>(model: S) => Query<S>

const C = Customer, L = Lineitem, N = Nation, O = Orders, P = Part, PS = Partsupp, R = Region, S = Supplier

/** l_extendedprice * (1 - l_discount), which half of the questions add up. */
const revenue = () => L.l_extendedprice.mul(value(1).sub(L.l_discount))

export function q01(t: Tables, sf: number) {
  return t(L)
    .where(L.l_shipdate.le("1998-09-02"))
    .select({
      l_returnflag: L.l_returnflag,
      l_linestatus: L.l_linestatus,
      sum_qty: L.l_quantity.sum(),
      sum_base_price: L.l_extendedprice.sum(),
      sum_disc_price: revenue().sum(),
      sum_charge: revenue().mul(value(1).add(L.l_tax)).sum(),
      avg_qty: L.l_quantity.avg(),
      avg_price: L.l_extendedprice.avg(),
      avg_disc: L.l_discount.avg(),
      count_order: count(),
    })
    .orderBy(L.l_returnflag, L.l_linestatus)
}

export function q02(t: Tables, sf: number) {
  return t(P).where(P.p_size.eq(15), P.p_type.endsWith("BRASS"))
    .join(t(PS), P.p_partkey.eq(PS.ps_partkey))
    .join(t(S), PS.ps_suppkey.eq(S.s_suppkey))
    .join(t(N), S.s_nationkey.eq(N.n_nationkey))
    .join(t(R).where(R.r_name.eq("EUROPE")), N.n_regionkey.eq(R.r_regionkey))
    .withColumns({ cheapest: PS.ps_supplycost.min().over({ per: P.p_partkey }) })
    .where(s => PS.ps_supplycost.eq(s.cheapest))
    .select({
      s_acctbal: S.s_acctbal, s_name: S.s_name, n_name: N.n_name, p_partkey: P.p_partkey, p_mfgr: P.p_mfgr,
      s_address: S.s_address, s_phone: S.s_phone, s_comment: S.s_comment,
    })
    .orderBy(S.s_acctbal.desc(), N.n_name, S.s_name, P.p_partkey)
    .limit(100)
}

export function q03(t: Tables, sf: number) {
  return t(C).where(C.c_mktsegment.eq("BUILDING"))
    .join(t(O).where(O.o_orderdate.lt("1995-03-15")), C.c_custkey.eq(O.o_custkey))
    .join(t(L).where(L.l_shipdate.gt("1995-03-15")), O.o_orderkey.eq(L.l_orderkey))
    .select({
      l_orderkey: L.l_orderkey, revenue: revenue().sum(), o_orderdate: O.o_orderdate,
      o_shippriority: O.o_shippriority,
    })
    .orderBy(s => s.revenue.desc(), s => s.o_orderdate)
    .limit(10)
}

export function q04(t: Tables, sf: number) {
  const late = t(L).where(L.l_commitdate.lt(L.l_receiptdate))
  return t(O).where(O.o_orderdate.ge("1993-07-01"), O.o_orderdate.lt("1993-10-01"))
    .join(late, O.o_orderkey.eq(L.l_orderkey), "semi")
    .select({ o_orderpriority: O.o_orderpriority, order_count: count() })
    .orderBy(O.o_orderpriority)
}

export function q05(t: Tables, sf: number) {
  return t(C)
    .join(t(O).where(O.o_orderdate.ge("1994-01-01"), O.o_orderdate.lt("1995-01-01")), C.c_custkey.eq(O.o_custkey))
    .join(t(L), O.o_orderkey.eq(L.l_orderkey))
    .join(t(S), L.l_suppkey.eq(S.s_suppkey).and(C.c_nationkey.eq(S.s_nationkey)))
    .join(t(N), S.s_nationkey.eq(N.n_nationkey))
    .join(t(R).where(R.r_name.eq("ASIA")), N.n_regionkey.eq(R.r_regionkey))
    .select({ n_name: N.n_name, revenue: revenue().sum() })
    .orderBy(s => s.revenue.desc())
}

export function q06(t: Tables, sf: number) {
  return t(L)
    .where(L.l_shipdate.ge("1994-01-01"), L.l_shipdate.lt("1995-01-01"),
      L.l_discount.between("0.05", "0.07"), L.l_quantity.lt(24))
    .select({ revenue: L.l_extendedprice.mul(L.l_discount).sum().optional() })
}

export function q07(t: Tables, sf: number) {
  const From = again(N), To = again(N)
  return t(S)
    .join(t(L).where(L.l_shipdate.between("1995-01-01", "1996-12-31")), S.s_suppkey.eq(L.l_suppkey))
    .join(t(O), L.l_orderkey.eq(O.o_orderkey))
    .join(t(C), O.o_custkey.eq(C.c_custkey))
    .join(t(From), S.s_nationkey.eq(From.n_nationkey))
    .join(t(To), C.c_nationkey.eq(To.n_nationkey))
    .where(From.n_name.eq("FRANCE").and(To.n_name.eq("GERMANY"))
      .or(From.n_name.eq("GERMANY").and(To.n_name.eq("FRANCE"))))
    .select({ supp_nation: From.n_name, cust_nation: To.n_name, l_year: L.l_shipdate.year(), revenue: revenue().sum() })
    .orderBy(s => s.supp_nation, s => s.cust_nation, s => s.l_year)
}

export function q08(t: Tables, sf: number) {
  const Buyer = again(N), Seller = again(N)
  return t(P).where(P.p_type.eq("ECONOMY ANODIZED STEEL"))
    .join(t(L), P.p_partkey.eq(L.l_partkey))
    .join(t(S), L.l_suppkey.eq(S.s_suppkey))
    .join(t(O).where(O.o_orderdate.between("1995-01-01", "1996-12-31")), L.l_orderkey.eq(O.o_orderkey))
    .join(t(C), O.o_custkey.eq(C.c_custkey))
    .join(t(Buyer), C.c_nationkey.eq(Buyer.n_nationkey))
    .join(t(R).where(R.r_name.eq("AMERICA")), Buyer.n_regionkey.eq(R.r_regionkey))
    .join(t(Seller), S.s_nationkey.eq(Seller.n_nationkey))
    .select({
      o_year: O.o_orderdate.year(),
      mkt_share: when(Seller.n_name.eq("BRAZIL"), revenue()).otherwise(0).sum().div(revenue().sum()),
    })
    .orderBy(s => s.o_year)
}

export function q09(t: Tables, sf: number) {
  const profit = revenue().sub(PS.ps_supplycost.mul(L.l_quantity))
  return t(P).where(P.p_name.contains("green"))
    .join(t(L), P.p_partkey.eq(L.l_partkey))
    .join(t(S), L.l_suppkey.eq(S.s_suppkey))
    .join(t(PS), PS.ps_suppkey.eq(L.l_suppkey).and(PS.ps_partkey.eq(L.l_partkey)))
    .join(t(O), L.l_orderkey.eq(O.o_orderkey))
    .join(t(N), S.s_nationkey.eq(N.n_nationkey))
    .select({ nation: N.n_name, o_year: O.o_orderdate.year(), sum_profit: profit.sum() })
    .orderBy(s => s.nation, s => s.o_year.desc())
}

export function q10(t: Tables, sf: number) {
  return t(C)
    .join(t(O).where(O.o_orderdate.ge("1993-10-01"), O.o_orderdate.lt("1994-01-01")), C.c_custkey.eq(O.o_custkey))
    .join(t(L).where(L.l_returnflag.eq("R")), O.o_orderkey.eq(L.l_orderkey))
    .join(t(N), C.c_nationkey.eq(N.n_nationkey))
    .select({
      c_custkey: C.c_custkey, c_name: C.c_name, revenue: revenue().sum(), c_acctbal: C.c_acctbal,
      n_name: N.n_name, c_address: C.c_address, c_phone: C.c_phone, c_comment: C.c_comment,
    })
    .orderBy(s => s.revenue.desc())
    .limit(20)
}

export function q11(t: Tables, sf: number) {
  // 0.0001 / SF, as text: a decimal has no other literal here.
  const fraction = (0.0001 / sf).toFixed(10)
  return t(PS)
    .join(t(S), PS.ps_suppkey.eq(S.s_suppkey))
    .join(t(N).where(N.n_name.eq("GERMANY")), S.s_nationkey.eq(N.n_nationkey))
    .select({ ps_partkey: PS.ps_partkey, value: PS.ps_supplycost.mul(PS.ps_availqty).sum() })
    .withColumns(s => ({ of_all: s.value.sum().over() }))
    .where(s => s.value.gt(s.of_all.mul(fraction)))
    .select(s => ({ ps_partkey: s.ps_partkey, value: s.value }))
    .orderBy(s => s.value.desc())
}

export function q12(t: Tables, sf: number) {
  const urgent = O.o_orderpriority.isIn(["1-URGENT", "2-HIGH"])
  const lines = t(L).where(L.l_shipmode.isIn(["MAIL", "SHIP"]), L.l_commitdate.lt(L.l_receiptdate),
    L.l_shipdate.lt(L.l_commitdate), L.l_receiptdate.ge("1994-01-01"), L.l_receiptdate.lt("1995-01-01"))
  return t(O)
    .join(lines, O.o_orderkey.eq(L.l_orderkey))
    .select({
      l_shipmode: L.l_shipmode,
      high_line_count: when(urgent, 1).otherwise(0).sum(),
      low_line_count: when(urgent.not(), 1).otherwise(0).sum(),
    })
    .orderBy(L.l_shipmode)
}

export function q13(t: Tables, sf: number) {
  const wanted = t(O).where(O.o_comment.matches("special.*requests").not())
  return t(C)
    .join(wanted, C.c_custkey.eq(O.o_custkey), "left")
    .select({ c_custkey: C.c_custkey, c_count: O.o_orderkey.count() })
    .select(s => ({ c_count: s.c_count, custdist: count() }))
    .orderBy(s => s.custdist.desc(), s => s.c_count.desc())
}

export function q14(t: Tables, sf: number) {
  const promo = when(P.p_type.startsWith("PROMO"), revenue()).otherwise(0)
  return t(L).where(L.l_shipdate.ge("1995-09-01"), L.l_shipdate.lt("1995-10-01"))
    .join(t(P), L.l_partkey.eq(P.p_partkey))
    .select({ promo_revenue: promo.sum().mul("100.00").div(revenue().sum()).optional() })
}

export function q15(t: Tables, sf: number) {
  const supplied = t(L).where(L.l_shipdate.ge("1996-01-01"), L.l_shipdate.lt("1996-04-01"))
    .select({ l_suppkey: L.l_suppkey, total_revenue: revenue().sum() })
    .withColumns(s => ({ best: s.total_revenue.max().over() }))
    .where(s => s.total_revenue.eq(s.best))
  return t(S)
    .join(supplied, (supplier, top) => supplier.s_suppkey.eq(top.l_suppkey))
    .select(s => ({
      s_suppkey: s.s_suppkey, s_name: s.s_name, s_address: s.s_address, s_phone: s.s_phone,
      total_revenue: s.total_revenue,
    }))
    .orderBy(s => s.s_suppkey)
}

export function q16(t: Tables, sf: number) {
  const complained = t(S).where(S.s_comment.matches("Customer.*Complaints"))
  return t(PS)
    .join(t(P).where(P.p_brand.ne("Brand#45"), P.p_type.startsWith("MEDIUM POLISHED").not(),
      P.p_size.isIn([49, 14, 23, 45, 19, 3, 36, 9])), PS.ps_partkey.eq(P.p_partkey))
    .join(complained, PS.ps_suppkey.eq(S.s_suppkey), "anti")
    .select({ p_brand: P.p_brand, p_type: P.p_type, p_size: P.p_size, supplier_cnt: PS.ps_suppkey.countDistinct() })
    .orderBy(s => s.supplier_cnt.desc(), s => s.p_brand, s => s.p_type, s => s.p_size)
}

export function q17(t: Tables, sf: number) {
  return t(L)
    .join(t(P).where(P.p_brand.eq("Brand#23"), P.p_container.eq("MED BOX")), L.l_partkey.eq(P.p_partkey))
    .withColumns({ usual: L.l_quantity.avg().over({ per: L.l_partkey }) })
    .where(s => L.l_quantity.lt(s.usual.mul("0.2")))
    .select({ avg_yearly: L.l_extendedprice.sum().div("7.0").optional() })
}

export function q18(t: Tables, sf: number) {
  const large = t(L)
    .select({ l_orderkey: L.l_orderkey, total_quantity: L.l_quantity.sum() })
    .where(s => s.total_quantity.gt(300))
  return t(O)
    .join(large, (order, sum) => order.o_orderkey.eq(sum.l_orderkey))
    .join(t(C), O.o_custkey.eq(C.c_custkey))
    .select(s => ({
      c_name: s.c_name, c_custkey: s.c_custkey, o_orderkey: s.o_orderkey, o_orderdate: s.o_orderdate,
      o_totalprice: s.o_totalprice, total_quantity: s.total_quantity,
    }))
    .orderBy(s => s.o_totalprice.desc(), s => s.o_orderdate)
    .limit(100)
}

export function q19(t: Tables, sf: number) {
  const wanted = (brand: string, containers: string[], least: number, size: number) =>
    P.p_brand.eq(brand).and(P.p_container.isIn(containers))
      .and(L.l_quantity.between(least, least + 10)).and(P.p_size.between(1, size))
  return t(L).where(L.l_shipmode.isIn(["AIR", "AIR REG"]), L.l_shipinstruct.eq("DELIVER IN PERSON"))
    .join(t(P), L.l_partkey.eq(P.p_partkey))
    .where(wanted("Brand#12", ["SM CASE", "SM BOX", "SM PACK", "SM PKG"], 1, 5)
      .or(wanted("Brand#23", ["MED BAG", "MED BOX", "MED PKG", "MED PACK"], 10, 10))
      .or(wanted("Brand#34", ["LG CASE", "LG BOX", "LG PACK", "LG PKG"], 20, 15)))
    .select({ revenue: revenue().sum().optional() })
}

export function q20(t: Tables, sf: number) {
  const shipped = t(L).where(L.l_shipdate.ge("1994-01-01"), L.l_shipdate.lt("1995-01-01"))
    .select({ l_partkey: L.l_partkey, l_suppkey: L.l_suppkey, quantity: L.l_quantity.sum() })
  const excess = t(PS)
    .join(t(P).where(P.p_name.startsWith("forest")), PS.ps_partkey.eq(P.p_partkey), "semi")
    .join(shipped, (stock, sent) => stock.ps_partkey.eq(sent.l_partkey).and(stock.ps_suppkey.eq(sent.l_suppkey)))
    .where(s => s.ps_availqty.gt(s.quantity.mul("0.5")))
  return t(S)
    .join(t(N).where(N.n_name.eq("CANADA")), S.s_nationkey.eq(N.n_nationkey))
    .join(excess, S.s_suppkey.eq(PS.ps_suppkey), "semi")
    .select({ s_name: S.s_name, s_address: S.s_address })
    .orderBy(S.s_name)
}

export function q21(t: Tables, sf: number) {
  const Other = again(L), Late = again(L)
  const late = t(Late).where(Late.l_receiptdate.gt(Late.l_commitdate))
  return t(S)
    .join(t(N).where(N.n_name.eq("SAUDI ARABIA")), S.s_nationkey.eq(N.n_nationkey))
    .join(t(L).where(L.l_receiptdate.gt(L.l_commitdate)), S.s_suppkey.eq(L.l_suppkey))
    .join(t(O).where(O.o_orderstatus.eq("F")), L.l_orderkey.eq(O.o_orderkey))
    .join(t(Other), Other.l_orderkey.eq(L.l_orderkey).and(Other.l_suppkey.ne(L.l_suppkey)), "semi")
    .join(late, Late.l_orderkey.eq(L.l_orderkey).and(Late.l_suppkey.ne(L.l_suppkey)), "anti")
    .select({ s_name: S.s_name, numwait: count() })
    .orderBy(s => s.numwait.desc(), s => s.s_name)
    .limit(100)
}

export function q22(t: Tables, sf: number) {
  const code = C.c_phone.slice(0, 2)
  return t(C).where(code.isIn(["13", "31", "23", "29", "30", "18", "17"]))
    .withColumns({ usual: when(C.c_acctbal.gt(0), C.c_acctbal).avg().over() })
    .where(s => C.c_acctbal.gt(s.usual))
    .join(t(O), C.c_custkey.eq(O.o_custkey), "anti")
    .select({ cntrycode: code, numcust: count(), totacctbal: C.c_acctbal.sum() })
    .orderBy(s => s.cntrycode)
}

export const QUERIES = [q01, q02, q03, q04, q05, q06, q07, q08, q09, q10, q11, q12, q13, q14, q15, q16, q17, q18, q19, q20, q21, q22]
