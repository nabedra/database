/** The 22 questions of TPC-H as TypeScript writes them. plan.test.mjs compares their plans with those of Python. */
import {
  alias, count, date, decimal, int, model, shape, text, value, when, type Database,
} from "../dist/index.js"

const Region = model("region", { regionkey: int(), name: text() }, { key: "regionkey" })
const Nation = model("nation", { nationkey: int(), name: text(), regionkey: int() }, { key: "nationkey" })
const Supplier = model("supplier", {
  suppkey: int(), name: text(), address: text(), nationkey: int(), phone: text(), acctbal: decimal(15, 2), comment: text(),
}, { key: "suppkey" })
const Customer = model("customer", {
  custkey: int(), name: text(), address: text(), nationkey: int(), phone: text(), acctbal: decimal(15, 2), mktsegment: text(), comment: text(),
}, { key: "custkey" })
const Part = model("part", {
  partkey: int(), name: text(), mfgr: text(), brand: text(), type: text(), size: int(), container: text(),
}, { key: "partkey" })
const PartSupp = model("partsupp", { partkey: int(), suppkey: int(), availqty: int(), supplycost: decimal(15, 2) })
const Order = model("orders", {
  orderkey: int(), custkey: int(), orderstatus: text(), totalprice: decimal(15, 2), orderdate: date(), orderpriority: text(),
  shippriority: int(), comment: text(),
}, { key: "orderkey" })
const Line = model("lineitem", {
  orderkey: int(), partkey: int(), suppkey: int(), quantity: decimal(15, 2), extendedprice: decimal(15, 2), discount: decimal(15, 2),
  tax: decimal(15, 2), returnflag: text(), linestatus: text(), shipdate: date(), commitdate: date(), receiptdate: date(),
  shipinstruct: text(), shipmode: text(),
})
export const tpchModels = [Region, Nation, Supplier, Customer, Part, PartSupp, Order, Line]

const net = Line.extendedprice.mul(value(1).sub(Line.discount))

export const tpch = {
  q1: (db: Database) => {
    const Summary = shape({
      returnflag: Line.returnflag, linestatus: Line.linestatus, quantity: Line.quantity.sum(), base_price: Line.extendedprice.sum(),
      net_price: net.sum(), charge: net.mul(value(1).add(Line.tax)).sum(), avg_quantity: Line.quantity.avg(),
      avg_price: Line.extendedprice.avg(), avg_discount: Line.discount.avg(), lines: count(),
    })
    return db.table(Line).where(Line.shipdate.le("1998-09-02")).select(Summary).orderBy(Summary.returnflag, Summary.linestatus)
  },
  q2: (db: Database) => {
    const Offer = shape({
      acctbal: Supplier.acctbal, supplier: Supplier.name, nation: Nation.name, partkey: Part.partkey, mfgr: Part.mfgr,
      address: Supplier.address, phone: Supplier.phone, comment: Supplier.comment, cost: PartSupp.supplycost,
      cheapest: PartSupp.supplycost.min().over({ per: Part.partkey }),
    })
    return db.table(Part)
      .join(db.table(PartSupp), Part.partkey.eq(PartSupp.partkey))
      .join(db.table(Supplier), PartSupp.suppkey.eq(Supplier.suppkey))
      .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
      .join(db.table(Region), Nation.regionkey.eq(Region.regionkey))
      .where(Part.size.eq(15), Part.type.endsWith("BRASS"), Region.name.eq("EUROPE"))
      .select(Offer)
      .where(Offer.cost.eq(Offer.cheapest))
      .select(({ cost, cheapest, ...offer }) => offer)
      .orderBy(Offer.acctbal.desc(), Offer.nation, Offer.supplier, Offer.partkey)
      .limit(100)
  },
  q3: (db: Database) => {
    const Unshipped = shape({ orderkey: Line.orderkey, revenue: net.sum(), orderdate: Order.orderdate, shippriority: Order.shippriority })
    return db.table(Customer)
      .join(db.table(Order), Customer.custkey.eq(Order.custkey))
      .join(db.table(Line), Line.orderkey.eq(Order.orderkey))
      .where(Customer.mktsegment.eq("BUILDING"), Order.orderdate.lt("1995-03-15"), Line.shipdate.gt("1995-03-15"))
      .select(Unshipped)
      .orderBy(Unshipped.revenue.desc(), Unshipped.orderdate)
      .limit(10)
  },
  q4: (db: Database) => {
    const late = db.table(Line).where(Line.commitdate.lt(Line.receiptdate))
    return db.table(Order)
      .where(Order.orderdate.ge("1993-07-01"), Order.orderdate.lt("1993-10-01"))
      .join(late, Order.orderkey.eq(Line.orderkey), "semi")
      .select({ orderpriority: Order.orderpriority, orders: count() })
      .orderBy(Order.orderpriority)
  },
  q5: (db: Database) => {
    const Local = shape({ nation: Nation.name, revenue: net.sum() })
    return db.table(Customer)
      .join(db.table(Order), Customer.custkey.eq(Order.custkey))
      .join(db.table(Line), Line.orderkey.eq(Order.orderkey))
      .join(db.table(Supplier), Line.suppkey.eq(Supplier.suppkey).and(Customer.nationkey.eq(Supplier.nationkey)))
      .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
      .join(db.table(Region), Nation.regionkey.eq(Region.regionkey))
      .where(Region.name.eq("ASIA"), Order.orderdate.ge("1994-01-01"), Order.orderdate.lt("1995-01-01"))
      .select(Local)
      .orderBy(Local.revenue.desc())
  },
  q6: (db: Database) => db.table(Line)
    .where(Line.shipdate.ge("1994-01-01"), Line.shipdate.lt("1995-01-01"), Line.discount.between("0.05", "0.07"), Line.quantity.lt(24))
    .select({ revenue: Line.extendedprice.mul(Line.discount).sum().optional() }),
  q7: (db: Database) => {
    const Buyer = alias(Nation)
    const Shipping = shape({ supp_nation: Nation.name, cust_nation: Buyer.name, year: Line.shipdate.year(), revenue: net.sum() })
    const franceGermany = Nation.name.eq("FRANCE").and(Buyer.name.eq("GERMANY"))
    const germanyFrance = Nation.name.eq("GERMANY").and(Buyer.name.eq("FRANCE"))
    return db.table(Supplier)
      .join(db.table(Line), Supplier.suppkey.eq(Line.suppkey))
      .join(db.table(Order), Order.orderkey.eq(Line.orderkey))
      .join(db.table(Customer), Customer.custkey.eq(Order.custkey))
      .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
      .join(db.table(Buyer), Customer.nationkey.eq(Buyer.nationkey))
      .where(franceGermany.or(germanyFrance), Line.shipdate.between("1995-01-01", "1996-12-31"))
      .select(Shipping)
      .orderBy(Shipping.supp_nation, Shipping.cust_nation, Shipping.year)
  },
  q8: (db: Database) => {
    const Seller = alias(Nation)
    const Share = shape({
      year: Order.orderdate.year(), share: when(Seller.name.eq("BRAZIL"), net).otherwise(0).sum().div(net.sum()),
    })
    return db.table(Part)
      .join(db.table(Line), Part.partkey.eq(Line.partkey))
      .join(db.table(Supplier), Supplier.suppkey.eq(Line.suppkey))
      .join(db.table(Order), Line.orderkey.eq(Order.orderkey))
      .join(db.table(Customer), Order.custkey.eq(Customer.custkey))
      .join(db.table(Nation), Customer.nationkey.eq(Nation.nationkey))
      .join(db.table(Region), Nation.regionkey.eq(Region.regionkey))
      .join(db.table(Seller), Supplier.nationkey.eq(Seller.nationkey))
      .where(Region.name.eq("AMERICA"), Order.orderdate.between("1995-01-01", "1996-12-31"), Part.type.eq("ECONOMY ANODIZED STEEL"))
      .select(Share)
      .orderBy(Share.year)
  },
  q9: (db: Database) => {
    const Profit = shape({
      nation: Nation.name, year: Order.orderdate.year(), profit: net.sub(PartSupp.supplycost.mul(Line.quantity)).sum(),
    })
    return db.table(Part)
      .join(db.table(Line), Part.partkey.eq(Line.partkey))
      .join(db.table(Supplier), Supplier.suppkey.eq(Line.suppkey))
      .join(db.table(PartSupp), PartSupp.suppkey.eq(Line.suppkey).and(PartSupp.partkey.eq(Line.partkey)))
      .join(db.table(Order), Order.orderkey.eq(Line.orderkey))
      .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
      .where(Part.name.contains("green"))
      .select(Profit)
      .orderBy(Profit.nation, Profit.year.desc())
  },
  q10: (db: Database) => {
    const Returned = shape({
      custkey: Customer.custkey, name: Customer.name, revenue: net.sum(), acctbal: Customer.acctbal, nation: Nation.name,
      address: Customer.address, phone: Customer.phone, comment: Customer.comment,
    })
    return db.table(Customer)
      .join(db.table(Order), Customer.custkey.eq(Order.custkey))
      .join(db.table(Line), Line.orderkey.eq(Order.orderkey))
      .join(db.table(Nation), Customer.nationkey.eq(Nation.nationkey))
      .where(Order.orderdate.ge("1993-10-01"), Order.orderdate.lt("1994-01-01"), Line.returnflag.eq("R"))
      .select(Returned)
      .orderBy(Returned.revenue.desc())
      .limit(20)
  },
  q11: (db: Database) => db.table(PartSupp)
    .join(db.table(Supplier), PartSupp.suppkey.eq(Supplier.suppkey))
    .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
    .where(Nation.name.eq("GERMANY"))
    .select({ partkey: PartSupp.partkey, value: PartSupp.supplycost.mul(PartSupp.availqty).sum() })
    .select(s => ({ ...s, all_parts: s.value.sum().over() }))
    .where(s => s.value.gt(s.all_parts.mul("0.0001")))
    .select(s => ({ partkey: s.partkey, value: s.value }))
    .orderBy(s => s.value.desc()),
  q12: (db: Database) => {
    const urgent = Order.orderpriority.isIn(["1-URGENT", "2-HIGH"])
    return db.table(Order)
      .join(db.table(Line), Order.orderkey.eq(Line.orderkey))
      .where(Line.shipmode.isIn(["MAIL", "SHIP"]), Line.commitdate.lt(Line.receiptdate), Line.shipdate.lt(Line.commitdate),
        Line.receiptdate.ge("1994-01-01"), Line.receiptdate.lt("1995-01-01"))
      .select({ shipmode: Line.shipmode, high: when(urgent, 1).otherwise(0).sum(), low: when(urgent, 0).otherwise(1).sum() })
      .orderBy(Line.shipmode)
  },
  q13: (db: Database) => db.table(Customer)
    .join(db.table(Order).where(Order.comment.matches(/special.*requests/).not()), Customer.custkey.eq(Order.custkey), "left")
    .select({ custkey: Customer.custkey, orders: Order.orderkey.count() })
    .select(s => ({ orders: s.orders, customers: count() }))
    .orderBy(s => s.customers.desc(), s => s.orders.desc()),
  q14: (db: Database) => {
    const promo = when(Part.type.startsWith("PROMO"), net).otherwise(0)
    return db.table(Line)
      .join(db.table(Part), Line.partkey.eq(Part.partkey))
      .where(Line.shipdate.ge("1995-09-01"), Line.shipdate.lt("1995-10-01"))
      .select({ percent: value(100).mul(promo.sum()).div(net.sum()).optional() })
  },
  q15: (db: Database) => {
    const sold = db.table(Line)
      .where(Line.shipdate.ge("1996-01-01"), Line.shipdate.lt("1996-04-01"))
      .select({ suppkey: Line.suppkey, revenue: net.sum() })
      .select(s => ({ ...s, highest: s.revenue.max().over() }))
      .where(s => s.revenue.eq(s.highest))
    return db.table(Supplier)
      .join(sold, (supplier, best) => supplier.suppkey.eq(best.suppkey))
      .select(s => ({ suppkey: Supplier.suppkey, name: s.name, address: s.address, phone: s.phone, revenue: s.revenue }))
      .orderBy(s => s.suppkey)
  },
  q16: (db: Database) => {
    const complaints = db.table(Supplier).where(Supplier.comment.matches(/Customer.*Complaints/))
    return db.table(PartSupp)
      .join(db.table(Part), Part.partkey.eq(PartSupp.partkey))
      .where(Part.brand.ne("Brand#45"), Part.type.startsWith("MEDIUM POLISHED").not(), Part.size.isIn([49, 14, 23, 45, 19, 3, 36, 9]))
      .join(complaints, PartSupp.suppkey.eq(Supplier.suppkey), "anti")
      .select({ brand: Part.brand, type: Part.type, size: Part.size, suppliers: PartSupp.suppkey.countDistinct() })
      .orderBy(s => s.suppliers.desc(), Part.brand, Part.type, Part.size)
  },
  q17: (db: Database) => db.table(Line)
    .join(db.table(Part), Part.partkey.eq(Line.partkey))
    .where(Part.brand.eq("Brand#23"), Part.container.eq("MED BOX"))
    .select({ price: Line.extendedprice, quantity: Line.quantity, usual: Line.quantity.avg().over({ per: Line.partkey }) })
    .where(s => s.quantity.lt(s.usual.mul("0.2")))
    .select(s => ({ yearly: s.price.sum().div(7).optional() })),
  q18: (db: Database) => {
    const Size = shape({ orderkey: Line.orderkey, quantity: Line.quantity.sum() })
    return db.table(Customer)
      .join(db.table(Order), Customer.custkey.eq(Order.custkey))
      .join(db.table(Line).select(Size).where(Size.quantity.gt(300)), Order.orderkey.eq(Size.orderkey))
      .select({
        name: Customer.name, custkey: Customer.custkey, orderkey: Order.orderkey, orderdate: Order.orderdate, totalprice: Order.totalprice,
        quantity: Size.quantity,
      })
      .orderBy(Order.totalprice.desc(), Order.orderdate)
      .limit(100)
  },
  q19: (db: Database) => {
    const fits = (brand: string, containers: string[], low: number, size: number) => Part.brand.eq(brand)
      .and(Part.container.isIn(containers)).and(Line.quantity.between(low, low + 10)).and(Part.size.between(1, size))
    return db.table(Line)
      .join(db.table(Part), Part.partkey.eq(Line.partkey))
      .where(Line.shipmode.isIn(["AIR", "AIR REG"]), Line.shipinstruct.eq("DELIVER IN PERSON"),
        fits("Brand#12", ["SM CASE", "SM BOX", "SM PACK", "SM PKG"], 1, 5)
          .or(fits("Brand#23", ["MED BAG", "MED BOX", "MED PKG", "MED PACK"], 10, 10))
          .or(fits("Brand#34", ["LG CASE", "LG BOX", "LG PACK", "LG PKG"], 20, 15)))
      .select({ revenue: net.sum().optional() })
  },
  q20: (db: Database) => {
    const Shipped = shape({ partkey: Line.partkey, suppkey: Line.suppkey, quantity: Line.quantity.sum() })
    const shipped = db.table(Line).where(Line.shipdate.ge("1994-01-01"), Line.shipdate.lt("1995-01-01")).select(Shipped)
    const surplus = db.table(PartSupp)
      .join(db.table(Part).where(Part.name.startsWith("forest")), PartSupp.partkey.eq(Part.partkey), "semi")
      .join(shipped, PartSupp.partkey.eq(Shipped.partkey).and(PartSupp.suppkey.eq(Shipped.suppkey)))
      .where(PartSupp.availqty.mul("1.0").gt(Shipped.quantity.mul("0.5")))
    return db.table(Supplier)
      .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
      .where(Nation.name.eq("CANADA"))
      .join(surplus, Supplier.suppkey.eq(PartSupp.suppkey), "semi")
      .select({ name: Supplier.name, address: Supplier.address })
      .orderBy(Supplier.name)
  },
  q21: (db: Database) => {
    const Other = alias(Line), Late = alias(Line)
    return db.table(Supplier)
      .join(db.table(Line), Supplier.suppkey.eq(Line.suppkey))
      .join(db.table(Order), Order.orderkey.eq(Line.orderkey))
      .join(db.table(Nation), Supplier.nationkey.eq(Nation.nationkey))
      .where(Order.orderstatus.eq("F"), Line.receiptdate.gt(Line.commitdate), Nation.name.eq("SAUDI ARABIA"))
      .join(db.table(Other), Other.orderkey.eq(Line.orderkey).and(Other.suppkey.ne(Line.suppkey)), "semi")
      .join(db.table(Late).where(Late.receiptdate.gt(Late.commitdate)), Late.orderkey.eq(Line.orderkey).and(Late.suppkey.ne(Line.suppkey)), "anti")
      .select({ supplier: Supplier.name, waiting: count() })
      .orderBy(s => s.waiting.desc(), Supplier.name)
      .limit(100)
  },
  q22: (db: Database) => {
    const prefix = Customer.phone.slice(0, 2)
    return db.table(Customer)
      .where(prefix.isIn(["13", "31", "23", "29", "30", "18", "17"]))
      .select({
        custkey: Customer.custkey, code: prefix, acctbal: Customer.acctbal,
        usual: when(Customer.acctbal.gt(0), Customer.acctbal).avg().over(),
      })
      .where(s => s.acctbal.gt(s.usual.fillNull(0)))
      .join(db.table(Order), (caller, order) => caller.custkey.eq(order.custkey), "anti")
      .select(s => ({ code: s.code, customers: count(), acctbal: s.acctbal.sum() }))
      .orderBy(s => s.code)
  },
}
