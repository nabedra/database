"""python gen.py URL SEED COUNT"""
import sys, random, math, os, time, collections
sys.path[:0]=["orm/python/src","docs/testing/1.0.0/olap/helpers/OLAP-006"]
from decimal import Decimal as D
import duckdb, pyarrow as pa, pyarrow.parquet as pq
from nabedra import Column, Model, Database, col, column, count, row_number, rank, dense_rank, buckets, when, greatest, least, NabedraError
nan,inf=float("nan"),float("inf")
url,seed,N=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]); only=int(sys.argv[4]) if len(sys.argv)>4 else None
R=random.Random(seed); SOFT=seed%2
name=f"odd{seed}_{int(time.time())}"
class T(Model, table=name, key="id"):
    id: Column[int]
    i: Column[int|None]
    f: Column[float|None]
    g: Column[float|None] = column(bits=32)
    d: Column[D|None] = column(digits=38, scale=10)
    e: Column[D] = column(digits=9, scale=2)
    p: Column[D|None] = column(digits=20, scale=0)
    s8: Column[int|None] = column(bits=8)
    t: Column[str|None]
    ln: Column[list[int|None]|None]
    lq: Column[list[int]]
def m(x,q=.2): return None if R.random()<q else x
rows=[]
for k in range(60):
    rows.append(dict(id=k,i=m(R.choice([0,1,2,-3,7,1000,2**40])),f=m(R.choice([nan,inf,-inf,-0.0,0.0,1.5,2.5,-2.5,1e300,-1e300,0.1])),
      g=m(R.choice([nan,inf,-0.0,0.5,1.5,0.1,-3.25])),
      d=m(R.choice([D("1.0000000001"),D("-52.8914028108"),*([D("99999999999.9999999999"),D("-99999999999.5")] if SOFT else [D("9999999999999999999999999999.9999999999"),D("-9999999999999999999999999999.5")]),D("0.5"),D("1.5"),D("2.5"),D("0"),D("1")])),
      e=R.choice([D("9999999.99"),D("-9999999.95"),D("0.05"),D("0.15"),D("1.50"),D("2.50"),D("1"),D("0")]),
      p=m(R.choice([D(10**9-1) if SOFT else D(10**20-1),D(-5),D(5),D(15),D(0),D(1),D(2)])),s8=m(R.choice([127,-128,0,1,2,5])),
      t=m(R.choice(["1","2.5"," 7","x","","-3","1e3"])),
      ln=m([m(R.randrange(4),.3) for _ in range(R.randrange(4))]),lq=[R.randrange(4) for _ in range(R.randrange(4))]))
schema=pa.schema([("id",pa.int64()),("i",pa.int64()),("f",pa.float64()),("g",pa.float32()),("d",pa.decimal128(38,10)),("e",pa.decimal128(9,2)),("p",pa.decimal128(20,0)),("s8",pa.int8()),("t",pa.string()),("ln",pa.list_(pa.int64())),("lq",pa.list_(pa.int64()))])
os.makedirs("/tmp/ci/gen",exist_ok=True); path=f"/tmp/ci/gen/{name}.parquet"
pq.write_table(pa.Table.from_pylist(rows,schema=schema),path)
db=Database(url,"d"*43,mode="olap",timeout=900); table=db.create_table(T)
for at in range(0,60,20): table.insert_many([T(**r) for r in rows[at:at+20]])
con=duckdb.connect(); con.execute(f"CREATE TABLE t AS SELECT * FROM '{path}'")
from pyspark.sql import SparkSession
sp=SparkSession.builder.master("local[2]").config("spark.ui.enabled","false").config("spark.ui.showConsoleProgress","false").config("spark.sql.shuffle.partitions","2").config("spark.driver.memory","2g").config("spark.sql.session.timeZone","UTC").getOrCreate()
sp.sparkContext.setLogLevel("OFF")
import logging; logging.getLogger("SQLQueryContextLogger").disabled=True
sp.read.parquet(path).coalesce(1).cache().createOrReplaceTempView("t")

def fl(v): 
    n={"nan":"NaN","inf":"Infinity","-inf":"-Infinity"}.get(str(v),repr(v)); return f"CAST('{n}' AS DOUBLE)"
class Q:
    """One step: the query, its two texts and the kind of each column."""
    def __init__(s,o,k,x,c,text): s.o,s.k,s.x,s.c,s.text=o,k,x,c,text   # orm, duck, spark, kinds, orm text
class G:
    def __init__(g,r): g.r,g.n=r,0
    def new(g): g.n+=1; return f"c{g.n}"
    def pick(g,q,kind): return [n for n,k in q.c.items() if k==kind]
    # an expression is (orm, duck, spark, text)
    def e(g,q,kind,depth=2):
        r=g.r; known=g.pick(q,kind)
        if known and (depth<=0 or r.random()<.25):
            n=r.choice(known); return col[n],n,n,n
        E=lambda k,dd=1: g.e(q,k,depth-dd)
        if depth<-3 or not q.c: raise LookupError
        def f(kindfn):
            return kindfn()
        def B(k): return g.b(q,depth-1)
        def two(k,fo,d,s=None,t=None):
            a,b=E(k),E(k); return fo(a[0],b[0]),d.format(a[1],b[1]),(s or d).format(a[2],b[2]),(t or s or d).format(a[3],b[3])
        def one(k,fo,d,s=None,t=None):
            a=E(k); return fo(a[0]),d.format(a[1]),(s or d).format(a[2]),(t or s or d).format(a[3])
        def cond(k):
            c,a,b=B(0),E(k),E(k)
            return when(c[0],a[0]).otherwise(b[0]),*(f"CASE WHEN {c[z]} THEN {a[z]} ELSE {b[z]} END" for z in (1,2,3))
        if kind=="int":
            n=r.randrange(1,6)
            return r.choice([lambda:one("int",lambda a:a%n,f"(({{0}}) % {n})"),
              lambda:one("int",lambda a:a-a,"(({0})-({0}))"),lambda:one("list",lambda a:a.list_length(),"len({0})","size({0})"),
              lambda:one("list",lambda a:a.list_get(0),"({0})[1]","get({0},0)"),lambda:one("int",lambda a:a.fill_null(n),f"coalesce({{0}},{n})"),
              lambda:cond("int"),lambda:one("int",lambda a:a.null_if(n),f"nullif({{0}},{n})"),
              lambda:two("int",lambda a,b:greatest(a,b),"greatest({0},{1})"),lambda:one("dec",lambda a:a.sign(),"CAST(sign({0}) AS BIGINT)","CAST(signum({0}) AS BIGINT)")])()
        if kind=="float":
            v=r.choice([nan,inf,-inf,0.0,1.5])
            return r.choice([lambda:one("float",lambda a:a.fill_null(v),f"coalesce({{0}},{fl(v)})"),
              lambda:(lambda c,a:(when(c[0],v).otherwise(a[0]),*(f"CASE WHEN {c[z]} THEN {fl(v)} ELSE {a[z]} END" for z in (1,2,3))))(B(0),E("float")),
              lambda:(lambda c:(when(c[0],v).otherwise(0.5),*(f"CASE WHEN {c[z]} THEN {fl(v)} ELSE {fl(.5)} END" for z in (1,2,3))))(B(0)),
              lambda:one("float",lambda a:a-a,"(({0})-({0}))"),lambda:one("float",lambda a:-a,"(-({0}))"),lambda:one("float",lambda a:a.null_if(v),f"nullif({{0}},{fl(v)})"),
              lambda:two("float",lambda a,b:greatest(a,b),"greatest({0},{1})"),lambda:two("float",lambda a,b:least(a,b),"least({0},{1})"),
              lambda:one("dec",lambda a:a.to_float(),"CAST({0} AS DOUBLE)"),lambda:one("int",lambda a:a.to_float(),"CAST({0} AS DOUBLE)"),
              lambda:one("float",lambda a:a.round(1),"round({0},1)"),lambda:cond("float")])()
        if kind=="dec":
            k=r.randrange(-3,12)
            def rnd():
                a=E("dec"); return a[0].round(k),f"round({a[1]},{k})",f"round({a[2]},{k})",f"round({a[3]},{k})"
            return r.choice([rnd,rnd,rnd,lambda:two("dec",lambda a,b:a+b,"({0}+{1})"),lambda:two("dec",lambda a,b:a-b,"({0}-{1})"),
              lambda:one("dec",lambda a:abs(a),"abs({0})"),lambda:one("dec",lambda a:-a,"(-{0})"),lambda:one("dec",lambda a:a.fill_null(D("0.05")),"coalesce({0},0.05)"),
              lambda:cond("dec"),lambda:two("dec",lambda a,b:greatest(a,b),"greatest({0},{1})"),lambda:two("dec",lambda a,b:least(a,b),"least({0},{1})"),
              lambda:(lambda a,b:(a[0].fill_null(b[0]),*(f"coalesce({a[z]},{b[z]})" for z in (1,2,3))))(E("dec"),E("dec"))])()
        if kind=="list":
            return r.choice([lambda:cond("list"),lambda:two("list",lambda a,b:a.fill_null(b),"coalesce({0},{1})")])()
        if kind=="bool": return g.b(q,depth)
        if kind=="text": return one("int",lambda a:a.to_text(),"CAST({0} AS VARCHAR)","CAST({0} AS STRING)")
        raise LookupError
    def b(g,q,depth=1):
        r=g.r; kinds=[k for k in ("int","float","dec","list","float") if g.pick(q,k)]
        if not kinds: raise LookupError
        if depth>0 and r.random()<.2:
            a,b=g.b(q,depth-1),g.b(q,depth-1)
            return r.choice([lambda:(a[0]&b[0],*(f"(({a[z]}) AND ({b[z]}))" for z in (1,2,3))),lambda:(a[0]|b[0],*(f"(({a[z]}) OR ({b[z]}))" for z in (1,2,3))),lambda:(~a[0],*(f"(NOT ({a[z]}))" for z in (1,2,3)))])()
        k=r.choice(kinds); a=g.e(q,k,depth)
        if r.random()<.1: return a[0].is_null(),*(f"({a[z]} IS NULL)" for z in (1,2,3))
        if k=="list" and r.random()<.6:
            n=r.randrange(5); return a[0].list_contains(n),f"(CASE WHEN list_contains({a[1]},{n}) THEN true WHEN list_count({a[1]})=len({a[1]}) THEN false END)",f"array_contains({a[2]},{n}L)",f"list_contains({a[3]},{n})"
        val={"int":[0,1,2,-3,1000],"float":[nan,inf,-inf,0.0,1.5,0.1],"dec":[D("1"),D("0.05"),D("1.0000000001"),D("9999999.99"),D(10**20)],"list":[[1],[],[0,1]]}[k]
        w=lambda v: fl(v) if k=="float" else str(v)
        if k in("int","float","dec"):
            if r.random()<.2:
                vs=r.sample(val,r.randrange(1,4)); return a[0].is_in(vs),*(f"({a[z]} IN ({','.join(map(w,vs))}))" for z in (1,2,3))
            if r.random()<.15:
                x,y=r.choice(val),r.choice(val); return a[0].between(x,y),*(f"({a[z]} BETWEEN {w(x)} AND {w(y)})" for z in (1,2,3))
            if r.random()<.6:
                v=r.choice(val); other=(v,w(v),w(v),w(v))
            else: other=g.e(q,k,depth-1)
        else: other=g.e(q,k,depth-1)
        op=r.choice(["=","<>","<",">","<=",">=","same"] if k!="list" else ["=","<>","same"])
        o={"=":lambda x,y:x==y,"<>":lambda x,y:x!=y,"<":lambda x,y:x<y,">":lambda x,y:x>y,"<=":lambda x,y:x<=y,">=":lambda x,y:x>=y,"same":lambda x,y:x.same_as(y)}[op](a[0],other[0])
        if op=="same": return o,f"({a[1]} IS NOT DISTINCT FROM {other[1]})",f"({a[2]} <=> {other[2]})",f"same_as({a[3]},{other[3]})"
        return o,*(f"({a[z]} {op} {other[z]})" for z in (1,2,3))
    def fail(g,q):
        """What gives an error in some rows."""
        r=g.r; ids=g.pick(q,"int"); n=r.choice(ids); k=r.randrange(0,5)
        if g.pick(q,"text") and r.random()<.3:
            t=r.choice(g.pick(q,"text")); return "int",col[t].to_int(),f"CAST({t} AS BIGINT)",f"CAST({t} AS BIGINT)",f"to_int({t})"
        if r.random()<.5: return "float",col[n]/(col[n]-k),f"({n}/CASE WHEN {n}-{k}=0 THEN CAST(error('zero') AS BIGINT) ELSE {n}-{k} END)",f"({n}/({n}-{k}))",f"{n}/({n}-{k})"
        return "int",col[n]*(2**60),f"({n}*{2**60})",f"({n}*{2**60}L)",f"({n}*2**60)"
    def any(g,q,kinds="int float dec list bool int float dec".split()):
        for _ in range(20):
            k=g.r.choice(kinds)
            try: return (k,*g.e(q,k))
            except LookupError: pass
        raise LookupError
    def total(g,q):
        r=g.r; w=r.randrange(9)
        if w==0: return "int",count(),"count(*)","count(*)","count()"
        k,o,d,s,t=g.any(q,["int","float","dec"])
        if w==1: return "int",o.count(),f"count({d})",f"count({s})",f"count({t})"
        if w==2: return "int",o.count_distinct(),f"count(DISTINCT {d})",f"count(DISTINCT {s})",f"count_distinct({t})"
        if w in(3,4): x=r.choice(["min","max"]); return k,getattr(o,x)(),f"{x}({d})",f"{x}({s})",f"{x}({t})"
        if w==5 : return ("dec" if k=="dec" else k),o.sum(),f"sum({d})",f"sum({s})",f"sum({t})"
        if w==6:
            return ("adec" if k=="dec" else "afloat"),o.avg(),f"avg({d})",f"avg({s})",f"avg({t})"
        if w==7 and k!="dec":
            x=r.choice([0,.25,.3,.5,1]); return "afloat",o.percentile(x),f"quantile_cont(CAST({d} AS DOUBLE),{x})",f"percentile({s},{x})",f"percentile({t},{x})"
        k2,o2,d2,s2,t2=g.any(q,["int","float"])
        return "afloat",o.correlation(o2),f"CASE WHEN NOT coalesce(isfinite(CAST(min({d}) FILTER ({d2} IS NOT NULL) AS DOUBLE)) AND min({d}) FILTER ({d2} IS NOT NULL)=max({d}) FILTER ({d2} IS NOT NULL),false) AND NOT coalesce(isfinite(CAST(min({d2}) FILTER ({d} IS NOT NULL) AS DOUBLE)) AND min({d2}) FILTER ({d} IS NOT NULL)=max({d2}) FILTER ({d} IS NOT NULL),false) THEN corr({d},{d2}) END",f"corr({s},{s2})",f"corr({t},{t2})"
    # steps
    def base(g):
        c=dict(id="int",i="int",f="float",d="dec",e="dec",p="dec",t="text",ln="list",lq="list",g="f32",s8="i8")
        q=Q(db.table(T),"SELECT * FROM t","SELECT * FROM t",c,"t")
        c2=dict(c); 
        q=Q(q.o.with_columns(g2=col.g.to_float(),s2=col.s8.to_int()),f"SELECT *, CAST(g AS DOUBLE) g2, CAST(s8 AS BIGINT) s2 FROM t","SELECT *, CAST(g AS DOUBLE) g2, CAST(s8 AS BIGINT) s2 FROM t",{**c,"g2":"float","s2":"int"},"t+")
        keep=["id"]+g.r.sample([n for n in q.c if n!="id" and n not in("g","s8")],5)
        return g.sel(q,[(n,q.c[n],col[n],n,n,n) for n in keep])
    def sel(g,q,items,extra=""):
        return Q(q.o.select(**{n:o for n,_,o,*_ in items}),*(f"SELECT {', '.join(f'{it[z]} AS {it[0]}' for it in items)} FROM ({x}) q{extra}" for z,x in ((3,q.k),(4,q.x))),{it[0]:it[1] for it in items},
                 f"{q.text}\n .select({', '.join(f'{it[0]}={it[5]}' for it in items)})")
    def wit(g,q,items):
        return Q(q.o.with_columns(**{n:o for n,_,o,*_ in items}),*(f"SELECT *, {', '.join(f'{it[z]} AS {it[0]}' for it in items)} FROM ({x}) q" for z,x in ((3,q.k),(4,q.x))),{**q.c,**{it[0]:it[1] for it in items}},
                 f"{q.text}\n .with_columns({', '.join(f'{it[0]}={it[5]}' for it in items)})")
    def where(g,q):
        b=g.b(q,2); return Q(q.o.where(b[0]),f"SELECT * FROM ({q.k}) q WHERE {b[1]}",f"SELECT * FROM ({q.x}) q WHERE {b[2]}",q.c,f"{q.text}\n .where({b[3]})")
    def order(g,q,n=2):
        """An order that no two rows share: ends with every plain column."""
        os,ds,ss,ts=[],[],[],[]
        items=[g.any(q,["int","float","dec","bool"])[1:] for _ in range(g.r.randrange(1,n+1))]
        for o,d,s,t in items:
            desc,first=g.r.random()<.4,g.r.random()<.3
            os.append((o.desc if desc else o.asc)(nulls_first=first)); w=f" {'DESC' if desc else 'ASC'} NULLS {'FIRST' if first else 'LAST'}"
            ds.append(d+w); ss.append(s+w); ts.append(t+w)
        for n in q.c:
            if True: os.append(col[n].asc()); w=" ASC NULLS LAST"; ds.append(n+w); ss.append(n+w); ts.append(n)
        return os,", ".join(ds),", ".join(ss),", ".join(ts)
    def window(g,q):
        r=g.r; per=[g.any(q,["int","float","dec","bool","list"])[1:] for _ in range(r.randrange(0,3))]
        pd=", ".join(x[1] for x in per); ps=", ".join(x[2] for x in per); pt=", ".join(x[3] for x in per)
        P=lambda p: f"PARTITION BY {p} " if p else ""
        if r.random()<.5:
            k,o,d,s,t=g.total(q)
            if "DISTINCT" in d or "corr" in d: raise LookupError
            it=(g.new(),k,o.over(*[x[0] for x in per]),f"{d} OVER ({P(pd)})",f"{s} OVER ({P(ps)})",f"{t}.over({pt})")
        else:
            os,ds,ss,ts=g.order(q)
            k1=g.any(q)
            fn=r.choice([("int",row_number(),"row_number()"),("int",rank(),"rank()"),("int",dense_rank(),"dense_rank()"),("int",buckets(3),"ntile(3)"),
                (k1[0],k1[1].previous(),"lag({0})"),(k1[0],k1[1].next(2),"lead({0},2)"),(k1[0],k1[1].first(),"first_value({0})"),(k1[0],k1[1].last(),"last_value({0})")])
            if "last_value" in fn[2] : raise LookupError
            it=(g.new(),fn[0],fn[1].over(*[x[0] for x in per],order_by=os),f"{fn[2].format(k1[2])} OVER ({P(pd)}ORDER BY {ds})",f"{fn[2].format(k1[3])} OVER ({P(ps)}ORDER BY {ss})",f"{fn[2].format(k1[4])}.over({pt}; {ts})")
        return g.wit(q,[it])
    def group(g,q):
        r=g.r; by=[(g.new(),*g.any(q,["int","float","dec","bool","list","int","float","dec"])) for _ in range(r.randrange(0,3))]
        to=[(g.new(),*g.total(q)) for _ in range(r.randrange(1,4))]
        items=by+to
        o=q.o.select(**{it[0]:it[2] for it in items})
        gb=" GROUP BY "+", ".join(str(z+1) for z in range(len(by))) if by else ""
        return Q(o,*(f"SELECT {', '.join(f'{it[z]} AS {it[0]}' for it in items)} FROM ({x}) q{gb}" for z,x in ((3,q.k),(4,q.x))),{it[0]:it[1] for it in items},f"{q.text}\n .select({', '.join(f'{it[0]}={it[5]}' for it in items)})")
    def project(g,q):
        return g.sel(q,[(g.new(),*g.any(q)) for _ in range(2)]+[(g.new(),q.c[n],col[n],n,n,n) for n in g.r.sample(list(q.c),min(3,len(q.c)))])
    def limit(g,q):
        os,ds,ss,ts=g.order(q); n=g.r.choice([1,5,20]); 
        if any(k in("list","afloat","adec") for k in q.c.values()): raise LookupError
        if g.r.random()<.5:
            p=g.any(q,["int","float","dec","bool"])[1:]; c=", ".join(q.c)
            return Q(q.o.order_by(*os).limit(n,per=[p[0]]),*(f"SELECT {c} FROM (SELECT *, row_number() OVER (PARTITION BY {pp} ORDER BY {oo}) rn__ FROM ({x}) q) q WHERE rn__ <= {n}" for pp,oo,x in ((p[1],ds,q.k),(p[2],ss,q.x))),q.c,f"{q.text}\n .order_by({ts}).limit({n},per={p[3]})")
        return Q(q.o.order_by(*os).limit(n),f"SELECT * FROM ({q.k}) q ORDER BY {ds} LIMIT {n}",f"SELECT * FROM ({q.x}) q ORDER BY {ss} LIMIT {n}",q.c,f"{q.text}\n .order_by({ts}).limit({n})")
    def distinct(g,q):
        q=g.sel(q,[(g.new(),*g.any(q)) for _ in range(g.r.randrange(1,3))])
        return Q(q.o.distinct(),f"SELECT DISTINCT * FROM ({q.k}) q",f"SELECT DISTINCT * FROM ({q.x}) q",q.c,q.text+"\n .distinct()")
    def union(g,q):
        o=g.base(); kinds=g.r.sample(["int","float","dec","list","bool"],2); a=[];b=[]
        for k in kinds: n=g.new(); a.append((n,k,*g.e(q,k))); b.append((n,k,*g.e(o,k)))
        a,b=g.sel(q,a),g.sel(o,b)
        return Q(a.o.union(b.o),f"SELECT * FROM ({a.k}) q UNION ALL SELECT * FROM ({b.k}) q",f"SELECT * FROM ({a.x}) q UNION ALL SELECT * FROM ({b.x}) q",a.c,f"{a.text}\n .union({b.text})")
    def join(g,q):
        k=g.r.choice(["int","float","dec","bool","list"]); o=g.base(); a,b=g.new(),g.new()
        q=g.wit(q,[(a,k,*g.e(q,k))]); o=g.sel(o,[(b,k,*g.e(o,k)),(g.new(),"int",col.id,"id","id","id")])
        how=g.r.choice(["inner","left","full","semi","anti","right"]); H={"semi":"SEMI","anti":"ANTI"}.get(how,how.upper())
        c=dict(q.c) if how in("semi","anti") else {**q.c,**o.c}
        return Q(q.o.join(o.o,on=col[a]==col[b],how=how),f"SELECT * FROM ({q.k}) q {H} JOIN ({o.k}) o ON q.{a}=o.{b}",f"SELECT * FROM ({q.x}) q {'LEFT '+H if H in('SEMI','ANTI') else H} JOIN ({o.x}) o ON q.{a}=o.{b}",c,f"{q.text}\n .join({o.text}, {a}=={b}, {how})")
    def explode(g,q):
        l=g.pick(q,"list")
        if not l: raise LookupError
        l=g.r.choice(l); c=[n for n in q.c if n!=l]; n=g.new()
        if not c: raise LookupError
        names=", ".join(c)
        qq=q.o.explode(col[l]) 
        kinds={x:q.c[x] for x in c}; 
        r=Q(qq,f"SELECT {names}, unnest({l}) AS {l} FROM ({q.k}) q",f"SELECT {names}, explode({l}) AS {l} FROM ({q.x}) q",{**kinds,l:"int"},f"{q.text}\n .explode({l})")
        return g.sel(r,[(x,r.c[x],col[x],x,x,x) for x in r.c])
    def failing(g,q):
        k,*x=g.fail(q); n=g.new(); q=g.wit(q,[(n,k,*x)])
        for _ in range(g.r.randrange(0,3)):
            f=g.r.choice([g.explode,g.window,g.where,g.join,g.limit])
            try: q=f(q)
            except LookupError: pass
        return g.where(q)
    def make(g):
        q=g.base()
        for _ in range(g.r.randrange(1,4)):
            f=g.r.choice([g.where,g.window,g.window,g.group,g.group,g.project,g.project,g.limit,g.distinct,g.union,g.join,g.explode,g.failing,g.failing])
            for _ in range(4):
                try: q=f(q); break
                except LookupError: pass
        return q
def plain(v):
    if isinstance(v,float): return "nan" if v!=v else 0.0 if v==0 else v
    if isinstance(v,list): return tuple(map(plain,v))
    return v
def near(a,b):
    if isinstance(a,(float,D)) and isinstance(b,(float,D)) and (isinstance(a,float) or isinstance(b,float)):
        a,b=float(a),float(b); return a==b or abs(a-b)<=1e-9*max(1,abs(a),abs(b))
    return a==b
def key(row): return key1(row),tuple("" if v is None else (repr(float(v)) if isinstance(v,float) else format(v.normalize(),"f") if isinstance(v,D) else str(v)) for v in row)
def key1(row): return tuple((v is None,"" if v is None else (f"{float(v):.7e}" if isinstance(v,(float,D)) else str(v))) for v in row)
def same(a,b,q):
    if isinstance(a,Exception) or isinstance(b,Exception): return isinstance(a,Exception) and isinstance(b,Exception)
    if len(a)!=len(b): return False
    for x,y in zip(sorted(a,key=key),sorted(b,key=key)):
        for u,v,k in zip(x,y,q.c.values()):
            if not near(u,v):
                if k=="adec" and u is not None and v is not None and abs(float(u)-float(v))<=1e-4*max(1,abs(float(u))): continue
                return False
    return True
def told(f):
    try: return [tuple(map(plain,r)) for r in f()]
    except Exception as e: return e
def arrow(t): return list(zip(*[c.to_pylist() for c in t.columns])) if t.num_columns else []
def first(a,b,q):
    if isinstance(a,Exception) or isinstance(b,Exception) or len(a)!=len(b): return ""
    for x,y in zip(sorted(a,key=key),sorted(b,key=key)):
        if not same([x],[y],q): return f"FIRST {x} INSTEAD OF {y}"
def show(x): return f"{type(x).__name__} {str(x).splitlines()[0][:220]}" if isinstance(x,Exception) else f"{len(x)} rows {sorted(x,key=key)[:4]}"
if __name__=="__main__":
    tally=collections.Counter()
    for at in range(N):
        if only is not None and at!=only: continue
        g=G(random.Random(f"{seed}-{at}"))
        try: q=g.make()
        except NabedraError as e: tally["ORM refuses"]+=1; print("ORM",at,str(e)[:200],flush=True); continue
        except LookupError: continue
        mine=told(lambda: arrow(q.o.to_arrow()))
        duck=told(lambda: con.execute(q.k).fetchall())
        spark=told(lambda: [tuple(r) for r in sp.sql(q.x).collect()])
        d,s=same(mine,duck,q),same(mine,spark,q); t=f"duck {'=' if d else 'x'} spark {'=' if s else 'x'}{' (error)' if isinstance(mine,Exception) else ''}"
        tally[t]+=1
        if not(d or s) or (not d and not isinstance(duck,Exception)) or (not s and not isinstance(spark,Exception)): print(f"#{at} {t}\n{q.text}\n   ours  {show(mine)}\n   duck  {show(duck)}\n   spark {show(spark)}\n   {first(mine,duck if not d else spark,q)}",flush=True)
        if only is not None: print(q.k); print(q.x)
    print(dict(tally)); table.drop() if hasattr(table,"drop") else db.table(T).drop()
