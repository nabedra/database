import sys,random,copy,collections,json,time,traceback
sys.path[:0]=["scripts/testing"]
import olap_plans_against_duckdb as O
from nabedra.errors import NabedraError
url,seed,n=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]); r=random.Random(seed)
peer=O.Peer(url,"d"*43); pq=O.plan_queries
rows={pq.Order:O.order_rows(r,60),pq.Customer:[{"id":f"c{a}","name":f"n{a%50}","country":r.choice(["ES","PT"])} for a in range(20,50)],
 pq.Visit:O.visit_rows(r,40,True),pq.Reading:[{"id":a,"place":a,"level":a,"heat":a/8,"near":[a%5],"marks":[None,a%7]} for a in range(30)]}
for m,some in rows.items(): peer.make(m,some)
plans=[]
for name,make in O.plan_vectors.functions(pq):
    if name.startswith(("oltp","read_","join_files")): continue
    plans.append((name,json.loads(json.dumps(make(peer.db)._plan(),default=str))))
from olap_plans import difference
import base64,datetime,decimal
def conv(v,k):
    k=k.rstrip("?")
    if v is None: return None
    if k.startswith("decimal"): return decimal.Decimal(v)
    if k.startswith("float"): return float(v)
    if k=="date": return datetime.date.fromisoformat(v)
    if k=="timestamp": return datetime.datetime.fromisoformat(v.replace("Z","+00:00"))
    if k=="bytes": return base64.b64decode(v)
    if k.startswith("list("): return [conv(x,k[5:-1]) for x in v]
    return v
CON=[["float","NaN"],["float","Infinity"],["float","-Infinity"],["float",0.5],["int","1"],["int","0"],["int","-9223372036854775808"],["int","9223372036854775807"],["decimal","1.50"],["decimal","0"],["decimal","9"*38],["text",""],["text","a"],["bool",True],["bool",False],["date","2026-12-22"],["timestamp","2026-12-22T10:00:00.000000Z"],
 ["bytes","AA=="]]+[["null",t] for t in("int","text","float","bool","decimal(38,38)","decimal(9,2)","list(int?)","date","int8","float32","record{a: int}")]
FN=json.load(open("orm/contract/olap/functions.json")); names=[k for k in json.dumps(FN).split('"') if k.isidentifier()]
def exprs(node,out):
    if isinstance(node,list):
        if node and isinstance(node[0],str) and node[0] not in("asc","desc") and len(node)>=1 and (len(node)==1 or not(len(node)==2 and isinstance(node[1],list) and node[0] not in names and node[0] not in("col",))): out.append(node)
        for x in node: exprs(x,out)
    elif isinstance(node,dict):
        for k,x in node.items():
            if k in("from",): continue
            exprs(x,out)
def mutate(p):
    p=copy.deepcopy(p)
    for _ in range(r.randrange(1,4)):
        w=r.random(); st=p["steps"]
        if w<.12 and st: st.insert(r.randrange(len(st)+1),copy.deepcopy(r.choice(st))); continue
        if w<.17 and len(st)>1: st.pop(r.randrange(len(st))); continue
        if w<.22: st.append(r.choice([{"do":"distinct"},{"do":"limit","rows":r.choice([0,1,2**62]),"skip":r.choice([0,3,2**62])},{"do":"limit","rows":2,"per":[copy.deepcopy(r.choice(CON))]},{"do":"sort","by":[["asc",copy.deepcopy(r.choice(CON))]]},{"do":"where","all":[["bool",r.random()<.5]]},{"do":"where","all":[["null","bool"]]},
              {"do":"select","columns":[["x",copy.deepcopy(r.choice(CON))]]},{"do":"select","columns":[["x",["over",["sum",["float","NaN"]],{}]],["y",["over",["row_number"],{"order":[["asc",copy.deepcopy(r.choice(CON))]],"per":[copy.deepcopy(r.choice(CON))]}]]]},{"do":"select","columns":[["x",copy.deepcopy(r.choice(CON))],["y",["percentile",["float","Infinity"],0.5]],["z",["correlation",["int","1"],["float",0.5]]]]}])); continue
        found=[]; exprs(st,found)
        if not found: continue
        a=r.choice(found); c=r.random()
        if c<.65: new=copy.deepcopy(r.choice(CON))
        elif c<.85: new=copy.deepcopy(r.choice(found))
        elif c<.95: new=[r.choice(names),copy.deepcopy(a)]
        else: new=[r.choice(names),copy.deepcopy(a),copy.deepcopy(r.choice(CON))]
        a[:]=new
    return p
t=collections.Counter()
for k in range(n):
    name,p=r.choice(plans); q=mutate(p); op=r.choice(["query.collect","query.collect","query.collect","query.count","query.explain"])
    try:
        got=peer.db._send(op,{"plan":q},lambda d:d); t["ok"]+=1
        if op=="query.collect" and got["next"] is None:
            kinds=[c[1] for c in got["columns"]]; mine=list(zip(*[[conv(v,k) for v in vs] for vs,k in zip(got["values"],kinds)])) if kinds else []
            try: right=peer.right(q)
            except NotImplementedError: t["no sql"]+=1; continue
            except KeyError: t["no sql"]+=1; continue
            except O.duckdb.Error as e: t["duck refuses"]+=1; print(k,name,"DUCK",str(e)[:200].replace("\n"," "),json.dumps(q["steps"])[:600]) if len(sys.argv)>4 else None; continue
            except Exception as e: t["sql?"]+=1; continue
            d=difference(mine,right,[x.rstrip("?") for x in kinds])
            t["equal" if not d else "differs"]+=1
            if d: print(k,name,"DIFFERS",d[:500],json.dumps(q["steps"])[:1200],flush=True)
    except NabedraError as e:
        c=type(e).__name__; t[c]+=1
        if c not in("ValidationError","QueryError","LimitExceededError") or "internal" in str(e).lower() or "panic" in str(e): print(k,name,c,str(e)[:300],json.dumps(q["steps"])[:1500],flush=True)
    except Exception as e: print(k,name,"!!",type(e),str(e)[:300]); t["!!"]+=1
print(dict(t))
for m in rows: peer.drop(m)
