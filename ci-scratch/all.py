import sys, os, subprocess, json, datetime, decimal, base64, time
sys.path[:0] = ["orm/python/src", "docs/testing/1.0.0/olap/helpers/OLAP-006", "scripts/testing"]
from pathlib import Path
import engines
from nabedra import col
from olap_plans import difference
OUT = Path("/tmp/ci"); (OUT / "gen").mkdir(parents=True, exist_ok=True)
binary = sys.argv[1]
failed = []
def step(name, *command, seconds=5400, out=None):
    began = time.time()
    log = OUT / f"{out or name}.txt"
    with log.open("wb") as sink:
        try: code = subprocess.run(command, stdout=sink, stderr=subprocess.STDOUT, timeout=seconds).returncode
        except subprocess.TimeoutExpired: code = "timeout"
    print(f"## {name}: exit {code}, {time.time() - began:.0f} s", flush=True)
    print("\n".join(log.read_text(errors="replace").splitlines()[-6:])[:1500], flush=True)
    if code: failed.append(name)
py = sys.executable
def types(store, where, db):
    """Every small Parquet file of the repository, read through a running server."""
    bad = 0; seen = 0
    for path in sorted(Path("server/tests/data/parquet").glob("*.parquet")):
        with store.fs.open_output_stream(f"files/types/{path.name}") as sink: sink.write(path.read_bytes())
        q = db.read(f"s3://files/types/{path.name}", format="parquet"); seen += 1
        try: got = q.to_arrow()
        except Exception as e:
            if not path.stem.startswith("refused"): bad += 1; print("WRONG", where, path.name, e)
            else: print(where, path.name, "refused:", str(e)[:200])
            continue
        if path.stem.startswith("refused"): bad += 1; print("WRONG", where, path.name, "was read"); continue
        want = json.loads(path.with_suffix(".json").read_text())
        rows = len(want["values"][0]) if want["values"] else 0
        if got.num_rows != rows: bad += 1; print("WRONG", where, path.name, got.num_rows, rows)
        # Filters on every day and time: what the file says of its smallest and largest value decides what is read.
        for at, (name, kind) in enumerate(want["columns"]):
            k = kind.rstrip("?")
            if k not in ("date", "timestamp", "int32", "int"): continue
            make = {"date": datetime.date.fromisoformat, "timestamp": lambda v: datetime.datetime.fromisoformat(v.replace("Z", "+00:00"))}.get(k, int)
            values = [None if v is None else make(v) for v in want["values"][at]]
            have = got.column(name).to_pylist()
            if have != values: bad += 1; print("WRONG", where, path.name, name, have[:5], values[:5])
            for one in {v for v in values[:12] if v is not None}:
                for sign, op in (("==", lambda a, b: a == b), ("<", lambda a, b: a < b), (">=", lambda a, b: a >= b)):
                    n = q.where(op(col[name], one)).count(); right = sum(v is not None and op(v, one) for v in values)
                    if n != right: bad += 1; print("WRONG", where, path.name, name, sign, one, n, right)
    print(f"types {where}: {seen} files, {bad} wrong", flush=True)
    if bad: failed.append(f"types {where}")
step("functions", py, "scripts/testing/columnar_functions_against_pyspark.py", "server/target/release/examples/functions_compare", "--rows", "5000")
step("operators", py, "scripts/testing/columnar_operators.py", "compare", "--seeds", "200", "--jobs", "4")
step("journey", py, "scripts/testing/realenv/olap_types.py", "journey", "--binary", binary, "--directory", "/tmp/ci/journey", "--rows", "20000")
os.environ["OLAP006_BINARY"] = binary
os.environ["PYTHONPATH"] = "orm/python/src:docs/testing/1.0.0/olap/helpers/OLAP-006"
step("findings006", py, "docs/testing/1.0.0/olap/helpers/OLAP-006/findings.py", seconds=2400)
print((OUT / "findings006.txt").read_text(errors="replace")[:16000], flush=True)
step("findings013", py, "docs/testing/1.0.0/olap/helpers/OLAP-013/findings.py", "--binary", binary, "--typescript", "orm/typescript", seconds=1800)
print((OUT / "findings013.txt").read_text(errors="replace")[:9000], flush=True)
os.environ["PYTHONPATH"] = "orm/python/src"
os.environ["NABEDRA_TOKEN"] = engines.TOKEN
store = engines.Store(); servers = []
try:
    alone = engines.Alone(binary, store, OUT / "alone"); servers.append(alone)
    cluster = engines.Cluster(binary, store, OUT / "cluster"); servers.append(cluster)
    for where, one, n in (("one", alone, 3), ("three", cluster, 2)):
        types(store, where, one.db)
        step(f"vectors-{where}", py, "scripts/testing/olap_plans_against_duckdb.py", "vectors", "--typescript", "--url", one.url)
        step(f"random-{where}", py, "scripts/testing/olap_plans_against_duckdb.py", "random", "--queries", "1500", "--seed", "21", "--url", one.url)
        step(f"fuzz-{where}", py, "ci-scratch/fuzz.py", one.url, "31", "4000")
        for seed in range(n):
            step(f"gen-{where}-{seed}", py, "ci-scratch/gen.py", one.url, str(40 + seed + (10 if where == "three" else 0)), "2500")
finally:
    for one in servers: one.stop()
    store.close()
for log in list((OUT / "alone").glob("*.log")) + list((OUT / "cluster").glob("*.log")):
    for line in log.read_text(errors="replace").splitlines():
        if "panicked" in line or "a query failed" in line: print(log.name, line[:400])
print("FAILED:", failed)
