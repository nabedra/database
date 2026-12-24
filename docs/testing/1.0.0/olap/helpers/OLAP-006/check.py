"""OLAP-006: the same query gives the same answer as DuckDB and PySpark.

Each set of data is loaded into one server and into a cluster of 3 workers. Each query is asked of the
server with cold caches, again with warm ones, twice of the cluster, of DuckDB and of PySpark. A query
that differs is cut down to a small one. `replay --dataset D --query Q` does that for one again.
"""
from __future__ import annotations

import argparse
import collections
import itertools
import json
import os
import re
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

import compare
import data
import engines
import queries
from shrink import Shrinker

QUERIES = 50_000
SHARDS = 1
LARGE = 200_000           # rows from which a set gets a cluster of its own
SHRINK_ROWS = 20_000      # rows up to which a job cuts its failures down itself
AHEAD = 4                 # queries that an engine may be ahead of the judge
ASKED = 6                 # answers to each query
UNSHRUNK = 3_000          # failures like one that was shrunk, each kept with its query
OURS = ("1-cold", "1-warm", "3-first", "3-again")


def loose_flags(query):
    if query.terminal == "count":
        return [frozenset()]
    return [slot.flags for slot in query.state.slots]


def error_class(message):
    """What kind of error it is, without what names the query."""
    head = message.split(":")[0]
    found = re.search(r"\[([A-Z_0-9.]+)\]", message)
    return found.group(1) if found else head


def expression_of(query, name):
    for step in reversed(query.steps):
        for item, e in getattr(step, "items", None) or ():
            if item == name and e.op != "col":
                return e
    return None


class Judge:
    """Whether the answers to a query are what they have to be."""

    def __init__(self, duck):
        self.duck = duck

    def references(self, query, ours, duck, spark):
        try:
            return self.compare(query, ours, duck, spark)
        except Exception:  # noqa: BLE001 - counted as a failure, with what broke
            return "wrong_check_could_not_judge", {"trace": traceback.format_exc()[-600:]}

    def compare(self, query, ours, duck, spark):
        """(verdict, detail). A verdict that starts with "wrong" is a difference that is not on the list."""
        if spark.error and spark.error.startswith(("SparkDied", "SparkGaveUp")):
            # Not compared with PySpark, which is said in the counts. DuckDB still has to agree.
            missing = "spark_died" if spark.error.startswith("SparkDied") else "spark_too_slow"
            if ours.error or duck.error:
                return missing, None
            flags = loose_flags(query)
            ordered = query.state.ordered and query.terminal != "count"
            differs = compare.difference(compare.shaped(ours, flags), compare.shaped(duck, flags), ordered)
            return missing, None if differs is None else "duck differs too"
        if ours.error:
            if spark.error:
                return "same_error" if duck.error else "error_as_pyspark", None
            if duck.error:
                return "wrong_error_pyspark", {"ours": ours.error, "duck": duck.error}
            return "wrong_error", {"ours": ours.error}
        flags = loose_flags(query)
        ordered = query.state.ordered and query.terminal != "count"
        mine = compare.shaped(ours, flags)
        theirs = {}
        for name, answer in (("duck", duck), ("spark", spark)):
            if not answer.error:
                theirs[name] = compare.difference(mine, compare.shaped(answer, flags), ordered)
        if self.pyspark_decimal_bug(query, mine, duck, spark, theirs):
            return "pyspark_decimal_bug", None
        if spark.error:
            return "wrong_no_error", {"spark": spark.error, "duck": duck.error,
                                      "ours": compare.show_rows(mine)}
        if theirs["spark"] is None:
            if "duck" not in theirs:
                return "pyspark_holds_duck_error", duck.error
            return ("same" if theirs["duck"] is None else "pyspark_holds"), theirs["duck"]
        kind, columns, a, b = theirs["spark"]
        if any(flags) and self.allowed(query, mine, spark):
            return "within_the_rules", None
        names = query.state.names() if query.terminal != "count" else ["count"]
        keys = [at for at, name in enumerate(names) if name in (query.state.key or ())][:2]
        shown = [*keys, *(c for c in columns[:6] if c not in keys)] if columns else None

        def cut(rows):
            return compare.show_rows([tuple(r[i] for i in shown) for r in rows] if shown else rows)

        detail = {"kind": kind, "columns": [names[c] for c in columns], "shown": [names[c] for c in shown or ()],
                  "ours": cut(a), "spark": cut(b),
                  "rows": [len(mine), len(spark.rows), None if duck.error else len(duck.rows)],
                  "duck_agrees": "duck" in theirs and theirs["duck"] is None,
                  "duck_error": duck.error}
        return "wrong_" + kind, detail

    def pyspark_decimal_bug(self, query, mine, duck, spark, theirs):
        """abs() and neg of a decimal of 38 digits fail in PySpark 4.3 itself, and DuckDB answers there."""
        return (data.wide(query.dataset) and {"abs", "neg"} & query.state.ops and theirs.get("duck", 0) is None
                and (bool(spark.error) and "NUMERIC_VALUE_OUT_OF_RANGE" in spark.error
                     or not spark.error and theirs["spark"] is not None))

    def allowed(self, query, mine, spark):
        """A float total is checked against its exact value, and an approximate one against its error."""
        state = query.state
        loose = [at for at, slot in enumerate(state.slots) if slot.flags & {"floatagg", "approx"}]
        if not loose or query.terminal == "count":
            return False
        rest = [at for at in range(len(state.slots)) if at not in loose]
        flags = loose_flags(query)
        theirs = compare.shaped(spark, flags)
        if len(theirs) != len(mine):
            return False
        if compare.difference([tuple(r[i] for i in rest) for r in mine],
                              [tuple(r[i] for i in rest) for r in theirs], state.ordered) is not None:
            return False
        listed = self.duck.run(state.listed_statement())
        if listed.error:
            return False
        lists = [tuple(compare.plain(v) for v in row) for row in listed.rows]
        if len(lists) != len(mine):
            return False

        def key(row):
            return compare.row_order(tuple(compare.loosened(row[i], flags[i]) for i in rest))

        groups = collections.defaultdict(list)
        for row in lists:
            groups[key(row)].append(row)
        references = collections.defaultdict(list)
        for row in theirs:
            references[key(row)].append(row)
        for row in mine:
            candidates = groups.get(key(row), [])
            found = next((at for at, other in enumerate(candidates)
                          if all(self.holds(query, i, row, other, references[key(row)]) for i in loose)), None)
            if found is None:
                return False
            candidates.pop(found)
        return True

    def holds(self, query, at, mine, listed, references):
        state = query.state
        slot = state.slots[at]
        if "approx" in slot.flags:
            e = expression_of(query, slot.name)
            said = e.orm if e is not None else ""
            found = re.search(r"error=([0-9.]+)", said)
            error = float(found.group(1)) if found else 0.0
            part = re.search(r"percentile\(([0-9.]+)", said)
            values = listed[at] if slot.name in state.floats else None
            return any(compare.near(mine[at], other[at], values, float(part.group(1)) if part else 0.5, error)
                       for other in references)
        return compare.exactly(state.floats[slot.name], listed[at], mine[at])


def invariance(query, answers):
    """Sentence (3): the server and the cluster, cold and warm, give equal rows."""
    first = answers[OURS[0]]
    flags = loose_flags(query)
    ordered = query.state.ordered and query.terminal != "count"
    found = {}
    for name in OURS[1:]:
        other = answers[name]
        if first.error or other.error:
            if bool(first.error) != bool(other.error):
                found[name] = ("error", first.error or other.error)
            continue
        a, b = compare.shaped(first, flags), compare.shaped(other, flags)
        strict = compare.difference(a, b, ordered, loose=False)
        if strict:
            loose = compare.difference(a, b, ordered)
            found[name] = ("rows" if loose else "last_places", compare.show_rows(strict[2]) + " / " +
                           compare.show_rows(strict[3]))
    return found


def free_memory():
    with open("/proc/meminfo") as file:
        return next(int(line.split()[1]) // 1024 for line in file if line.startswith("MemAvailable"))


class Run:
    def __init__(self, args):
        self.args = args
        self.out = Path(args.out).resolve()
        self.out.mkdir(parents=True, exist_ok=True)
        self.work = Path(tempfile.mkdtemp(prefix="t06-"))
        self.binary = Path(os.environ["OLAP006_BINARY"]).resolve()
        self.shard = args.shard
        self.store = engines.Store()
        try:
            self.spark = engines.Spark(self.work)
            self.alone = engines.Alone(self.binary, self.store, self.work / "alone")
            self.cluster = engines.Cluster(self.binary, self.store, self.work / "cluster",
                                           engines.CLUSTER_SIZES[self.shard[0] % 3])
        except BaseException:
            self.store.close()
            raise
        self.verdicts = collections.Counter()
        self.ops, self.types, self.pairs = collections.Counter(), collections.Counter(), collections.Counter()
        self.failures, self.found, self.unshrunk, self.varies = 0, [], [], []
        self.notes = collections.defaultdict(list)
        self.datasets = []
        self.broken = []
        self.asked = 0
        self.spent = collections.Counter()
        self.shrunk = 0
        self.began = time.time()

    def prepare(self, number):
        began = time.time()
        dataset = engines.Dataset(number, self.store, self.work)
        rng_size = engines.SIZES[number % len(engines.SIZES)]
        self.alone.partition_size = rng_size
        self.alone.restart()
        # A worker keeps the memory of a large load, so it gets new processes before the next one.
        if not self.cluster.alive() or dataset.size > LARGE:
            self.cluster.stop()
            self.cluster = engines.Cluster(self.binary, self.store, self.work / f"cluster-{number}",
                                           self.cluster.partition_size)
        names = {"cluster": dataset.load(self.cluster.db), "alone": dataset.load(self.alone.db)}
        self.alone.restart()
        duck = engines.Duck(dataset)
        self.spark.register(dataset)
        self.spent["prepare"] += time.time() - began
        return dataset, names, duck

    def answer(self, batch, names, duck, handle):
        """Every query of a set, asked of everyone at the same time. handle gets the answers of one query
        as soon as all are there, and they are dropped after it: all of a set together don't fit in memory.
        """
        answers = [dict() for _ in batch]
        errors, judged, turn = [], [0], threading.Condition()

        def server(query):
            self.alone.restart()
            return {"1-cold": engines.ask(self.alone.db, names["alone"], query),
                    "1-warm": engines.ask(self.alone.db, names["alone"], query)}

        def cluster(query):
            return {"3-first": engines.ask(self.cluster.db, names["cluster"], query),
                    "3-again": engines.ask(self.cluster.db, names["cluster"], query)}

        def quack(query):
            return {"duck": duck.run(query.state.statement(1), query.terminal)}

        def spark(query):
            return {"spark": self.spark.run(query.state.statement(2), query.terminal)}

        def timed(work):
            def go():
                try:
                    for at, query in enumerate(batch):
                        with turn:
                            turn.wait_for(lambda: at < judged[0] + AHEAD or errors)
                        if errors:
                            return
                        began = time.time()
                        got = work(query)
                        self.spent[work.__name__] += time.time() - began
                        with turn:
                            answers[at].update(got)
                            turn.notify_all()
                except BaseException:  # noqa: BLE001 - told to the thread that waits
                    with turn:
                        errors.append(traceback.format_exc())
                        turn.notify_all()
            return threading.Thread(target=go)

        threads = [timed(work) for work in (server, cluster, quack, spark)]
        for thread in threads:
            thread.start()
        told = time.time()
        try:
            for at, query in enumerate(batch):
                with turn:
                    while not turn.wait_for(lambda: len(answers[at]) == ASKED or errors, timeout=30):
                        print(f"  at query {at}, {free_memory()} MB of memory free", flush=True)
                        told = time.time()
                if errors:
                    break
                handle(query, answers[at])
                answers[at] = None
                if time.time() - told > 60:
                    print(f"  at query {at}, {free_memory()} MB of memory free", flush=True)
                    told = time.time()
                with turn:
                    judged[0] = at + 1
                    turn.notify_all()
        except BaseException:
            with turn:
                errors.append(traceback.format_exc())
                turn.notify_all()
            raise
        finally:
            for thread in threads:
                thread.join()
        if errors:
            raise RuntimeError("\n".join(errors))

    def one_set(self, number, count):
        dataset, names, duck = self.prepare(number)
        maker = queries.Maker(data.SEED, number, dataset.size)
        batch = [maker.query(at) for at in range(count)]
        ticks = [engines.cpu_ticks(pid) for pid in self.cluster.pids()]
        judge = Judge(duck.beside())
        wrong = []

        def handle(query, got):
            began = time.time()
            self.asked += 1
            state = query.state
            differs = invariance(query, got)
            if differs:
                kinds = sorted({kind for kind, _ in differs.values()})
                self.verdicts["varies_" + "+".join(kinds)] += 1
                if len(self.varies) < 60:
                    self.varies.append({"dataset": number, "query": query.number, "orm": query.orm,
                                        "differs": differs})
            verdict, detail = judge.references(query, got["1-cold"], got["duck"], got["spark"])
            if verdict.startswith("wrong"):
                # The other three answers may be right where the cold one isn't.
                wrong.append((query, verdict, detail))
                print(f"  failed: set {number} query {query.number} {verdict}", flush=True)
            elif differs:
                for name, (kind, _) in differs.items():
                    other, said = judge.references(query, got[name], got["duck"], got["spark"])
                    if other.startswith("wrong"):
                        wrong.append((query, other, said))
                        break
            self.verdicts[verdict] += 1
            if not got["1-cold"].error and not got["spark"].error:
                self.ops.update(state.ops)
                self.types.update(state.types)
                self.pairs.update(f"{a}|{b}" for a, b in itertools.combinations(sorted(state.ops), 2))
            if verdict in ("same_error", "error_as_pyspark", "pyspark_holds", "pyspark_holds_duck_error") \
                    and len(self.notes[verdict]) < 25:
                self.notes[verdict].append({"dataset": number, "query": query.number, "orm": query.orm,
                                            "detail": repr(detail)[:900], "ours": str(got["1-cold"].error)[:300],
                                            "duck": str(got["duck"].error)[:300],
                                            "spark": str(got["spark"].error)[:300]})
            self.spent["judge"] += time.time() - began

        self.answer(batch, names, duck, handle)
        worked = [engines.cpu_ticks(pid) - before for pid, before in zip(self.cluster.pids(), ticks)] \
            if self.cluster.alive() else []
        began = time.time()
        self.failures += len(wrong)
        self.cut_down(number, dataset, names, duck, wrong)
        self.spent["shrink"] += time.time() - began
        self.datasets.append({"dataset": number, "rows": dataset.size, "queries": count, "wrong": len(wrong),
                              "alone_partition": self.alone.partition_size, "worker_cpu_ticks": worked,
                              "loads_over_25s": dataset.slow_loads})
        duck.close()
        dataset.drop_local()
        print(f"set {number}: {dataset.size} rows, {count} queries, {len(wrong)} wrong, workers {worked}, "
              f"{ {k: round(v) for k, v in self.spent.items()} }", flush=True)

    def cut_down(self, number, dataset, names, duck, wrong):
        """Shrinks the failures that aren't like one that was shrunk before."""
        for query, verdict, detail in wrong:
            ops = set(query.state.ops)
            like = next((f for f in self.found if f["verdict"] == verdict and set(f["ops"]) <= ops), None)
            if like is not None:
                like["others"] += 1
                if len(self.unshrunk) < UNSHRUNK:
                    self.unshrunk.append({"dataset": number, "query": query.number, "verdict": verdict,
                                          "like": like["id"], "ops": sorted(ops), "orm": query.orm,
                                          "detail": repr(detail)[:400]})
                continue
            if self.shrunk >= self.args.shrink or (dataset.size > SHRINK_ROWS and self.args.mode != "replay"):
                if len(self.unshrunk) < UNSHRUNK:
                    self.unshrunk.append({"dataset": number, "query": query.number, "verdict": verdict,
                                          "ops": sorted(ops), "orm": query.orm, "detail": repr(detail)[:400]})
                continue
            self.shrunk += 1
            shrinker = Shrinker(self, dataset, names, duck)
            try:
                case = shrinker.shrink(query, verdict)
            except Exception:  # noqa: BLE001 - a case that can't be cut is reported as it is
                case = {"orm": query.orm, "detail": detail, "shrink_failed": traceback.format_exc()[-1500:]}
            case.update(id=f"{self.shard[0]}-{len(self.found)}", verdict=verdict, dataset=number, query=query.number,
                        others=0, whole=query.orm, first_detail=detail)
            case.setdefault("ops", sorted(ops))
            self.found.append(case)
            print(f"  {verdict} at set {number} query {query.number}: {case.get('orm')}", flush=True)
            self.spark.register(dataset)

    def summary(self):
        return {"request": self.args.request, "shard": list(self.shard), "queries": self.asked,
                "failures": self.failures, "verdicts": dict(self.verdicts), "ops": dict(self.ops),
                "types": dict(self.types), "pairs": dict(self.pairs), "findings": self.found,
                "unshrunk": self.unshrunk, "varies": self.varies, "notes": dict(self.notes),
                "datasets": self.datasets, "broken": self.broken, "seconds": round(time.time() - self.began),
                "spent": {k: round(v) for k, v in self.spent.items()}, "server_starts": self.alone.starts}

    def save(self):
        (self.out / "summary.json").write_text(json.dumps(self.summary(), default=repr))

    def close(self):
        for thing in (self.alone.stop, self.cluster.stop, self.spark.close, self.store.close):
            try:
                thing()
            except Exception:  # noqa: BLE001
                traceback.print_exc()


def shards_of(count, sets):
    """Which sets each job does, so that the jobs take about as long as each other."""
    load = [0.0] * count
    given = [[] for _ in range(count)]
    for number in sorted(sets, key=lambda n: (-data.size_of(n), n)):
        at = load.index(min(load))
        given[at].append(number)
        load[at] += 1 + data.size_of(number) / 40_000
    return [sorted(numbers) for numbers in given]


def chosen_sets(args):
    if args.datasets:
        return [int(n) for n in args.datasets.split(",")]
    if "control" in args.request:
        # Sets whose tables have several files.
        sizes = {n: data.size_of(n) for n in range(data.SETS)}
        return [n for n in sizes if 2_000 <= sizes[n] <= 60_000][:8]
    return shards_of(args.shard[1], range(data.SETS))[args.shard[0]]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", nargs="?", default="run", choices=["run", "replay"])
    parser.add_argument("--out", default="evidence/olap-006")
    parser.add_argument("--request", default="")
    parser.add_argument("--datasets", default="")
    parser.add_argument("--per-set", type=int, default=QUERIES // data.SETS)
    parser.add_argument("--shrink", type=int, default=10)
    parser.add_argument("--dataset", type=int)
    parser.add_argument("--query", type=int)
    args = parser.parse_args()
    found = re.search(r"-(\d+)of(\d+)", args.request)
    args.shard = (int(found.group(1)), int(found.group(2))) if found else (0, SHARDS)
    if "control" in args.request:
        args.per_set, args.shrink = 100, 3
    pilot = re.search(r"-pilot(\d+)", args.request)
    if pilot:
        args.per_set = int(pilot.group(1))
    started = time.time()
    run = Run(args)
    try:
        if args.mode == "replay":
            dataset, names, duck = run.prepare(args.dataset)
            maker = queries.Maker(data.SEED, args.dataset, dataset.size)
            query = [maker.query(at) for at in range(args.query + 1)][-1]
            got = {}
            run.answer([query], names, duck, lambda _, answers: got.update(answers))
            print(query.orm)
            for name, answer in got.items():
                print(f"{name}: {answer.error or compare.show_rows(compare.shaped(answer, loose_flags(query)))}")
            verdict, detail = Judge(duck).references(query, got["1-cold"], got["duck"], got["spark"])
            print(verdict, detail)
            if verdict.startswith("wrong"):
                run.asked, run.failures = 1, 1
                run.cut_down(args.dataset, dataset, names, duck, [(query, verdict, detail)])
                print(json.dumps(run.found, indent=1, default=repr))
            else:
                run.asked = 1
        else:
            for number in chosen_sets(args):
                try:
                    run.one_set(number, args.per_set)
                except Exception:  # noqa: BLE001 - the other sets of the job are still worth their run
                    traceback.print_exc()
                    run.broken.append({"dataset": number, "trace": traceback.format_exc()[-2000:]})
                run.save()
    finally:
        run.save()
        run.close()
    print(f"Ran {run.asked} tests in {time.time() - started:.1f}s")
    if run.failures or run.broken:
        print(f"FAILED (failures={min(run.failures, run.asked) + len(run.broken)})")
        sys.exit(1)
    print("OK")


if __name__ == "__main__":
    main()
