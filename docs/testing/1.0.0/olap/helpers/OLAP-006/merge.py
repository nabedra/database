"""Puts the summaries of the jobs of a run together and says what each sentence of the record measured.

    merge.py summary.json... [--out merged.json]
"""
from __future__ import annotations

import argparse
import collections
import itertools
import json
import re
import sys

import data
import queries

# The causes that the failures have been traced to. A rule goes by what the failure says; TRACED names the
# queries that were told apart by hand, by replay, adjudicate.py or running.py. The evidence note has a small
# program for each. A failure that neither has is listed one by one.
TOTAL_DOES_NOT_FIT = r"the result of (sum|avg|stddev|variance|correlation) does not fit its type"
CAUSES = (
    ("nan-literal", lambda f: 'float("nan")' in f["orm"] and any(said in f["why"] for said in (
        "request actor ended", "cluster exchange failed", "is next to a total and is neither"))),
    ("round-keeps-decimal-type", lambda f: ".round(" in f["orm"] and "a decimal has more than" in f["why"]),
    ("list-nullability-refused", lambda f: "Compare columns of one type" in f["why"]
     or "a list, here and" in f["why"]),
    ("documented: a float total beyond a float", lambda f: re.search(TOTAL_DOES_NOT_FIT, f["why"])),
    ("small-int-overflow", lambda f: "does not fit its type" in f["why"]),
    ("to-decimal-other-digits", lambda f: ".to_decimal(" in f["orm"] and f["verdict"] == "wrong_values"),
    ("PySpark's own: its optimizer drops the inner of two changes of case, and without that rule gives ours", lambda f: ".upper()" in f["orm"] and ".lower()" in f["orm"] and f["verdict"] == "wrong_values"),
    ("bytes-to-text", lambda f: "is not a text in UTF-8" in f["why"]),
    ("cluster-25-seconds", lambda f: "read result unavailable" in f["why"]),
    ("documented: a row over 8 MiB", lambda f: ".to_list()" in f["orm"]
     and ("takes more than 8323072 bytes" in f["why"] or "exceeds 8 MiB" in f["why"])),
)
EXACT = "no difference: our float total is the exact one and a reference's is not"
RANKS = "the check's mistake: PySpark numbers rows with 32 bits, fixed by a cast to 64"
TRACED = {
    **dict.fromkeys([(18, 140), (21, 236), (49, 247), (179, 233), (75, 151), (75, 203), (69, 196), (101, 147), (134, 25), (141, 118), (153, 124),
                     (153, 229), (166, 168), (166, 220), (171, 95), (192, 73), (196, 142), (23, 208), (125, 210),
                     (2, 37), (169, 87), (197, 202), (198, 19)], EXACT),
    **dict.fromkeys([(134, 8), (151, 234), (168, 16)], RANKS),
    **dict.fromkeys([(9, 222), (142, 55), (168, 238), (131, 215), (150, 234)], "no difference: an approximate total within the error it asks for"),
    **dict.fromkeys([(61, 42), (81, 211), (107, 42), (141, 81), (188, 153), (25, 98), (45, 99), (66, 12), (99, 243), (111, 186),
                    (150, 16)],
                    "read as documented: inside a list or a record too, empty values sort last"),
    **dict.fromkeys([(10, 153), (189, 17), (189, 59)], "to-float-suffix"),
    **dict.fromkeys([(14, 228), (63, 177), (79, 126)], "round-keeps-decimal-type"),
    (38, 117): "to-decimal-other-digits",
    **dict.fromkeys([(17, 57), (56, 145)], "PySpark's own: its optimizer leaves out work, so a bad value there raises nothing"),
    (195, 115): "error-before-filter",
    (119, 89): "the check's mistake: it cut a literal to float32 where atan2 keeps it a double, as PySpark does",
    (168, 136): "PySpark's own bug: it works a condition out before the types of a union, and shows the value after",
    (142, 174): "constant-correlation",
    (66, 145): "time-without-date",
    (28, 108): "PySpark's own bug: its Parquet filter on NaN drops the rows that have it",
    **dict.fromkeys([(21, 216), (162, 35), (168, 80)], "infinite-percentile"),
    (46, 173): "to-float-suffix",
    **dict.fromkeys([(24, 225), (45, 79), (73, 239), (98, 141), (125, 36), (169, 64)], "to-decimal-other-digits"),
    **dict.fromkeys([(67, 49), (111, 172), (169, 78)], "infinite-percentile"),
    **dict.fromkeys([(106, 240), (150, 195)], "time-without-date"),
    **dict.fromkeys([(71, 82), (127, 218)], "round-keeps-decimal-type"),
    (125, 244): "PySpark's own bug: its Parquet filter on NaN drops the rows that have it",
    (150, 76): "PySpark's own bug: abs and negation of a 38 digit decimal fail in 4.3",
    (60, 85): "read as documented: to_float refuses the suffix of 2f, in capitals too",
    (198, 187): "constant-correlation",
    (125, 192): "unexplained: one first answer of the 3 workers lost its response; 72 repeats on new clusters did not",
    (177, 78): "round-keeps-decimal-type",
    (18, 180): "to-decimal-other-digits",
}


def failures_of(summary):
    """Every failure of a job, with the query that it was seen in."""
    for found in summary["findings"]:
        yield {"dataset": found["dataset"], "query": found["query"], "verdict": found["verdict"],
               "orm": found["whole"], "why": repr(found["first_detail"])}
    for other in summary["unshrunk"]:
        yield {"dataset": other["dataset"], "query": other["query"], "verdict": other["verdict"],
               "orm": other["orm"], "why": other["detail"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("summaries", nargs="+")
    parser.add_argument("--out")
    args = parser.parse_args()
    total = collections.Counter()
    verdicts, ops, types, pairs = (collections.Counter() for _ in range(4))
    sets, varies, causes, others, listed, broken = {}, [], collections.defaultdict(list), [], 0, []
    for path in args.summaries:
        with open(path, encoding="utf-8") as file:
            summary = json.load(file)
        total.update({"jobs": 1, "queries": summary["queries"], "failures": summary["failures"],
                      "seconds": summary["seconds"], "server_starts": summary["server_starts"]})
        verdicts.update(summary["verdicts"])
        ops.update(summary["ops"])
        types.update(summary["types"])
        pairs.update(summary["pairs"])
        varies += summary["varies"]
        broken += summary.get("broken", [])
        for one in summary["datasets"]:
            sets[one["dataset"]] = one
        for failure in failures_of(summary):
            listed += 1
            cause = TRACED.get((failure["dataset"], failure["query"])) or \
                next((name for name, matches in CAUSES if matches(failure)), None)
            (causes[cause] if cause else others).append(failure)
    wanted_pairs = [f"{a}|{b}" for a, b in itertools.combinations(sorted(queries.OPS), 2)]
    coverage = {}
    for name, counted, wanted in (("operators", ops, queries.OPS), ("types", types, queries.TYPES),
                                  ("pairs", pairs, wanted_pairs)):
        least = sorted((counted.get(key, 0), key) for key in wanted)
        coverage[name] = {"of": len(wanted), "least": least[:12], "under_100": sum(n < 100 for n, _ in least),
                          "median": least[len(least) // 2][0]}
    rows = [one["rows"] for one in sets.values()]
    out = {
        **total, "datasets": len(sets), "datasets_missing": sorted(set(range(data.SETS)) - set(sets)),
        "rows": [min(rows), max(rows), sum(rows)], "empty_sets": rows.count(0),
        "verdicts": dict(verdicts), "coverage": coverage, "varies": len(varies), "first_varies": varies[:20],
        "failures_listed": listed, "broken_sets": broken,
        "causes": {name: {"queries": len(found), "first": min(found, key=lambda f: len(f["orm"]))}
                   for name, found in sorted(causes.items())},
        "not_traced": len(others), "not_traced_cases": sorted(others, key=lambda f: len(f["orm"]))[:60],
        "workers_without_work": [n for n, one in sorted(sets.items())
                                 if one["rows"] >= 10_000 and not all(one["worker_cpu_ticks"])],
    }
    if args.out:
        with open(args.out, "w", encoding="utf-8") as file:
            json.dump(out, file, indent=1, default=repr)
    json.dump(out, sys.stdout, indent=1, default=repr)
    print()


if __name__ == "__main__":
    main()
