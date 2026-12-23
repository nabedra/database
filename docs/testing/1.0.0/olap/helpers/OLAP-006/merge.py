"""Puts the summaries of the jobs of a run together and says what each sentence of the record measured.

    merge.py summary.json... [--out merged.json]
"""
from __future__ import annotations

import argparse
import collections
import itertools
import json
import sys

import data
import queries

# The causes that the failures have been traced to, told apart by what the failure says. Each has a small
# program in the evidence note. A failure that none of these matches is listed one by one.
CAUSES = (
    ("over-nan-panic", lambda f: ('float("nan")' in f["orm"] and "over" in f["orm"])
     and any(said in f["why"] for said in ("request actor ended", "cluster exchange failed"))),
    ("round-decimal-digits", lambda f: ".round(" in f["orm"] and "a decimal has more than" in f["why"]),
    ("list-nullability-refused", lambda f: "is a list and the calculation on" in f["why"]),
    ("small-int-overflow", lambda f: "does not fit its type" in f["why"]),
    ("to-decimal-other-digits", lambda f: ".to_decimal(" in f["orm"] and f["verdict"] == "wrong_values"),
    ("lower-of-upper", lambda f: ".upper()" in f["orm"] and ".lower()" in f["orm"] and f["verdict"] == "wrong_values"),
)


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
            cause = next((name for name, matches in CAUSES if matches(failure)), None)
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
