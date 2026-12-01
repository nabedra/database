#!/usr/bin/env python3
"""Plot recorded OLAP dashboard benchmark latencies and throughput as PNGs."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from benchmark_olap_compare.report import ENGINE_NAMES, QUERY_NAMES, ordered_runs

STYLES = {
    "nabedra": ("#161d27", "D", "-"),
    "nabedra-1gib": ("#161d27", "P", "--"),
    "spark-local": ("#a64527", "o", "-"),
    "spark-s3": ("#a64527", "s", "--"),
    "duckdb-local": ("#936300", "o", "-"),
    "duckdb-s3": ("#936300", "s", "--"),
    "clickhouse-mergetree": ("#16617c", "o", "-"),
    "clickhouse-s3": ("#16617c", "s", "--"),
    "polars-local": ("#416938", "^", "-"),
}
QUERY_TICKS = {
    "point_lookup": "Point\nlookup",
    "filter_count": "Filter\n+ count",
    "filter_top_n": "Filter\n+ top N",
    "filter_projection": "Filter\n+ projection",
    "grouped_aggregates": "Grouped\naggregates",
}


def facet_layout(plt, sizes, title, subtitle):
    columns = 2 if len(sizes) > 1 else 1
    rows = (len(sizes) + columns - 1) // columns
    figure, axes = plt.subplots(
        rows, columns, figsize=(6.8 * columns, 3.3 * rows + 1.3),
        squeeze=False, layout="constrained", sharey=True,
    )
    figure.get_layout_engine().set(w_pad=0.08, h_pad=0.09, wspace=0.06, hspace=0.08)
    figure.suptitle(f"{title}\n{subtitle}", fontsize=15, color="#161d27")
    panels = list(axes.flat)
    for ax, size in zip(panels, sizes):
        ax.set_title(f"{size:,} rows", loc="left", fontsize=11, fontweight="bold")
        ax.grid(axis="y", which="major", color="#e3e7ed")
        ax.set_axisbelow(True)
        ax.spines[["top", "right"]].set_visible(False)
        ax.spines[["left", "bottom"]].set_color("#adb7c3")
        ax.tick_params(labelsize=9, colors="#293847")
    for ax in panels[len(sizes):]:
        ax.set_axis_off()
    return figure, panels[:len(sizes)]


def legend(figure, engines, *, connect):
    from matplotlib.lines import Line2D

    handles = [
        Line2D([], [], color=color, marker=marker, linestyle=line if connect else "none", markersize=5,
               label=ENGINE_NAMES.get(engine, engine))
        for engine in engines
        for color, marker, line in [STYLES.get(engine, ("#666666", "x", "-"))]
    ]
    figure.legend(handles=handles, loc="outside lower center", ncols=min(4, len(handles)),
                  fontsize=9, frameon=False)


def latency_chart(plt, runs, path):
    records = [
        (run["rows"], run["engine"], name, query["median_ms"], query.get("p95_ms"))
        for run in runs for name, query in (run.get("queries") or {}).items()
        if query.get("status") == "ok" and query.get("median_ms") is not None
    ]
    if not records:
        return None
    sizes = sorted({record[0] for record in records})
    engines = list(dict.fromkeys(record[1] for record in records))
    present_queries = set(record[2] for record in records)
    names = dict.fromkeys(name for name in QUERY_NAMES if name in present_queries)
    names.update(dict.fromkeys(record[2] for record in records))
    plot_name = {name: index for index, name in enumerate(names)}
    spacing = 0.70 / len(engines)
    offsets = {engine: (index - (len(engines) - 1) / 2) * spacing
               for index, engine in enumerate(engines)}
    figure, axes = facet_layout(
        plt, sizes, "Warm dashboard query latency",
        "Median and upper whisker to p95, through Python result materialization",
    )
    minimum = min(median for _, _, _, median, _ in records)
    maximum = max(max(median, p95 or 0) for _, _, _, median, p95 in records)
    logarithmic = minimum > 0
    for ax, size in zip(axes, sizes):
        for rows, engine, name, median, p95 in records:
            if rows != size:
                continue
            color, marker, _ = STYLES.get(engine, ("#666666", "x", "-"))
            x = plot_name[name] + offsets[engine]
            upper = max(0, p95 - median) if p95 is not None else 0
            ax.errorbar(x, median, yerr=[[0], [upper]], fmt=marker,
                        color=color, markersize=4, capsize=2, elinewidth=1.2)
        ax.set_xticks(list(plot_name.values()), [QUERY_TICKS.get(name, name) for name in names])
        ax.set_xlim(-0.5, len(names) - 0.5)
    if logarithmic:
        axes[0].set_yscale("log")
        axes[0].set_ylim(minimum / 1.4, maximum * 1.4)
    else:
        axes[0].set_ylim(0, max(1, maximum * 1.1))
    figure.supylabel("Latency (ms, log scale)" if logarithmic else "Latency (ms)")
    legend(figure, engines, connect=False)
    figure.savefig(path, dpi=145)
    plt.close(figure)
    return path


def throughput_chart(plt, runs, path):
    repeats = defaultdict(list)
    for run in runs:
        for trial in run.get("concurrency") or []:
            if trial.get("throughput_qps") is not None:
                key = (run["rows"], run["engine"], trial["clients"])
                repeats[key].append(trial["throughput_qps"])
    records = {key: median(values) for key, values in repeats.items()}
    if not records:
        return None
    sizes = sorted({size for size, _, _ in records})
    engines = list(dict.fromkeys(engine for _, engine, _ in records))
    client_counts = sorted({count for _, _, count in records})
    client_slots = list(range(len(client_counts)))
    figure, axes = facet_layout(
        plt, sizes, "Dashboard throughput versus concurrency",
        "Correct completions per second, median across repeats when available",
    )
    maximum = max(records.values())
    use_symlog = maximum >= 100
    for ax, size in zip(axes, sizes):
        for engine in engines:
            values = [records.get((size, engine, count), float("nan")) for count in client_counts]
            color, marker, line = STYLES.get(engine, ("#666666", "x", "-"))
            ax.plot(client_slots, values, marker=marker, color=color, linestyle=line,
                    markersize=5, clip_on=False)
        ax.set_xticks(client_slots, [str(count) for count in client_counts])
        ax.set_xlabel("Concurrent dashboard clients")
        ax.set_xlim(-0.12, client_slots[-1] + 0.12)
        if use_symlog:
            ax.set_yscale("symlog", linthresh=1)
        ax.set_ylim(0, max(1, maximum * 1.4))
    figure.supylabel("Correct queries/s (log scale above 1)" if use_symlog else "Correct queries/s")
    legend(figure, engines, connect=True)
    figure.savefig(path, dpi=145)
    plt.close(figure)
    return path


def plot_results(results, output_dir):
    import matplotlib

    matplotlib.use("Agg")
    from matplotlib import pyplot as plt

    output_dir.mkdir(parents=True, exist_ok=True)
    runs = ordered_runs(results)
    paths = [latency_chart(plt, runs, output_dir / "latency.png"),
             throughput_chart(plt, runs, output_dir / "throughput.png")]
    return [path for path in paths if path is not None]


def combine_results(inputs):
    first, *others = inputs
    settings = ("seed", "cpus", "mix", "warm_runs", "concurrent_clients",
                "concurrency_seconds", "projection_rows")
    runs = []
    seen = set()
    datasets = {}
    for data in (first, *others):
        if any(data["configuration"].get(key) != first["configuration"].get(key) for key in settings):
            raise ValueError("chart inputs use different workload settings")
        for dataset in data["datasets"]:
            rows, digest = dataset["rows"], dataset["sha256"]
            if datasets.setdefault(rows, digest) != digest:
                raise ValueError(f"chart inputs use different fixtures at {rows:,} rows")
        for run in data["runs"]:
            key = (run["engine"], run["rows"])
            if key in seen:
                raise ValueError(f"chart inputs repeat engine and size: {key}")
            seen.add(key)
            runs.append(run)
    return {**first, "runs": runs}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--also", action="append", type=Path, default=[],
                        help="include a result file from the same workload with other engine/size pairs")
    parser.add_argument("--output-dir", type=Path, help="defaults to the JSON file's directory")
    args = parser.parse_args()
    inputs = [json.loads(path.read_text(encoding="utf-8")) for path in (args.results, *args.also)]
    results = combine_results(inputs) if args.also else inputs[0]
    for path in plot_results(results, args.output_dir or args.results.parent):
        print(path)


if __name__ == "__main__":
    main()
