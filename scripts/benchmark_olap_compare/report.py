"""Render a dashboard benchmark's recorded measurements as Markdown."""

from html import escape
import json

ENGINE_NAMES = {
    "nabedra": "Nabedra OLAP",
    "nabedra-1gib": "Nabedra OLAP (1 GiB task)",
    "spark-local": "PySpark local",
    "spark-s3": "PySpark S3",
    "duckdb-local": "DuckDB local",
    "duckdb-s3": "DuckDB S3",
    "clickhouse-mergetree": "ClickHouse MergeTree",
    "clickhouse-s3": "ClickHouse S3",
    "polars-local": "Polars local",
}
QUERY_NAMES = {
    "point_lookup": "Point lookup",
    "filter_count": "Filter + count",
    "filter_top_n": "Filter + top N",
    "filter_projection": "Filter + projection",
    "grouped_aggregates": "Grouped aggregates",
}
NABEDRA_MAX_ROWS = 100_000
UNCOVERED = "not run"


def cell(value):
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:,.3f}"
    if isinstance(value, (dict, list, tuple)):
        value = json.dumps(value, ensure_ascii=False, sort_keys=True)
    return escape(" ".join(str(value).splitlines()), quote=False).replace("|", "&#124;")


def table(headers, rows):
    return [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
        *("| " + " | ".join(map(cell, row)) + " |" for row in rows),
    ]


def status(record):
    state = record.get("status", UNCOVERED)
    error = record.get("error")
    return f"{state} ({error})" if error else state


def run_label(run):
    return ENGINE_NAMES.get(run["engine"], run["engine"])


def ordered_runs(results):
    order = {engine: index for index, engine in enumerate(ENGINE_NAMES)}
    return sorted(
        results.get("runs", []),
        key=lambda run: (run["rows"], order.get(run["engine"], len(order)), run["engine"]),
    )


def latency_rows(runs):
    for run in runs:
        recorded = run.get("queries") or {}
        if not recorded:
            yield (run_label(run), "All", None, None, None, 0, status(run))
            continue
        queries = dict.fromkeys(QUERY_NAMES | recorded)
        for name in queries:
            result = recorded.get(name) or {}
            yield (
                run_label(run), QUERY_NAMES.get(name, name), result.get("first_ms"),
                result.get("median_ms"), result.get("p95_ms"),
                len(result.get("warm_ms") or []), status(result),
            )


def peak_load(trial):
    return max((sample[1] for sample in trial.get("load_samples", ())), default=None)


def concurrency_rows(runs, threshold):
    for run in runs:
        recorded = run.get("concurrency") or []
        if not recorded:
            yield (run_label(run), None, None, None, None, None, None, None,
                   None, None, None, None, None, None, status(run))
            continue
        for trial in sorted(recorded, key=lambda trial: trial["clients"]):
            peak = peak_load(trial)
            peak_label = (f"{peak:.2f} (above threshold)" if peak is not None and
                          threshold is not None and peak >= threshold else peak)
            trial_status = status(trial)
            if breakdown := trial.get("error_counts"):
                counts = ", ".join(f"{count:,} {name}" for name, count in sorted(breakdown.items()))
                trial_status = f"{trial['status']} ({counts})"
            yield (
                run_label(run), trial["clients"], trial.get("duration_seconds"),
                trial.get("started"), trial.get("completed"), trial.get("errors"),
                trial.get("drained"), trial.get("throughput_qps"), trial.get("p50_ms"),
                trial.get("p95_ms"), trial.get("p99_ms"), trial.get("window_start_load"),
                trial.get("load_after"), peak_label, trial_status,
            )


def query_error_rows(runs):
    for run in runs:
        for trial in run.get("concurrency") or []:
            for name, outcomes in trial.get("by_query", {}).items():
                if errors := outcomes.get("error"):
                    yield (run_label(run), trial["clients"], QUERY_NAMES.get(name, name),
                           outcomes.get("ok", 0), errors, outcomes.get("drained", 0))


def render_report(results, artifact_prefix=""):
    runs = ordered_runs(results)
    threshold = results.get("configuration", {}).get("load_limit_1m_at_start")
    sizes = sorted({r["rows"] for r in runs} | {d["rows"] for d in results.get("datasets", [])})
    revision = results.get("nabedra_sha")
    lines = [
        "# OLAP dashboard benchmark results", "",
        f"Started `{results.get('started_at') or 'unrecorded'}`. "
        f"Finished `{results.get('finished_at') or 'incomplete'}`.", "",
        (f"Nabedra source revision `{revision}`. " if revision else "") +
        f"Run status **{cell(results.get('status', 'unrecorded'))}**.", "",
        f"[Machine-readable results]({artifact_prefix}results.json)", "",
        "## Hardware, versions and configuration", "",
    ]
    for key, title in (("hardware", "Hardware"), ("versions", "Versions"),
                       ("configuration", "Configuration")):
        if details := results.get(key):
            lines.extend([f"### {title}", "", *table(("Field", "Recorded value"), details.items()), ""])

    if results.get("fatal_error"):
        lines.extend([f"Run stopped with {cell(results['fatal_error'])}.", ""])
    lines.extend([
        "## Data preparation and ingestion", "",
        "The shared source has a separate generation and upload cost. Per-path ingest "
        "times cover the boundary named in the table.", "",
    ])
    datasets = sorted(results.get("datasets", []), key=lambda dataset: dataset["rows"])
    lines.extend(table(
        ("Rows", "Parquet bytes", "Files", "Dataset SHA-256", "Generate (s)", "Upload (s)",
         "Generation start load", "Upload start load", "Count matches", "Projection rows",
         "Aggregate groups"),
        ((f"{d['rows']:,}", d.get("parquet_bytes"),
          len(d["files"]) if isinstance(d.get("files"), list) else d.get("files"),
          d.get("sha256"), d.get("generation_seconds"), d.get("upload_seconds"),
          d.get("generation_load_before"), d.get("upload_load_before"),
          d.get("filter_count_rows"), d.get("projection_rows"), d.get("aggregate_groups"))
         for d in datasets),
    ))
    lines.append("")
    lines.extend(table(
        ("Rows", "Path", "Ingest (s)", "Boundary", "Source registration (s)",
         "Run order", "Load before", "Load after", "Status"),
        ((f"{r['rows']:,}", run_label(r), (r.get("ingest") or {}).get("seconds"),
          (r.get("ingest") or {}).get("boundary"), r.get("source_prepare_seconds"),
          r.get("order"), r.get("load_before"),
          r.get("load_after"), status(r)) for r in runs),
    ))

    lines.extend([
        "", "## Measurement boundaries", "",
        "Query latency covers full Python result materialization. First execution "
        "follows setup, with the engine running and system caches left intact.", "",
        "Closed-loop throughput counts correct completions inside the measurement "
        "window. See the attempt, error and drain counts alongside the percentiles. "
        "Start and end load columns give the 1-, 5- and 15-minute system averages. "
        "Peak one-minute load is the largest sampled value during client setup, "
        "the window and drain. It can include benchmark CPU use and other host work.", "",
    ])
    for section, predicate in (
        ("Shared sizes", lambda size: size <= NABEDRA_MAX_ROWS),
        ("Larger sizes", lambda size: size > NABEDRA_MAX_ROWS),
    ):
        matching_sizes = [size for size in sizes if predicate(size)]
        if not matching_sizes:
            continue
        lines.extend(["", f"## {section}", ""])
        if section == "Larger sizes":
            lines.extend(["Nabedra supports at most 100,000 rows and 64 MiB per table.", ""])
        for size in matching_sizes:
            matching_runs = [run for run in runs if run["rows"] == size]
            lines.extend([
                f"### {size:,} rows", "",
                *table(
                    ("Path", "Query", "First (ms)", "Warm median (ms)", "Warm p95 (ms)",
                     "Warm samples", "Status"),
                    latency_rows(matching_runs),
                ), "",
                *table(
                    ("Path", "Clients", "Window (s)", "Started", "Correct in window", "Errors",
                     "Drained", "Correct queries/s", "p50 (ms)", "p95 (ms)", "p99 (ms)",
                     "Window start load", "Load after", "Peak 1-min load", "Status"),
                    concurrency_rows(matching_runs, threshold),
                ), "",
            ])
            if failures := list(query_error_rows(matching_runs)):
                lines.extend([
                    "**Query types with failed attempts**", "",
                    *table(("Path", "Clients", "Query", "Correct in window", "Failed attempts",
                            "Late correct"), failures), "",
                ])
    query_times = any(
        q.get("status") == "ok" and q.get("median_ms") is not None
        for r in runs for q in (r.get("queries") or {}).values()
    )
    throughput = any(
        trial.get("throughput_qps") is not None
        for r in runs for trial in r.get("concurrency") or []
    )
    if throughput:
        lines.extend([f"[Raw concurrency latency samples]({artifact_prefix}latencies.jsonl.gz)", ""])
    if query_times or throughput:
        lines.extend(["## Charts", ""])
        if query_times:
            lines.extend([
                f"![Warm query median and p95 latency by path and row count]({artifact_prefix}latency.png)", "",
            ])
        if throughput:
            lines.extend([
                f"![Correct completed queries per second by client count and row count]({artifact_prefix}throughput.png)",
                "",
            ])
    return "\n".join(lines).rstrip() + "\n"


def write_report(results, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / "report.md"
    path.write_text(render_report(results), encoding="utf-8")
    return path


def render_summary(results, artifact_prefix):
    """Create the first-pass evidence section for the benchmark methodology page."""
    runs = ordered_runs(results)
    scale_runs = [run for run in runs if run["rows"] == NABEDRA_MAX_ROWS]
    lines = [
        "## First-pass results", "",
        f"Nabedra revision `{results.get('nabedra_sha') or 'unrecorded'}`. "
        f"Started `{results.get('started_at') or 'unrecorded'}` and finished "
        f"`{results.get('finished_at') or 'incomplete'}`.", "",
        f"[Full tables at every size]({artifact_prefix}report.md) · "
        f"[Machine-readable results]({artifact_prefix}results.json)", "",
    ]
    details_map = (("hardware", "Hardware"), ("versions", "Versions"))
    for key, title in details_map:
        if details := results.get(key):
            lines.extend([f"### {title}", "", *table(("Field", "Recorded value"), details.items()), ""])
    threshold = results.get("configuration", {}).get("load_limit_1m_at_start")
    noisy_trials = 0
    if threshold is not None:
        noisy_trials = sum(
            peak >= threshold
            for run in runs for trial in (run.get("concurrency") or [])
            if (peak := peak_load(trial)) is not None
        )
    if noisy_trials:
        lines.extend([
            f"{noisy_trials} concurrency trials sampled a global one-minute load of {threshold:g} or higher "
            "during client setup, the measurement window or drain. The full tables show their observed peaks.",
            "",
        ])
    if scale_runs:
        def query_summary(run, name):
            query = (run.get("queries") or {}).get(name, {})
            if query.get("status") == "ok":
                return f"{cell(query.get('median_ms'))} / {cell(query.get('p95_ms'))}"
            return query.get("status", run.get("status") if not run.get("queries") else UNCOVERED)

        def goodput(run, clients):
            trials = {trial["clients"]: trial for trial in run.get("concurrency") or []}
            trial = trials.get(clients, {})
            if trial.get("throughput_qps") is not None:
                value = cell(trial["throughput_qps"])
                if errors := trial.get("errors"):
                    return f"{value} ({errors:,} errors)"
                return value
            return trial.get("status") or (UNCOVERED if run.get("status") == "ok" else status(run))

        lines.extend([
            f"### {NABEDRA_MAX_ROWS:,}-row summary", "",
            "The 100,000-row dataset is the largest size supported by Nabedra. "
            "Cells show the warm median and p95 in milliseconds. The full tables include "
            "first execution, smaller datasets and the 1 million and 10 million row scale tests.", "",
            *table(
                ("Path", *QUERY_NAMES.values()),
                ((run_label(run), *(query_summary(run, name) for name in QUERY_NAMES))
                 for run in scale_runs),
            ), "",
        ])
        if any(run.get("concurrency") for run in scale_runs):
            lines.extend([
                "Concurrent throughput is correct in-window queries per second. "
                "The full tables include error counts and latency percentiles.", "",
                *table(
                    ("Path", "1 client", "8 clients", "32 clients"),
                    ((run_label(run), *(goodput(run, n) for n in (1, 8, 32))) for run in scale_runs),
                ), "",
            ])
    if any(q.get("status") == "ok" and q.get("median_ms") is not None
           for r in runs for q in (r.get("queries") or {}).values()):
        lines.extend([
            f"![Warm query median and p95 latency by path and row count]({artifact_prefix}latency.png)", "",
        ])
    if any(t.get("throughput_qps") is not None for r in runs for t in r.get("concurrency") or []):
        lines.extend([
            f"![Correct queries per second by client count and row count]({artifact_prefix}throughput.png)", "",
        ])
    return "\n".join(lines).rstrip() + "\n"
