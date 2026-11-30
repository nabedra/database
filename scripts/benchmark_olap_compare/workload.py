"""The common dashboard schema, Parquet fixture, SQL, and result oracle."""

from dataclasses import dataclass
import hashlib
import math
from pathlib import Path
import time


SIZES = (10_000, 50_000, 100_000, 1_000_000, 10_000_000)
SEED = 20261130
FILE_ROWS = 250_000
ROW_GROUP_ROWS = 25_000
PROJECTION_ROWS = 1_000
COLUMNS = (
    "id", "event_ts", "user_id", "country", "device", "status", "amount",
    "quantity", "channel", "campaign", "projection_bucket",
)
INT_COLUMNS = {"id", "event_ts", "user_id", "quantity", "projection_bucket"}
COUNTRIES = ("US", "GB", "DE", "FR", "ES", "CA", "AU", "JP")
DEVICES = ("desktop", "mobile", "tablet")
STATUSES = ("paid", "open", "failed", "refund")
CHANNELS = ("direct", "organic", "email", "partner", "paid_search")
CAMPAIGNS = tuple(f"campaign_{number:03d}" for number in range(123))

A_QUERIES = ("point_lookup", "filter_count", "filter_top_n", "filter_projection")
B_QUERIES = ("grouped_aggregates",)
RESULT_COLUMNS = {
    "point_lookup": COLUMNS,
    "filter_count": ("order_count",),
    "filter_top_n": ("id", "amount", "country", "device"),
    "filter_projection": ("id", "user_id", "device", "amount"),
    "grouped_aggregates": (
        "country", "device", "order_count", "total_amount", "avg_amount",
        "min_quantity", "max_quantity",
    ),
}
SQL = {
    "point_lookup": f"SELECT {', '.join(COLUMNS)} FROM {{source}} WHERE id = {{key}}",
    "filter_count": "SELECT COUNT(*) AS order_count FROM {source} "
                    "WHERE country = 'US' AND status = 'paid'",
    "filter_top_n": "SELECT id, amount, country, device FROM {source} WHERE country = 'US' "
                    "ORDER BY id DESC LIMIT 20",
    "filter_projection": "SELECT id, user_id, device, amount FROM {source} WHERE projection_bucket = 0",
    "grouped_aggregates": "SELECT country, device, COUNT(*) AS order_count, "
                          "SUM(amount) AS total_amount, AVG(amount) AS avg_amount, "
                          "MIN(quantity) AS min_quantity, MAX(quantity) AS max_quantity "
                          "FROM {source} WHERE status = 'paid' GROUP BY country, device",
}


def query_sql(query_name, source_sql, key):
    return SQL[query_name].format(source=source_sql, key=int(key))


@dataclass(frozen=True)
class Dataset:
    rows: int
    directory: Path
    paths: tuple[Path, ...]
    s3_prefix: str
    s3_url: str
    object_http_url: str


def _numbers(ids, rows, seed):
    import numpy as np

    # SplitMix64 finalizer over sequential keys. Individual fields use disjoint
    # bits of either the first or second pseudorandom word.
    def mix(value):
        value = (value ^ (value >> 30)) * np.uint64(0xBF58476D1CE4E5B9)
        value = (value ^ (value >> 27)) * np.uint64(0x94D049BB133111EB)
        return value ^ (value >> 31)

    ids = np.asarray(ids, dtype=np.uint64)
    primary = mix(ids + np.uint64(seed) + np.uint64(0x9E3779B97F4A7C15))
    secondary = mix(ids + np.uint64(seed) + np.uint64(0x3C6EF372FE94F82A))
    # US and paid have a larger share than other categories.
    country_bin = (primary & 255) % 20
    device_bin = ((primary >> 8) & 255) % 10
    status_bin = ((primary >> 16) & 255) % 20
    return (
        ids, 1_767_225_600 + (secondary & 0xFFFFF),
        (secondary >> 20) % max(100, rows // 6),
        np.where(country_bin < 8, 0, 1 + (country_bin - 8) % 7),
        np.where(device_bin < 4, 0, np.where(device_bin < 9, 1, 2)),
        np.where(status_bin < 13, 0, 1 + (status_bin - 13) % 3),
        100 + ((primary >> 24) & 0xFFFF),
        1 + (((primary >> 40) & 255) % 12),
        ((secondary >> 40) & 255) % len(CHANNELS),
        ((primary >> 48) & 255) % len(CAMPAIGNS),
        ids % (rows // PROJECTION_ROWS),
    )


_CATEGORIES = {3: COUNTRIES, 4: DEVICES, 5: STATUSES, 8: CHANNELS, 9: CAMPAIGNS}


def _row(values, index):
    row = [int(column[index]) for column in values]
    for position, labels in _CATEGORIES.items():
        row[position] = labels[row[position]]
    row[6] /= 100
    return tuple(row)


class Oracle:
    """Expected values computed directly from the generator using integer cents."""

    def __init__(self, rows, seed):
        self.rows, self.seed = rows, seed
        self.count = 0
        self.top = []
        self.projection = []
        self.groups = {}

    def add(self, values):
        import numpy as np

        ids, _, _, countries, devices, statuses, cents, quantities, _, _, buckets = values
        paid = statuses == 0
        us = countries == 0
        self.count += int(np.count_nonzero(us & paid))
        self.top = (self.top + [
            (int(ids[i]), int(cents[i]) / 100, COUNTRIES[0], DEVICES[int(devices[i])])
            for i in np.flatnonzero(us)[-20:]
        ])[-20:]
        self.projection.extend(
            (int(ids[i]), int(values[2][i]), DEVICES[int(devices[i])], int(cents[i]) / 100)
            for i in np.flatnonzero(buckets == 0)
        )

        for country, country_name in enumerate(COUNTRIES):
            country_paid = paid & (countries == country)
            for device, device_name in enumerate(DEVICES):
                group = country_paid & (devices == device)
                count = int(np.count_nonzero(group))
                if count:
                    name = (country_name, device_name)
                    old_count, old_total, old_min, old_max = self.groups.get(name, (0, 0, 12, 1))
                    self.groups[name] = (
                        old_count + count, old_total + int(cents[group].sum()),
                        min(old_min, int(quantities[group].min())),
                        max(old_max, int(quantities[group].max())),
                    )

    def finish(self):
        if len(self.projection) != PROJECTION_ROWS:
            raise ValueError("fixture projection cardinality differs from 1,000 rows")
        self.expected = {
            "filter_count": [(self.count,)],
            "filter_top_n": self.top[::-1],
            "filter_projection": self.projection,
            "grouped_aggregates": [
                (*name, count, cents / 100, cents / (100 * count), minimum, maximum)
                for name, (count, cents, minimum, maximum) in sorted(self.groups.items())
            ],
        }

    def point(self, key):
        return [_row(_numbers([key], self.rows, self.seed), 0)]

    def verify(self, name, result, point):
        expected = point if name == "point_lookup" else self.expected[name]
        if name == "grouped_aggregates":
            actual = sorted(result)
            correct = len(actual) == len(expected) and all(
                left[:3] == right[:3] and left[5:] == right[5:]
                and math.isclose(left[3], right[3], rel_tol=1e-9, abs_tol=1e-8)
                and math.isclose(left[4], right[4], rel_tol=1e-9, abs_tol=1e-8)
                for left, right in zip(actual, expected, strict=True)
            )
        else:
            actual = sorted(result) if name == "filter_projection" else result
            correct = actual == expected
        if not correct:
            raise ValueError(f"{name} result mismatch ({len(result)} rows, expected {len(expected)})")


def build_dataset(env, rows, seed):
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    started = time.perf_counter()
    prefix = f"events_{rows}"
    directory = env.run_dir / prefix
    directory.mkdir()
    schema = pa.schema([
        pa.field(name, pa.int64() if name in INT_COLUMNS else
                 pa.float64() if name == "amount" else pa.string(), nullable=False)
        for name in COLUMNS
    ])
    dictionaries = {position: pa.array(labels) for position, labels in _CATEGORIES.items()}
    paths = []
    oracle = Oracle(rows, seed)
    for start in range(0, rows, FILE_ROWS):
        values = _numbers(np.arange(start, min(start + FILE_ROWS, rows), dtype=np.uint64), rows, seed)
        oracle.add(values)
        columns = [
            dictionaries[position].take(pa.array(column.astype(np.int32))) if position in dictionaries
            else pa.array(column.astype(np.float64) / 100, type=pa.float64()) if position == 6
            else pa.array(column, type=pa.int64())
            for position, column in enumerate(values)
        ]
        path = directory / f"part-{start // FILE_ROWS:03d}.parquet"
        pq.write_table(pa.Table.from_arrays(columns, schema=schema), path, compression="snappy",
                       row_group_size=ROW_GROUP_ROWS)
        paths.append(path)
    generation_seconds = time.perf_counter() - started
    oracle.finish()
    files = []
    for path in paths:
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        files.append({"name": path.name, "bytes": path.stat().st_size, "sha256": digest})
    info = {
        "rows": rows, "seed": seed, "parquet_bytes": sum(file["bytes"] for file in files),
        "files": files, "sha256": hashlib.sha256(
            "".join(file["sha256"] for file in files).encode("ascii")
        ).hexdigest(),
        "generation_seconds": generation_seconds, "upload_seconds": None,
        "filter_count_rows": oracle.count, "projection_rows": len(oracle.projection),
        "aggregate_groups": len(oracle.groups),
    }
    dataset = Dataset(rows, directory, tuple(paths), prefix,
                      f"s3://{env.bucket}/{prefix}/*.parquet",
                      f"{env.s3_endpoint}/{env.bucket}/{prefix}/*.parquet")
    return dataset, oracle, info
