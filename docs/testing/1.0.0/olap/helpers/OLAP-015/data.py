"""The data of the OLAP-015 check, made with DuckDB and written as zstd Parquet.

About 510 bytes of decoded values on each row, so 40,000,000 rows are 20 GB. Everything follows from
the row's number through `hash`, so a run makes the same data again with the same DuckDB version.
"""
import random
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

FILE_ROWS = 1_000_000
HUGE_BYTES = 1 << 20


def connect(work, memory='10GB'):
    con = duckdb.connect()
    (Path(work) / 'duckdb-temp').mkdir(parents=True, exist_ok=True)
    con.execute("SET TimeZone='UTC'")
    con.execute(f"SET memory_limit='{memory}'")
    con.execute(f"SET temp_directory='{Path(work) / 'duckdb-temp'}'")
    con.execute('SET preserve_insertion_order=false')
    return con


def sizes(rows):
    """How many different values each column has, scaled with the rows."""
    return {'u': rows * 3 // 10, 'name': rows // 2, 'hot': max(rows // 40, 100)}


def phrases(con):
    """4,096 sentences of about 85 bytes. Few enough that zstd finds them again within a page."""
    r = random.Random(15)
    words = [''.join(r.choice('abcdefghijklmnopqrstuvwxyz') for _ in range(r.randint(3, 9))) for _ in range(600)]
    texts = []
    for _ in range(4096):
        text = ''
        while len(text) < 85:
            text += r.choice(words) + ' '
        texts.append(text.strip())
    table = pa.table({'i': pa.array(range(4096), pa.int64()), 's': pa.array(texts)})
    con.register('phrases_arrow', table)
    con.execute('CREATE OR REPLACE TABLE p AS SELECT * FROM phrases_arrow')


def write(con, sql, path, group):
    table = con.execute(sql).to_arrow_table()
    pq.write_table(table, path, compression='zstd', row_group_size=group)


def layout(rows, huge):
    """Where the huge texts are: how many stand together at the end, and the step between the others."""
    together = huge * 3 // 5
    spread = huge - together
    return rows - together, (rows - together) // spread, spread


def is_huge(row, rows, huge):
    start, step, spread = layout(rows, huge)
    return row >= start or (row % step == 7 and row < step * spread)


def generate(work, rows, huge):
    """Writes data/<table>/*.parquet. `huge` rows have a text of about 1 MiB in `big`: three in five
    of them stand together at the end, as after an import of documents, and the others are spread."""
    data = Path(work) / 'data'
    con = connect(work)
    phrases(con)
    n = sizes(rows)
    start, step, spread = layout(rows, huge)
    huge_rows = f'(id >= {start} OR (id % {step} = 7 AND id < {step * spread}))'
    select = f"""
        SELECT id,
          (hash(id, 1) % {n['u']})::BIGINT AS u,
          CASE WHEN id % 2 = 0 THEN 0 ELSE 1 + (hash(id, 2) % {n['hot']})::BIGINT END AS hot,
          (hash(id, 3) % 1000)::BIGINT AS g,
          CAST((hash(id, 4) % 1000000)::BIGINT / 100.0 AS DECIMAL(12,2)) AS amount,
          (hash(id, 5) % 1000000000)::DOUBLE / 1000 AS price,
          to_timestamp(1577836800 + (hash(id, 6) % 100000000)::BIGINT) AS ts,
          'user-' || (hash(id, 7) % {n['name']}) AS name,
          md5(id::VARCHAR) || ' ' || a.s || ' ' || b.s || ' ' || c.s AS pad,
          CASE WHEN {huge_rows} THEN id || ':' || repeat(a.s || ' ', {HUGE_BYTES} // (length(a.s) + 1))
               ELSE 'n' || (id % 100) END AS big
        FROM range({{lo}}, {{hi}}) r(id)
        JOIN p a ON a.i = (hash(id, 8) % 4096)::BIGINT
        JOIN p b ON b.i = (hash(id, 9) % 4096)::BIGINT
        JOIN p c ON c.i = (hash(id, 10) % 4096)::BIGINT
        ORDER BY id
    """
    (data / 't').mkdir(parents=True)
    cuts = list(range(0, start, FILE_ROWS)) + list(range(start, rows, 500)) + [rows]
    for number, (lo, hi) in enumerate(zip(cuts, cuts[1:])):
        # A row group of huge texts holds 64 MiB, and one of the other rows about 50 MiB.
        write(con, select.format(lo=lo, hi=hi), data / 't' / f'{number:04}.parquet',
              64 if lo >= start else 100_000)

    small = {
        'd': ("SELECT range AS u, 'label-' || md5(range::VARCHAR) AS label, (hash(range, 11) % 2000)::BIGINT AS weight "
              'FROM range({lo}, {hi})', n['u']),
        'h': ("SELECT range AS hot, 'key-' || md5(range::VARCHAR) AS hname FROM range({lo}, {hi})", n['hot'] + 1),
        'n': ("SELECT 'user-' || range AS name, (hash(range, 12) % 1000)::BIGINT AS score FROM range({lo}, {hi})",
              n['name']),
        's': ('SELECT range AS id, range % 50 AS g, (hash(range, 13) % 1000)::BIGINT AS v FROM range({lo}, {hi})',
              1000),
    }
    for name, (sql, count) in small.items():
        (data / name).mkdir()
        for number, lo in enumerate(range(0, count, FILE_ROWS * 2)):
            write(con, sql.format(lo=lo, hi=min(lo + FILE_ROWS * 2, count)), data / name / f'{number:04}.parquet',
                  100_000)
    con.close()


def views(con, work):
    for name in ('t', 'd', 'h', 'n', 's'):
        files = Path(work) / 'data' / name / '*.parquet'
        con.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{files}')")


def decoded_bytes(con):
    """The bytes of the values of t once decoded, as Arrow holds them: 8 bytes for a number, 16 for a
    decimal, and a text with 4 bytes for where it starts."""
    return con.execute(
        'SELECT count(*) * (8*6 + 16) + sum(4 + strlen(name)) + sum(4 + strlen(pad)) + sum(4 + strlen(big)) FROM t'
    ).fetchone()[0]
