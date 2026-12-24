# OLAP-007, the failure of sentence 2: save() of a total on a database of two machines.
#   python save_on_two_machines.py BINARY     (needs Docker, the Python package and pyarrow; a few minutes)
# It uses cluster.py of the check, two folders above this one: a local RustFS bucket and machines as processes.
import os, shutil, secrets, sys, tempfile, time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.environ.get('OLAP007_HELPERS') or str(Path(__file__).parents[4] / 'helpers' / 'OLAP-007'))
from cluster import BUCKET, Cluster, Store
from nabedra import Column, Database, Model

work = Path(tempfile.mkdtemp(prefix='t07-'))
(work / 'logs').mkdir()
store = Store('t07key' + secrets.token_hex(4), secrets.token_hex(20))
store.start()
cluster = Cluster('save', sys.argv[1], store, work, work / 'logs', '64 MiB')
cluster.forwarder.port = store.port  # the machines talk to the bucket directly


def say(label, ask):
    start = time.time()
    try:
        out = f'answered {ask()}'
    except Exception as error:
        out = f'{type(error).__name__}: {error}'[:120]
    print(f'{label:45} {time.time() - start:5.1f} s  {out}', flush=True)


def model(name):
    notes = {'id': Column[int], 'fits': Column[int], 'over': Column[int], 'pad': Column[str]}
    return type(name, (Model,), {'__annotations__': notes}, table=name, key='id')


try:
    cluster.start()
    db = Database(cluster.url, token=cluster.token, mode='olap', timeout=120)
    for rows in (200_000, 300_000):
        name = f't{rows}'
        over = [2 ** 63 - 1] + [1] * (rows - 1)  # exact total: 2^63 - 2 + rows
        table = pa.table({'id': pa.array(range(rows), pa.int64()), 'fits': pa.array([1] * rows, pa.int64()),
                          'over': pa.array(over, pa.int64()),
                          'pad': pa.array([os.urandom(100).hex() for _ in range(rows)])})
        pq.write_table(table, work / f'{name}.parquet', compression='zstd')
        store.s3.upload_file(str(work / f'{name}.parquet'), BUCKET, f'files/{name}.parquet')
        db.create_table(model(name)).load(f's3://{BUCKET}/files/{name}.parquet')
    for machines in (1, 2):
        if machines == 2:
            cluster.grow()
        for rows in (200_000, 300_000):
            M = model(f't{rows}')
            t = db.table(M)
            label = f'{machines} machine(s), {rows} rows'
            print(t.select(total=M.fits.sum()).explain().splitlines()[0])
            say(f'{label}: total that does not fit', lambda: t.select(total=M.over.sum()).collect())
            say(f'{label}: save() of it', lambda: t.select(total=M.over.sum()).save(f'over_{machines}_{rows}', 'replace'))
            say(f'{label}: save() of a total that fits', lambda: t.select(total=M.fits.sum()).save(f'fits_{machines}_{rows}', 'replace'))
    print('tables', sorted(one.name for one in db.tables()))
finally:
    cluster.stop()
    store.stop()
    shutil.rmtree(work, ignore_errors=True)
