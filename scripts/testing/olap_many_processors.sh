#!/usr/bin/env bash
# Twenty machines of 16 processors and 4 GiB join five others while queries run: the joining steps of
# the check of OLAP-040, with a program that takes this host for one of 16 processors. After them the
# database still makes changes, and lets one more machine in.
#   olap_many_processors.sh [processors]
set -euo pipefail
processors=${1:-16}
root=$(git rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$root/server/target}

# What Rust asks for the number of processors. The source of the server stays as it is. The table of the
# record is small, and a small table is read by one machine unless a build with test-hooks is told otherwise.
cat > "$work/processors.c" <<'C'
#define _GNU_SOURCE
#include <sched.h>
#include <stdlib.h>
#include <string.h>
int sched_getaffinity(pid_t process, size_t size, cpu_set_t *set) {
    (void)process;
    memset(set, 0, size);
    for (int n = 0; n < PROCESSORS; n++) CPU_SET_S(n, size, set);
    return 0;
}
__attribute__((constructor)) static void send_small_tables(void) {
    setenv("NABEDRA_TEST_OLAP_PIECE_BYTES", "1", 0);
}
C
cc -O1 -DPROCESSORS="$processors" -c -o "$work/processors.o" "$work/processors.c"
cargo rustc --locked --release --manifest-path "$root/server/Cargo.toml" --features test-hooks --bin nabedra-db -- \
  -C link-arg="$work/processors.o"
cp "$CARGO_TARGET_DIR/release/nabedra-db" "$work/nabedra-db"
out="$root/evidence/olap-many-processors"
mkdir -p "$out"
# The client of the record was written for the SDK before models. Say the same with the one of now.
mkdir "$work/helpers"
cp "$root/docs/testing/1.0.0/olap/helpers/OLAP-040/"* "$work/helpers"
python3 - "$work/helpers/client.py" <<'PYTHON'
import sys
path = sys.argv[1]
text = open(path).read()
if 'import Database, agg, col' in text:
    for old, new in {
        'import Database, agg, col': 'import Column, Database, Model, col',
        "create_table(name, {'id': int, 'g': str, 'v': int, 'pad': str}, key='id')": "create_table(model(name))",
        "table.insert_many([{'id': i, 'g': f'g{i % 10}', 'v': i % 1000, 'pad': f'{i:06d}' * 16}":
            "table.insert_many([table_model(id=i, g=f'g{i % 10}', v=i % 1000, pad=f'{i:06d}' * 16)",
        "table_id=table.id": "table_id=table.describe().id",
        "group_by('g').aggregate(total=agg.sum('v'))": "select(col['g'], total=col['v'].sum())",
        "select('id', 'v').collect()": "select(col['id'], col['v']).collect()",
        "got == [{'id': key, 'v': key % 1000}]": "[vars(row) for row in got] == [{'id': key, 'v': key % 1000}]",
        "'table_id': table.id": "'table_id': table.describe().id",
        "col('v') >= 995": "col['v'] >= 995",
        "col('id') == key": "col['id'] == key",
        "\ndef group_sums(": """
def model(name):
    global table_model
    kinds = {'id': Column[int], 'g': Column[str], 'v': Column[int], 'pad': Column[str]}
    table_model = type('Event', (Model,), {'__annotations__': kinds}, table=name, key='id')
    return table_model


def group_sums(""",
    }.items():
        assert old in text, old
        text = text.replace(old, new)
    text = text.replace("""if __name__ == '__main__':
    command, *args = sys.argv[1:]
""", """def change(name):
    db = database()
    row = model(name)
    errors = []
    for n in range(1_000_000, 1_000_020):
        try:
            db.table(row).insert(row(id=n, g='late', v=0, pad=''))
        except Exception as failure:
            errors.append(f'{type(failure).__name__}: {failure}'[:300])
    try:
        found = db.table(row).where(row.id >= 1_000_000).count()
    except Exception as failure:
        found = f'{type(failure).__name__}: {failure}'[:300]
    out(asked=20, errors=sorted(set(errors)), found=found)


if __name__ == '__main__':
    command, *args = sys.argv[1:]
    if command == 'change':
        change(*args)
""")
    assert 'def change(' in text
    open(path, 'w').write(text)
PYTHON
cat > "$work/run.py" <<'PYTHON'
import pathlib, sys
check, helpers = sys.argv[1:3]
sys.argv[:] = [check, *sys.argv[3:]]
sys.path.insert(0, str(pathlib.Path(check).parent))
import check as record
record.HERE = pathlib.Path(helpers)
# The other sentences do not run here.
record.SENTENCES = {key: record.SENTENCES[key] for key in ('1', '3')}
see = record.Result.see


def noted(self, sentence, *rest, **named):
    self.observed.setdefault(sentence, [])
    see(self, sentence, *rest, **named)


record.Result.see = noted
joins = record.sentence3


def and_after(w, m):
    joins(w, m)
    said = w.ask(w.client(m['m2'], 'changes'), 'change', 'events')[0]
    w.result.see('3', 'the database still makes changes', not said['errors'] and said['found'] == 20, said)
    late = record.Machine(w, 'late')
    session = late.session()
    session.type(w.invite(m['m2'])['printed'])
    try:
        w.works(m['m2'], [late], 60)
        problem = None
    except TimeoutError as failure:
        problem = f'{failure}; the machine said: {session.text()[-600:]}'
    w.result.see('3', 'one more machine is let in', problem is None, problem)


record.sentence3 = and_after
sys.exit(record.main())
PYTHON
python3 -u "$work/run.py" "$root/docs/testing/1.0.0/olap/helpers/OLAP-040/check.py" "$work/helpers" \
  --binary "$work/nabedra-db" --other-version "$work/nabedra-db" --unchecking "$work/nabedra-db" --out "$out" \
  --only join,twenty --machine-cpus 0
