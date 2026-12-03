# Reproduce the three-VM OLAP benchmark

Use three Linux guests with 2 vCPUs and 4 GiB RAM each. The coordinator and client
run on `192.168.247.11`, with workers on `192.168.247.12` and `192.168.247.13`.
Export a writable host directory via QEMU virtio 9p to all three guests with
mount tag `benchshare`. On each guest, run:

```sh
sudo mkdir -p /mnt/bench
sudo mount -t 9p -o trans=virtio,version=9p2000.L benchshare /mnt/bench
```

Give the benchmark user write access to the share. Copy the benchmark Python
files to `/mnt/bench` and leave the SQLite backing file on the coordinator's
local guest filesystem. Allow direct traffic between the VMs for Nabedra API
8040, Nabedra workers 8041, object store 9090, Spark master 7077 and UI 8080,
Spark workers 7078 and UI 8081, and Spark's dynamically allocated application
ports.

## Install and prepare data

On each VM install Java 21 and Python, and use the same Python executable path.
Put the Spark 4.1.3 binary distribution at the same path on each VM and set
`SPARK_HOME` to it. Install the [Nabedra 0.4.0 binary and SDK](../../releases/v0.4.0.md#upgrade)
and Python packages in a guest-local environment:

```sh
cargo install nabedra-database --version 0.4.0 --locked
nabedra-db --version
python3 -m venv "$HOME/bench-venv"
"$HOME/bench-venv/bin/python" -m pip install 'nabedra==0.4.0' 'pyspark==4.1.3' pyarrow
export PYSPARK_PYTHON="$HOME/bench-venv/bin/python"
```

On the coordinator, download the fixture once. The README lists the SHA-256
checksums for the Parquet files.

```sh
cd /mnt/bench
mkdir -p data results
for table in nation supplier partsupp; do
  curl -fL "https://public-pme.s3.amazonaws.com/join_bench/tpc-h/sf10/${table}_0.parquet" \
    -o "data/${table}_0.parquet"
done
sha256sum data/*_0.parquet
"$PYSPARK_PYTHON" prepare_supplier.py
```

## Start Nabedra

Follow the [supervised deployment reference](../../../server/docs/reference.md#existing-storage-and-cluster-compatibility)
and the API/worker configuration example in [the process fixture](../../../scripts/acceptance_nodes.py).
Prepare protected credentials on local guest storage and export the relevant
variables as absolute file paths.

- On the coordinator, set `NABEDRA_AUTH_FILE` to the JSON file containing
  `admin_token`, `data_token` and `enrollment_token`.
- On each worker, set `NABEDRA_ENROLLMENT_TOKEN_FILE` to a plain-text file
  containing only the matching enrollment token.
- On all VMs, set `NABEDRA_STORE_TOKEN_FILE` to the object-store bearer token
  file. Set `NABEDRA_CERT_FILE`, `NABEDRA_KEY_FILE` and `NABEDRA_CA_FILE` to
  the VM's TLS certificate, private key and common CA. The certificate must
  cover the VM's IP address.

Set secret file permissions to `0600`. Use a fresh store and reuse the cluster
UUID across the three VMs:

```sh
# On the coordinator, generate once and use this non-secret UUID on each VM.
python3 -c 'import uuid; print(uuid.uuid4())'
# On each VM, set these to the same UUID and this VM's IP.
export CLUSTER_ID='<cluster UUID>' NODE_IP='<this VM IP>'
mkdir -p "$HOME/nabedra-bench"
cd "$HOME/nabedra-bench"
umask 077
python3 - <<'PY'
import json
import os
from pathlib import Path
from uuid import uuid4

env = os.environ
api_ip = "192.168.247.11"
api_url = f"https://{api_ip}:8040"
node_ip = env["NODE_IP"]
common = dict(
    version=1, cluster_id=env["CLUSTER_ID"], api_urls=[api_url],
    storage=dict(driver="http", options=dict(
        base_url=f"http://{api_ip}:9090", namespace="benchmark/",
        token_file=env["NABEDRA_STORE_TOKEN_FILE"], ca_file=None)),
    tls=dict(cert_file=env["NABEDRA_CERT_FILE"], key_file=env["NABEDRA_KEY_FILE"],
             ca_file=env["NABEDRA_CA_FILE"]),
)
worker = dict(operation_slots=4, partition_slots=2, queue_size=64, partition_size="1 MiB")
if node_ip == api_ip:
    config = dict(common, bind=f"{api_ip}:8040", advertise_url=api_url,
                  auth_file=env["NABEDRA_AUTH_FILE"], worker=dict(worker, listen="0.0.0.0:0"))
    target = Path("api.json")
else:
    config = dict(common, **worker, node_id=str(uuid4()), request_id=None,
                  listen=f"{node_ip}:8041", advertise_url=f"https://{node_ip}:8041",
                  enrollment_token=Path(env["NABEDRA_ENROLLMENT_TOKEN_FILE"]).read_text().strip())
    target = Path("worker.json")
with target.open("x") as stream:
    json.dump(config, stream)
PY
```

The benchmark workers advertised two threads, an 8 GiB memory limit and
256 operation and partition slots with the server defaults. Each guest has 4 GiB.
Run the following foreground commands in separate terminals. Set `REPO` to
the checkout containing `scripts/local_store.py`.

```sh
# Coordinator, terminal 1, in the guest-local benchmark directory.
NABEDRA_STORE_TOKEN="$(cat "$NABEDRA_STORE_TOKEN_FILE")" \
  python3 "$REPO/scripts/local_store.py" --database "$PWD/store.sqlite" \
  --host 192.168.247.11 --port 9090 --namespace benchmark/

# Coordinator, terminal 2, from the same directory.
NABEDRA_CONFIG="$PWD/api.json" NABEDRA_SERVER_BINARY="$(command -v nabedra-db)" \
  "$PYSPARK_PYTHON" -c 'from nabedra import serve; serve("Benchmark", nodes=2)'

# On each worker, in its guest-local benchmark directory.
nabedra-db worker --bootstrap "$PWD/worker.json"
```

## Start Spark and run

On each Spark worker set `SPARK_LOCAL_IP` to that VM's IP. Use the same
`PYSPARK_PYTHON` path on all machines. See the [Spark 4.1.3 worker launcher](https://github.com/apache/spark/blob/v4.1.3/sbin/start-worker.sh).

```sh
# Coordinator.
SPARK_MASTER_HOST=192.168.247.11 SPARK_MASTER_PORT=7077 SPARK_MASTER_WEBUI_PORT=8080 \
  "$SPARK_HOME/sbin/start-master.sh"

# Each worker.
SPARK_WORKER_PORT=7078 SPARK_WORKER_WEBUI_PORT=8081 \
  "$SPARK_HOME/sbin/start-worker.sh" spark://192.168.247.11:7077 \
  --host "$SPARK_LOCAL_IP" --cores 2 --memory 2200m
```

Run these commands sequentially on the coordinator. The paired harness checks for
two ready Nabedra nodes and two distinct Spark workers. Keep the results directory
and the generated JSONL fixtures for the follow-up join.

```sh
cd /mnt/bench
set -e
PYTHONOPTIMIZE=0 "$PYSPARK_PYTHON" spark_q11.py

"$PYSPARK_PYTHON" benchmark_three_vm.py \
  --nabedra-url https://192.168.247.11:8040 \
  --nabedra-auth-file "$NABEDRA_AUTH_FILE" --nabedra-ca-file "$NABEDRA_CA_FILE" \
  --spark-master spark://192.168.247.11:7077 --spark-master-ui http://192.168.247.11:8080 \
  --spark-output-root file:///mnt/bench/results/warehouse \
  --spark-conf spark.driver.host=192.168.247.11 --spark-conf spark.executor.memory=1200m \
  --supplier-jsonl data/supplier.jsonl --nation-jsonl data/nation.jsonl \
  --fixture-source 'TPC-H OpenHouse SF10 supplier and nation' \
  --rows 99000 --append-rows 1000 --batch-size 5000 --trials 3 --read-repeats 5 \
  --output results/paired.json

"$PYSPARK_PYTHON" nabedra_sdk_join.py --paired-results results/paired.json \
  --nabedra-url https://192.168.247.11:8040 \
  --nabedra-auth-file "$NABEDRA_AUTH_FILE" --nabedra-ca-file "$NABEDRA_CA_FILE" \
  --supplier-jsonl data/supplier.jsonl --nation-jsonl data/nation.jsonl \
  --repeats 5 --probe-workers --output results/nabedra-sdk-join.json
```

The Q11 command enables Python assertions for result validation. The script
writes `results/q11.json` after each trial. Its SQL
and the independent oracle use the published strict 0.0001 threshold. The
recorded fixture yielded zero qualifying rows.
