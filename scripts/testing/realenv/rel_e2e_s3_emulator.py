#!/usr/bin/env python3.11
"""Reproduce standalone local endpoint setup in a loopback-only network.

Run with an isolated venv containing boto3 and moto[s3,server]:
  unshare --user --map-root-user --net bash -c 'ip link set lo up && exec "$@"' \
    rel-e2e python scripts/testing/realenv/rel_e2e_s3_emulator.py
"""
import argparse
import json
import os
from pathlib import Path
import subprocess

import boto3
from botocore.config import Config
from moto.server import ThreadedMotoServer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path,
                        default=Path("server/target/release/nabedra-db"))
    args = parser.parse_args()
    routes = Path("/proc/net/route").read_text().splitlines()
    if any(line.split()[0] != "lo" for line in routes[1:]):
        parser.error("run in a loopback-only network namespace as shown above")
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                          aws_access_key_id="fixture-key", aws_secret_access_key="fixture-secret",
                          config=Config(s3={"addressing_style": "path"}))
        bucket = "rel-e2e-local"
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket, Key="health", Body=b"ok", IfNoneMatch="*")
        assert s3.get_object(Bucket=bucket, Key="health")["Body"].read() == b"ok"
        print(json.dumps({"s3_endpoint": endpoint, "control": "conditional put and get passed"}), flush=True)
        result = subprocess.run(
            [str(args.binary.resolve()), "serve", "--host", "127.0.0.1", "--port", "8000"],
            env={"PATH": os.defpath, "AWS_ENDPOINT_URL": endpoint, "AWS_ENDPOINT_URL_S3": endpoint,
                 "AWS_REGION": "us-east-1", "AWS_ACCESS_KEY_ID": "fixture-key",
                 "AWS_SECRET_ACCESS_KEY": "fixture-secret", "AWS_EC2_METADATA_DISABLED": "true",
                 "NABEDRA_S3_BUCKET": bucket, "NABEDRA_S3_PREFIX": "rel-e2e/local/",
                 "NABEDRA_TOKEN": "fixture-data-token"},
            capture_output=True, text=True, timeout=40)
        keys = s3.list_objects_v2(Bucket=bucket, Prefix="rel-e2e/local/")["KeyCount"]
        print(json.dumps({"serve_exit": result.returncode, "stderr": result.stderr.strip(),
                          "objects_in_database_prefix": keys}))
    finally:
        server.stop()


if __name__ == "__main__":
    main()
