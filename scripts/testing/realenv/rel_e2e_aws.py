#!/usr/bin/env python3.11
"""Small OLAP S3 session. Run in an isolated venv with checkout ORM and boto3.

No credentials are loaded in this driver. Each server launch sources the supplied
dotenv in its own shell immediately before exec. A separate, prefix-guarded
cleanup child passes the file's credentials directly to its S3 client.
"""
import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from urllib.error import URLError
from urllib.request import urlopen

from nabedra import Database
from rel_e2e_olap import ROOT, dashboard, docs, receipts, report


TOKEN = "rel-e2e-local-data-token"
PREFIX_RE = re.compile(r"rel-e2e/[0-9]{8}T[0-9]{12}Z/")
KNOWN_STARTUP_MESSAGES = (
    "nabedra-db: listener failed",
    "nabedra-db: storage initialization failed",
    "nabedra-db: configuration invalid",
)


def cleanup(file, prefix):
    if PREFIX_RE.fullmatch(prefix) is None:
        raise ValueError("unexpected cleanup prefix")
    import boto3
    from acceptance_support import load_config

    config = load_config(file)
    credentials = config._aws_env()
    s3 = boto3.client("s3", region_name=config.region,
                      aws_access_key_id=credentials["AWS_ACCESS_KEY_ID"],
                      aws_secret_access_key=credentials["AWS_SECRET_ACCESS_KEY"],
                      aws_session_token=credentials.get("AWS_SESSION_TOKEN"))
    bucket = config.bucket
    objects = []
    try:
        for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
            objects.extend({"Key": item["Key"], "VersionId": item["VersionId"]}
                           for item in [*page.get("Versions", []), *page.get("DeleteMarkers", [])])
    except s3.exceptions.ClientError as error:
        if error.response["Error"]["Code"] not in ("AccessDenied", "NotImplemented"):
            raise
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            objects.extend({"Key": item["Key"]} for item in page.get("Contents", []))
    assert all(item["Key"].startswith(prefix) for item in objects)
    for offset in range(0, len(objects), 1000):
        result = s3.delete_objects(Bucket=bucket, Delete={"Objects": objects[offset:offset + 1000]})
        assert not result.get("Errors")
    check = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    assert check["KeyCount"] == 0, "keys remain under customer test prefix"
    if objects and "VersionId" in objects[0]:
        check = s3.list_object_versions(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        assert not check.get("Versions") and not check.get("DeleteMarkers"), "versions remain under prefix"
    report("aws-cleanup", prefix=prefix, deleted=len(objects), remaining=0)


class Standalone:
    def __init__(self, binary, credential_file, prefix, port, get_started):
        self.binary, self.credential_file, self.prefix = binary, credential_file, prefix
        self.port, self.get_started = port, get_started
        self.url = f"http://127.0.0.1:{port}"
        self.process = None
        self.diagnostics = set()
        self.log_thread = None

    def read_stderr(self, pipe):
        with pipe:
            for raw in pipe:
                line = raw.decode(errors="replace")
                self.diagnostics.update(message for message in KNOWN_STARTUP_MESSAGES if message in line)

    def launch(self, cold=False):
        self.diagnostics = set()
        self.process = subprocess.Popen(
            ["bash", "-c", '''set -ae
. "$1"
set +a
export NABEDRA_S3_BUCKET="$BUCKET_NAME"
export NABEDRA_S3_PREFIX="$2"
shift 2
exec "$@"
''', "rel-e2e-server", str(self.credential_file), self.prefix, str(self.binary),
             "serve", "--host", "127.0.0.1", "--port", str(self.port),
             *([] if self.get_started else ["--workers", "4", "--partition_size", "64 KB"]),
             *(["--cold-start"] if cold else [])],
            env={"PATH": os.defpath, "NABEDRA_TOKEN": TOKEN, "AWS_EC2_METADATA_DISABLED": "true",
                 "RUST_LOG": "warn"},
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.log_thread = threading.Thread(target=self.read_stderr, args=(self.process.stderr,), daemon=True)
        self.log_thread.start()

    def startup_message(self):
        self.log_thread.join(5)
        return next(iter(self.diagnostics), "unclassified startup error")

    def ready(self):
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited {self.process.returncode}: {self.startup_message()}")
            try:
                for resource in ("live", "ready"):
                    with urlopen(f"{self.url}/health/{resource}", timeout=2) as response:
                        assert response.status == 200
                report("standalone-health", live=200, ready=200, pid=self.process.pid)
                return
            except (URLError, TimeoutError, ConnectionError):
                time.sleep(0.15)
        raise TimeoutError("standalone health did not become ready in 35 seconds")

    def stop(self, *, continue_after_timeout=False):
        if self.process is None:
            return
        start = time.monotonic()
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(50)
            except subprocess.TimeoutExpired:
                report("standalone-drain-timeout", seconds=50)
                self.process.kill()
                self.process.wait(5)
                if not continue_after_timeout:
                    raise
        self.log_thread.join(5)
        report("standalone-exit", exit_code=self.process.returncode,
               elapsed=round(time.monotonic() - start, 2))
        if self.process.returncode == -signal.SIGKILL and continue_after_timeout:
            return
        assert self.process.returncode == 0, self.process.returncode

    def restart(self):
        self.stop(continue_after_timeout=True)
        self.launch(cold=True)
        self.ready()

    def tutorial_restart(self):
        self.stop()
        self.launch()
        exit_code = self.process.wait(25)
        report("tutorial-literal-restart", exit_code=exit_code, stderr=self.startup_message())
        self.launch(cold=True)
        self.ready()


def cleanup_child(file, prefix):
    subprocess.run([sys.executable, str(Path(__file__).resolve()),
                    "--credentials", str(file), "--internal-cleanup", prefix],
                   env={"PATH": os.defpath, "AWS_EC2_METADATA_DISABLED": "true",
                        "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull},
                   check=True, timeout=90)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials", type=Path, default=Path("/home/dev/.nabedra-aws.env"))
    parser.add_argument("--binary", type=Path, default=ROOT / "server/target/release/nabedra-db")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--cleanup-only")
    parser.add_argument("--dashboard-only", action="store_true",
                        help="run only the short mixed workload and restart")
    parser.add_argument("--get-started", action="store_true",
                        help="use the server README's default serve flags")
    parser.add_argument("--probe-no-cold-start", action="store_true",
                        help="reproduce the original tutorial restart failure")
    parser.add_argument("--internal-cleanup", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.internal_cleanup:
        try:
            cleanup(args.credentials, args.internal_cleanup)
        except Exception as error:
            report("aws-cleanup-error", type=type(error).__name__)
            sys.exit(1)
        return
    if args.cleanup_only:
        cleanup_child(args.credentials, args.cleanup_only)
        return
    prefix = datetime.now(timezone.utc).strftime("rel-e2e/%Y%m%dT%H%M%S%fZ/")
    report("aws-prefix", prefix=prefix)
    server = Standalone(args.binary.resolve(), args.credentials, prefix, args.port, args.get_started)
    try:
        server.launch()
        server.ready()
        client = Database(server.url, TOKEN, mode="olap", timeout=15)
        if not args.dashboard_only:
            restart = server.tutorial_restart if args.probe_no_cold_start else server.restart
            docs(server.url, TOKEN, restart=restart)
            receipts(client)
        settings = SimpleNamespace(rows=100, event_rows=None, readers=20, writers=2, seconds=15, restart=True,
                                   sample_interval=5, reader_interval=1.0, writer_interval=1.0)
        dashboard(client, server.url, TOKEN, server, settings)
    finally:
        try:
            if server.process and server.process.poll() is None:
                server.stop()
        finally:
            cleanup_child(args.credentials, prefix)


if __name__ == "__main__":
    main()
