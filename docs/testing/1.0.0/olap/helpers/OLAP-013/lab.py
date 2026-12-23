"""A local S3 bucket in a container, and servers on this machine that use it."""
from __future__ import annotations

import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

import boto3
from botocore.config import Config

STORE_IMAGE = "rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774"
KEY, SECRET, TOKEN = "t13-key", "t13-secret-t13-secret", "t13-token"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def docker(*arguments: str) -> str:
    done = subprocess.run(["docker", *arguments], capture_output=True, text=True, timeout=600)
    if done.returncode:
        raise RuntimeError(f"docker {arguments[0]}: {done.stderr[-2000:]}")
    return done.stdout.strip()


class Store:
    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.name = f"t13-store-{secrets.token_hex(3)}"
        docker("run", "-d", "--name", self.name, "--user", "0", "-p", "127.0.0.1::9000",
               "-e", "RUSTFS_ADDRESS=0.0.0.0:9000", "-e", "RUSTFS_CONSOLE_ENABLE=false",
               "-e", "RUSTFS_REGION=us-east-1", "-e", f"RUSTFS_ACCESS_KEY={KEY}", "-e", f"RUSTFS_SECRET_KEY={SECRET}",
               STORE_IMAGE)
        port = docker("port", self.name, "9000/tcp").splitlines()[0].rsplit(":", 1)[1]
        self.url = f"http://127.0.0.1:{port}"
        self.client = boto3.client("s3", endpoint_url=self.url, aws_access_key_id=KEY, aws_secret_access_key=SECRET,
                                   region_name="us-east-1",
                                   config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}))
        for bucket in ("database", "database2", "outside"):
            self._until(lambda bucket=bucket: self.client.create_bucket(Bucket=bucket))

    def _until(self, action) -> None:
        end = time.time() + 120
        while True:
            try:
                return action()
            except Exception:
                if time.time() > end:
                    raise
                time.sleep(0.3)

    def upload(self, folder: Path, prefix: str) -> None:
        for path in sorted(folder.rglob("*")):
            if path.is_file() and not path.name.endswith(".crc"):
                self.client.upload_file(str(path), "outside", f"{prefix}/{path.relative_to(folder).as_posix()}")

    def download(self, prefix: str, folder: Path) -> list[Path]:
        folder.mkdir(parents=True, exist_ok=True)
        found = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket="outside", Prefix=prefix + "/"):
            for one in page.get("Contents", []):
                path = folder / one["Key"][len(prefix) + 1:]
                path.parent.mkdir(parents=True, exist_ok=True)
                self.client.download_file("outside", one["Key"], str(path))
                found.append(path)
        return sorted(found)

    def close(self) -> None:
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True, timeout=120)


class Server:
    def __init__(self, binary: Path, store: Store, bucket: str, folder: Path, log: str) -> None:
        self.binary, self.port = binary, free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        temp = folder / f"temp-{bucket}"
        temp.mkdir(parents=True, exist_ok=True)
        self.env = {
            "PATH": os.environ["PATH"], "HOME": str(temp), "TZ": os.environ.get("TZ", "UTC"),
            "AWS_ACCESS_KEY_ID": KEY, "AWS_SECRET_ACCESS_KEY": SECRET, "AWS_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true", "AWS_ENDPOINT_URL_S3": store.url,
            "NABEDRA_S3_FORCE_PATH_STYLE": "true", "NABEDRA_S3_BUCKET": bucket, "NABEDRA_TOKEN": TOKEN,
            "NABEDRA_FILES": "s3://outside/", "NABEDRA_TEMP_DIR": str(temp),
        }
        self.log = open(folder / log, "a")
        self.process: subprocess.Popen | None = None
        self.start()

    def start(self) -> None:
        self.process = subprocess.Popen([str(self.binary), "serve", "--cold-start", "--port", str(self.port)],
                                        env=self.env, stdout=self.log, stderr=self.log)
        end = time.time() + 180
        while True:
            if self.process.poll() is not None:
                raise RuntimeError(f"the server ended with {self.process.returncode}")
            try:
                with urllib.request.urlopen(self.url + "/health/ready", timeout=2):
                    return
            except OSError:
                if time.time() > end:
                    raise
                time.sleep(0.1)

    def kill(self) -> None:
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait(60)

    def alive(self) -> bool:
        return self.process is not None and self.process.poll() is None


class Folder:
    def __init__(self) -> None:
        self.path = Path(tempfile.mkdtemp(prefix="t13-"))

    def close(self) -> None:
        shutil.rmtree(self.path, ignore_errors=True)
