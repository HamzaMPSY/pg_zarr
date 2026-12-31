"""Run the PostgreSQL tests with disposable loopback S3 and HTTP fixtures.

Usage: uv run tests/run.py pg16 [test filters]
"""
# /// script
# requires-python = ">=3.10"
# dependencies = ["moto[server]==5.2.7", "boto3==1.45.11"]
# ///

from contextlib import contextmanager
import logging
from pathlib import Path
import os
import subprocess
import sys
import threading

import boto3
from botocore.config import Config
from moto.server import create_backend_app
from werkzeug.serving import make_server

import http_server

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
HOST = "127.0.0.1"


@contextmanager
def serving(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join()


def seed_s3():
    client = boto3.client(
        "s3",
        region_name="us-east-1",
        endpoint_url=f"http://{HOST}:8000",
        aws_access_key_id="admin",
        aws_secret_access_key="password",
        config=Config(proxies={}, s3={"addressing_style": "path"}),
    )
    client.create_bucket(Bucket="warehouse")
    for path in sorted(FIXTURES.rglob("*")):
        if path.is_file() and path.name != ".DS_Store":
            key = "zarr/" + path.relative_to(FIXTURES).as_posix()
            client.put_object(Bucket="warehouse", Key=key, Body=path.read_bytes())


def main():
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    http_server.FIXTURE_ROOT = FIXTURES
    # Bind both sockets before seeding. An occupied port must abort the run.
    with serving(http_server.ZarrHttpServer((HOST, 8787), http_server.Handler)), serving(
        make_server(HOST, 8000, create_backend_app("s3"), threaded=True)
    ):
        seed_s3()
        env = os.environ.copy()
        env.setdefault("RUST_TEST_THREADS", "2")
        env["AWS_EC2_METADATA_DISABLED"] = "true"
        env["NO_PROXY"] = env["no_proxy"] = "127.0.0.1,localhost"
        return subprocess.call(
            ["cargo", "pgrx", "test", *sys.argv[1:]], cwd=ROOT, env=env
        )


if __name__ == "__main__":
    sys.exit(main())
