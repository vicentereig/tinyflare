# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow]==0.12.0", "s3fs"]
# ///
"""Exercise a real Iceberg REST client and independent SigV4 reader."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from urllib.request import Request, urlopen

from pyiceberg.catalog.rest import RestCatalog


class IcebergReader(unittest.TestCase):
    def start(self):
        self.server = subprocess.Popen(
            [str(Path("target/debug/tinyflare").resolve()), "--state", self.state.name,
             "--test-clock", "--port", "0"],
            stdout=subprocess.PIPE, text=True,
        )
        self.origin = self.server.stdout.readline().strip().removeprefix("Worker ")
        self.assertTrue(self.origin.startswith("http://127.0.0.1:"))
        self.addCleanup(self.stop)

    def stop(self):
        if self.server.poll() is None:
            self.server.terminate()
            self.server.wait(timeout=10)
        self.server.stdout.close()

    def post(self, path, body):
        req = Request(self.origin + path, json.dumps(body).encode(), headers={
            "Content-Type": "application/json", "Authorization": "Bearer tinyflare-local",
            "x-test-time": str(self.now),
        })
        with urlopen(req, timeout=10) as response:
            result = json.load(response)
            self.assertTrue(result["success"], result)

    def test_committed_files(self):
        self.state = tempfile.TemporaryDirectory()
        self.addCleanup(self.state.cleanup)
        self.start()
        self.now = 1800000000000
        api = "/client/v4/accounts/local/pipelines/v1"
        self.post("/client/v4/accounts/local/basin-catalog/tinyflare/enable", {})
        schema = {"fields": [{"name": "station", "type": "string", "required": True},
                             {"name": "price", "type": "float64", "required": True}]}
        self.post(api + "/sinks", {
            "name": "archive", "type": "basin_catalog", "schema": schema,
            "format": {"type": "parquet", "compression": "snappy"},
            "config": {"account_id": "local", "bucket": "tinyflare", "namespace": "fuel",
                       "token": "dummy", "table_name": "prices",
                       "rolling_policy": {"interval_seconds": 60}},
        })
        self.post(api + "/streams", {"name": "measurements", "schema": schema})
        self.post(api + "/pipelines", {"name": "publish",
                 "sql": "INSERT INTO archive SELECT * FROM measurements"})
        for price in (1.51, 1.49):
            self.post("/basin/streams/measurements", [{"station": "València", "price": price}])
            self.now += 61000
            self.post("/cdn-cgi/local/pipelines/flush", {})
        self.stop()
        self.start()
        os.environ["AWS_EC2_METADATA_DISABLED"] = "true"
        client = RestCatalog("tinyflare", uri=self.origin + "/iceberg/local/tinyflare",
            token="tinyflare-local", warehouse="local_tinyflare", **{
                "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
                "s3.endpoint": self.origin + "/cdn-cgi/local/r2/s3",
                "s3.access-key-id": "tinyflare-dev", "s3.secret-access-key": "local-test-only",
                "s3.region": "auto",
            })
        table = client.load_table("fuel.prices")
        self.assertEqual(len(table.snapshots()), 2)
        rows = table.scan().to_arrow().to_pylist()
        self.assertEqual(sorted(r["price"] for r in rows), [1.49, 1.51])
        self.assertTrue(all(r["station"] == "València" for r in rows))
        first = table.scan(snapshot_id=table.snapshots()[0].snapshot_id).to_arrow()
        self.assertEqual(first.column("price").to_pylist(), [1.51])


if __name__ == "__main__":
    unittest.main()
