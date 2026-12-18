"""Run a compiled workers-rs build locally, then exercise the uploaded version."""
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.request import Request, urlopen

modules = Path(sys.argv[1])
binary = Path("target/debug/tinyflare").resolve()
with tempfile.TemporaryDirectory() as state:
    for mode in ("local", "uploaded", "restarted"):
        args = [str(binary), "--state", state, "--port", "0", "--test-clock"]
        if mode == "local":
            args.extend(["--worker", str(modules / "entry.mjs")])
        process = subprocess.Popen(args, stdout=subprocess.PIPE, text=True)
        try:
            root = process.stdout.readline().strip().removeprefix("Worker ")
            assert root.startswith("http://127.0.0.1:")
            if mode == "uploaded":
                boundary = "TinyflareWorkerRustProbe"
                metadata = {"main_module": "entry.mjs", "bindings": [
                    {"type": "r2_bucket", "bucket_name": "tinyflare", "name": "ARCHIVE"}]}
                parts = [("metadata", "application/json", json.dumps(metadata).encode())]
                for file in sorted(modules.rglob("*")):
                    if file.suffix in {".wasm", ".js", ".mjs"}:
                        kind = "application/wasm" if file.suffix == ".wasm" else "application/javascript+module"
                        parts.append((file.relative_to(modules).as_posix(), kind, file.read_bytes()))
                body = b"".join(
                    f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\nContent-Type: {mime}\r\n\r\n'.encode()
                    + data + b"\r\n" for name, mime, data in parts
                ) + f"--{boundary}--\r\n".encode()
                req = Request(root + "/client/v4/accounts/local/workers/scripts/rust-probe", body,
                    {"Content-Type": f"multipart/form-data; boundary={boundary}",
                     "Authorization": "Bearer tinyflare-local"}, method="PUT")
                with urlopen(req, timeout=15) as result:
                    assert json.load(result)["success"]
            endpoint = root + ("/" if mode == "local" else "/cdn-cgi/local/workers/rust-probe")
            if mode != "local":
                with urlopen(endpoint, timeout=10) as result:
                    assert result.read() == payload
            payload = b"\x00\xff" + mode.encode()
            with urlopen(Request(endpoint, payload, method="PUT"), timeout=10) as result:
                assert result.status == 200
            with urlopen(endpoint, timeout=10) as result:
                assert result.read() == payload
            print(mode, "passed")
        finally:
            process.terminate()
            process.wait(timeout=10)
