"""Generate the REST coverage baseline from a pinned, locally cached Cloudflare schema."""
import csv
import hashlib
import json
from pathlib import Path
import sys

REVISION = "b616d12ded42680c940c8afeca241e359c3081eb"
SOURCE = f"https://raw.githubusercontent.com/cloudflare/api-schemas/{REVISION}/openapi.json"
DIGEST = "0231a92098b6bebf4402c61f512565af8fd88769be94e207ba1d76e0db4ce1f8"


def inventory(path):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != DIGEST:
        raise ValueError(f"Expected schema from {SOURCE}")
    for route, item in sorted(json.loads(data)["paths"].items()):
        for verb, operation in sorted(item.items()):
            if verb in {"get", "put", "post", "delete", "patch", "head", "options", "trace"}:
                yield ((operation.get("tags") or ["Other"])[0], verb.upper(), route,
                       operation.get("operationId", ""), operation.get("deprecated", False))


if __name__ == "__main__":
    rows = sorted(inventory(Path(sys.argv[1])))
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["primary_tag", "method", "path", "operation_id", "deprecated"])
    writer.writerows(rows)
