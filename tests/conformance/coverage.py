"""Report exact operation evidence from the reviewed cassettes. Standard library only."""
import csv
import hashlib
import io
import json
from collections import Counter, defaultdict
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
INVENTORY_SHA256 = "c7e000ae11a3c9a57ebfe793e8f9ba41c33dc421c41e2a2067c1297ec17f4140"


def inventory():
    data = (ROOT / "docs/rest-inventory.csv").read_bytes()
    if hashlib.sha256(data).hexdigest() != INVENTORY_SHA256:
        raise ValueError("REST inventory changed, review schema and update the pin")
    rows = list(csv.reader(io.StringIO(data.decode())))[1:]
    operations = {(method, path) for _, method, path, _, _ in rows}
    if len(operations) != len(rows):
        raise ValueError("Duplicate REST operation")
    schema = ROOT / ".data/cloudflare-openapi.json"
    if schema.exists():
        # Use the repository generator, including its independent schema digest check.
        sys.path.insert(0, str(ROOT))
        sys.dont_write_bytecode = True
        from inventory import inventory as generate

        if rows != [list(map(str, row)) for row in sorted(generate(schema))]:
            raise ValueError("Pinned inventory differs from the available schema")
    return rows, operations


def main():
    rows, operations = inventory()
    evidence = defaultdict(list)
    other = []
    cases = set()
    for row in map(json.loads, (HERE / "local.jsonl").read_text().splitlines()):
        req = row["request"]
        case = req["case"]
        if row["source"] != "local" or case in cases:
            raise ValueError("Invalid local evidence")
        cases.add(case)
        key = req["method"], req["path"]
        if req["rest"]:
            if key not in operations:
                raise ValueError(f"{case} missing from REST inventory")
            evidence[key].append((case, row["response"]["status"]))
        else:
            other.append(case)

    public = set()
    for rule in map(json.loads, (HERE / "public.jsonl").read_text().splitlines()):
        if rule["source"] != "public" or rule["case"] not in cases:
            raise ValueError("Invalid public assertion")
        public.add(rule["case"])

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["method", "path", "operation_id", "deprecated", "local", "public_assertions", "hosted"])
    counts = Counter()
    for _, method, path, op_id, deprecated in rows:
        hits = evidence.get((method, path), [])
        local = " ".join(f"{case}={code}" for case, code in hits)
        docs = " ".join(case for case, _ in hits if case in public)
        writer.writerow([method, path, op_id, deprecated, local or "unknown", docs or "unknown", "unknown"])
        if hits:
            counts[hits[0][0].split(".")[0]] += 1
    print(f"{len(rows)} REST operations, {len(evidence)} local, {len(rows)-len(evidence)} unknown, "
          f"0 hosted comparisons. Local by service {dict(sorted(counts.items()))}", file=sys.stderr)
    print(f"Excluded {len(other)} non-inventory exchanges: {', '.join(other)}", file=sys.stderr)


if __name__ == "__main__":
    main()
