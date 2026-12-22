"""Generate SYNTHETIC records shaped like the API's, with planted defects."""

import gzip
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(311)
SERVICES = [("Roads - Example Service", "Example Roads"),
            ("Bylaw - Example Service", "Example Bylaw"),
            ("Waste - Example Service", "Example Waste")]
COMMUNITIES = [("AAA", "EXAMPLE NORTH"), ("BBB", "EXAMPLE SOUTH"), ("CCC", "EXAMPLE EAST")]


def record(i: int) -> dict:
    opened = datetime(2026, 1, 1) + timedelta(days=random.randrange(180))
    closed = opened + timedelta(days=random.randrange(30))
    service, agency = random.choice(SERVICES)
    code, name = random.choice(COMMUNITIES)
    r = {
        "service_request_id": f"26-{i:08d}", "requested_date": opened.isoformat(),
        "updated_date": closed.isoformat(), "closed_date": closed.isoformat(),
        "status_description": "Closed", "source": random.choice(["Phone", "App", "Web", "Other"]),
        "service_name": service, "agency_responsible": agency, "comm_code": code, "comm_name": name,
        "longitude": "-114.07", "latitude": "51.04", "_ingested_at": "2026-07-01T00:00:00+00:00",
    }  # fmt: skip
    if i % 10 == 0:  # still open: the API leaves closed_date out
        r["status_description"] = "Open"
        del r["closed_date"]
    if i % 25 == 0:  # no community
        del r["comm_code"], r["comm_name"]
    if i % 40 == 1:
        r["status_description"] = "Duplicate (Closed)"
    if i % 500 == 2:
        r["status_description"] = "TO BE DELETED"
    if i % 400 == 3:  # closed before it was opened
        r["closed_date"] = (opened - timedelta(days=5)).isoformat()
    return r


records = [record(i) for i in range(1, 5001)]
# The same request arriving twice, first while it was still open.
stale = [{**r, "status_description": "Open", "updated_date": r["requested_date"],
          "_ingested_at": "2026-06-01T00:00:00+00:00"} for r in records[:200]]
out = Path(__file__).parent / "raw" / "synthetic.jsonl.gz"
out.parent.mkdir(exist_ok=True)
with gzip.open(out, "wt", encoding="utf-8") as f:
    f.writelines(json.dumps(r) + "\n" for r in stale + records)
print(f"Wrote {len(stale + records):,} synthetic records to {out}")
