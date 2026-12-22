"""Extract: page through the Calgary 311 API and land untouched records as gzipped JSON lines."""

import argparse
import gzip
import json
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_URL = "https://data.calgary.ca/resource/iahh-g8bj.json"
FIELDS = [
    "service_request_id", "requested_date", "updated_date", "closed_date",
    "status_description", "source", "service_name", "agency_responsible",
    "comm_code", "comm_name", "longitude", "latitude",
]  # fmt: skip


def make_session() -> requests.Session:
    """Retry rate limits and server errors with exponential backoff."""
    retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch(session, since: str, page_size: int = 50_000) -> Iterator[list[dict]]:
    """Yield pages of records updated on or after `since` (YYYY-MM-DD).

    Pages by the last ID seen instead of $offset: offsets get slower with depth and can skip rows
    when the source changes between requests.
    """
    last_id = ""
    while True:
        params = {
            "$select": ",".join(FIELDS),
            "$where": f"updated_date >= '{since}T00:00:00' AND service_request_id > '{last_id}'",
            "$order": "service_request_id",
            "$limit": page_size,
        }
        response = session.get(API_URL, params=params, timeout=120)
        response.raise_for_status()
        page = response.json()
        if page:
            yield page
            last_id = page[-1]["service_request_id"]
        if len(page) < page_size:
            return


def land(pages: Iterator[list[dict]], out_dir: Path, run_time: datetime) -> tuple[Path, int]:
    """Write every record to one file, stamped with the time of this run."""
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"requests_{run_time:%Y%m%dT%H%M%S}.jsonl.gz"
    partial = path.with_suffix(".partial")
    count = 0
    with gzip.open(partial, "wt", encoding="utf-8") as f:
        for page in pages:
            for record in page:
                f.write(json.dumps({**record, "_ingested_at": run_time.isoformat()}) + "\n")
            count += len(page)
            print(f"{count:,} records", flush=True)
    partial.rename(path)  # a failed run never leaves a file that looks complete
    return path, count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    window = parser.add_mutually_exclusive_group(required=True)
    window.add_argument("--since", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(),
                        help="backfill records updated since YYYY-MM-DD")
    window.add_argument("--lookback-days", type=int, help="records updated in the last N days")
    parser.add_argument("--out", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    since = args.since or (now - timedelta(days=args.lookback_days)).date()
    path, count = land(fetch(make_session(), since.isoformat()), args.out, now)
    if count == 0:
        path.unlink()
        raise SystemExit(f"No records updated since {since}; check the source.")
    print(f"Landed {count:,} records in {path}")


if __name__ == "__main__":
    main()
