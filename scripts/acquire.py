"""Explicit, repeatable acquisition; ordinary runs use the retained snapshot."""

import argparse
import gzip
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
BASE = "https://api.weather.gc.ca/collections/climate-hourly/items"
PARAMS = {
    "f": "json",
    "CLIMATE_IDENTIFIER": "3031094",
    "UTC_YEAR": "2024",
    "limit": "1000",
    "sortby": "UTC_DATE",
}


def fetch(url):
    request = Request(url, headers={"User-Agent": "WindowFoundry/2.0 public-data-study"})
    with urlopen(request, timeout=60) as response:
        raw = response.read(12 * 1024 * 1024 + 1)
        if len(raw) > 12 * 1024 * 1024:
            raise ValueError("Source response exceeded acquisition bound")
        return raw


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT / "sources/eccc")
    args = parser.parse_args()
    target = args.output.resolve()
    target.mkdir(parents=True, exist_ok=True)
    if any(target.iterdir()):
        raise ValueError("Acquisition requires an empty directory; snapshots are immutable")
    manifest = {
        "schema": 1,
        "acquired_at": datetime.now(UTC).isoformat(),
        "attribution": "Data Source: Environment and Climate Change Canada",
        "license": "https://eccc-msc.github.io/open-data/licence/readme_en/",
        "selection": PARAMS,
        "pages": [],
        "metadata": [],
    }
    offset = 0
    matched = None
    ids = set()
    timestamps = []
    while True:
        url = BASE + "?" + urlencode({**PARAMS, "offset": offset})
        raw = fetch(url)
        page = json.loads(raw)
        rows = page["features"]
        if matched is None:
            matched = page["numberMatched"]
            if type(matched) is not int or not 1 <= matched <= 10000:
                raise ValueError("Unexpected selection size")
        if page["numberMatched"] != matched or page["numberReturned"] != len(rows):
            raise ValueError("Publisher count changed during pagination")
        if not rows or len(rows) > 1000:
            raise ValueError("Unexpected page length")
        for feature in rows:
            p = feature["properties"]
            if feature["id"] != p["ID"] or feature["id"] in ids:
                raise ValueError("Duplicate or inconsistent source ID")
            ids.add(feature["id"])
            if p["CLIMATE_IDENTIFIER"] != "3031094" or p["UTC_YEAR"] != 2024:
                raise ValueError("Source escaped selection")
            stamp = datetime.strptime(p["UTC_DATE"], "%Y-%m-%dT%H:%M:%S")
            if stamp.year != 2024 or stamp.minute or stamp.second:
                raise ValueError("Unexpected UTC_DATE granularity/bounds")
            timestamps.append(stamp)
        name = f"page-{offset:05d}.json.gz"
        compressed = gzip.compress(raw, mtime=0)
        (target / name).write_bytes(compressed)
        manifest["pages"].append(
            {
                "file": name,
                "url": url,
                "offset": offset,
                "rows": len(rows),
                "raw_sha256": digest(raw),
                "sha256": digest(compressed),
                "bytes": len(compressed),
            }
        )
        offset += len(rows)
        print(f"Retained {offset}/{matched} publisher records", flush=True)
        next_links = [link["href"] for link in page["links"] if link.get("rel") == "next"]
        if offset == matched:
            if next_links:
                raise ValueError("Unexpected next page after complete selection")
            break
        if len(next_links) != 1:
            raise ValueError("Missing/unexpected pagination link")
        next_url = urlsplit(next_links[0])
        query = parse_qs(next_url.query)
        if next_url.netloc != "api.weather.gc.ca" or next_url.path != urlsplit(BASE).path:
            raise ValueError("Unexpected pagination origin")
        if query.get("offset") != [str(offset)] or any(
            query.get(k) != [v] for k, v in PARAMS.items() if k != "f"
        ):
            raise ValueError("Pagination changed source selection")
    if timestamps != sorted(timestamps) or len(set(timestamps)) != len(timestamps):
        raise ValueError("Publisher rows are not strictly UTC ordered")
    metadata = {
        "schema.json": "https://api.weather.gc.ca/collections/climate-hourly/schema?f=json",
        "collection.json": "https://api.weather.gc.ca/collections/climate-hourly?f=json",
        "station.json": "https://api.weather.gc.ca/collections/climate-stations/items?f=json&CLIMATE_IDENTIFIER=3031094&limit=10",
        "licence.html": manifest["license"],
    }
    for name, url in metadata.items():
        raw = fetch(url)
        (target / name).write_bytes(raw)
        manifest["metadata"].append(
            {"file": name, "url": url, "sha256": digest(raw), "bytes": len(raw)}
        )
    manifest["rows"] = matched
    (target / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n"
    )


if __name__ == "__main__":
    main()
