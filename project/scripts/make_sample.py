"""Build the committed CI sample (data/samples/cfpb/...) from a real full-scope raw snapshot.

    python scripts/make_sample.py data/raw/cfpb/extract_date=2026-12-01/run_id=20261201T205722Z

Selection is deterministic (no randomness):
  * per received month x product: the 4 complaints with the smallest md5(complaint_id)
  * coverage: 2 complaints for every fraud-indicator rule, every company_response value,
    every submitted_via value, timely = "No", a NULL state, a NULL sub_issue, a territory,
    a military post code, and the last 3 received days (so the freshness check holds)

Privacy (data minimisation): the CFPB data are public domain (CC0) and contain no names or
account numbers; in the sample `zip_code` and `tags` are additionally set to null. These two
fields are not used by the pipeline (not in the content hash, not loaded into DuckDB).

The sample pages are re-serialised API-shaped JSON (not the original response bytes), with a
manifest that matches them exactly, so the loader's manifest and checksum validation run as in
production. The window, scope name and freshness match a real full snapshot.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from cfpb_pipeline.manifest import Manifest, PageRecord  # noqa: E402

PAGE_SIZE = 100
FRAUD_RULES = [
    ("Fraud or scam", None),
    ("Unauthorized transactions or other transaction problem", None),
    ("Problem with a lender or other company charging your account", "Transaction was not authorized"),
    ("Problem with a purchase shown on your statement", "Card was charged for something you did not purchase with the card"),
    ("Problem with fraud alerts or security freezes", None),
    ("Improper use of your report", "Credit inquiries on your report that you don't recognize"),
    ("Problem with a purchase shown on your statement",
     "Credit card company isn't resolving a dispute about a purchase on your statement"),
]


def key(rec: dict) -> str:
    return hashlib.md5(rec["complaint_id"].encode()).hexdigest()


def main(src: Path, out_root: Path) -> None:
    m = Manifest.read(src / "manifest.json")
    if m.status != "success" or m.snapshot_type != "full":
        raise SystemExit("source must be a successful full snapshot")
    hits = []
    for p in m.pages:
        hits.extend(json.loads((src / p.file).read_bytes())["hits"]["hits"])
    recs = {h["_source"]["complaint_id"]: h for h in hits}
    ordered = sorted(recs.values(), key=lambda h: key(h["_source"]))

    chosen: dict[str, dict] = {}

    def take(pred, n):
        got = 0
        for h in ordered:
            if got >= n:
                break
            if pred(h["_source"]):
                chosen[h["_source"]["complaint_id"]] = h
                got += 1

    strata = defaultdict(list)
    for h in ordered:
        s = h["_source"]
        strata[(s["date_received"][:7], s["product"])].append(h)
    for group in strata.values():
        for h in group[:4]:
            chosen[h["_source"]["complaint_id"]] = h
    for issue, sub in FRAUD_RULES:
        take(lambda s, i=issue, u=sub: s["issue"] == i and (u is None or s["sub_issue"] == u), 2)
    for field in ("company_response", "submitted_via"):
        for value in {h["_source"][field] for h in ordered}:
            take(lambda s, f=field, v=value: s[f] == v, 2)
    take(lambda s: s["timely"] == "No", 2)
    take(lambda s: s["state"] is None, 2)
    take(lambda s: s["sub_issue"] is None, 2)
    take(lambda s: s["state"] in ("PR", "GU", "VI"), 2)
    take(lambda s: s["state"] in ("AA", "AE", "AP"), 2)
    last_days = sorted({h["_source"]["date_received"][:10] for h in ordered})[-3:]
    for d in last_days:
        take(lambda s, d=d: s["date_received"].startswith(d), 1)

    sample = sorted(chosen.values(), key=lambda h: (h["sort"][0], h["sort"][1]))
    for h in sample:
        h["_source"]["zip_code"] = None
        h["_source"]["tags"] = None

    run_dir = out_root / f"extract_date={m.started_at[:10]}" / f"run_id={m.run_id}"
    run_dir.mkdir(parents=True, exist_ok=False)
    pages = []
    for n, i in enumerate(range(0, len(sample), PAGE_SIZE), start=1):
        chunk = sample[i:i + PAGE_SIZE]
        body = json.dumps({"hits": {"total": {"value": len(sample), "relation": "eq"}, "hits": chunk},
                           "_meta": {"license": "CC0", "note": "CI sample derived from run " + m.run_id}},
                          separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        name = f"page_{n:05d}.json"
        (run_dir / name).write_bytes(body)
        pages.append(PageRecord(page=n, file=name, records=len(chunk), bytes=len(body),
                                sha256=hashlib.sha256(body).hexdigest(), http_status=200, attempts=1,
                                elapsed_s=0.0, search_after=None,
                                first_complaint_id=chunk[0]["_source"]["complaint_id"],
                                last_complaint_id=chunk[-1]["_source"]["complaint_id"],
                                total_reported=len(sample)))
    dates = [h["_source"]["date_received"] for h in sample]
    Manifest(
        run_id=m.run_id, scope_name=m.scope_name, snapshot_type="full", window_start=m.window_start,
        window_end=m.window_end, endpoint="sample://derived-from-" + m.run_id, query_params=m.query_params,
        page_size=PAGE_SIZE, started_at=m.started_at, status="success", finished_at=m.finished_at,
        expected_count=len(sample), expected_count_final=len(sample), record_count=len(sample),
        unique_complaint_ids=len(sample), count_match=True, page_count=len(pages), request_count=len(pages),
        total_bytes=sum(p.bytes for p in pages), min_date_received=min(dates), max_date_received=max(dates),
        source_meta={"license": "CC0", "derived_sample_of": m.run_id}, pages=pages,
    ).write(run_dir)
    print(f"sample: {len(sample)} complaints in {len(pages)} pages -> {run_dir}")


if __name__ == "__main__":
    main(Path(sys.argv[1]), ROOT / "data" / "samples" / "cfpb")
