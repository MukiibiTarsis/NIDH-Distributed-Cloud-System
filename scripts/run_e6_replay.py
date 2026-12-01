import argparse
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description="NIDH E6-A replay test")
    parser.add_argument("--execute", action="store_true", help="Actually send replay requests")
    args = parser.parse_args()

    source = Path("artifacts/m4/e6/replay/selected_batches.jsonl")
    evidence = Path("artifacts/m4/e6/replay/replay_results.jsonl")
    batches = [json.loads(line) for line in source.open(encoding="utf-8")]
    ids = [record["record_id"] for batch in batches for record in batch["records"]]
    assert len(batches) == 55 and len({b["batch_id"] for b in batches}) == 55
    assert len(ids) == len(set(ids)) == 550
    print("Validated:", len(batches), "batches and", len(ids), "records")
    if not args.execute:
        print("DRY RUN: no requests submitted")
        return
    assert not evidence.exists(), "Replay evidence already exists; refusing to overwrite"
    with evidence.open("x", encoding="utf-8") as output:
        for index, batch in enumerate(batches, 1):
            body = json.dumps(batch, separators=(",", ":")).encode("utf-8")
            request = urllib.request.Request("http://localhost:8000/batches", data=body, headers={"Content-Type": "application/json"}, method="POST")
            started = time.perf_counter()
            try:
                with urllib.request.urlopen(request, timeout=20) as response:
                    status = response.status
                    content = response.read().decode("utf-8")
            except urllib.error.HTTPError as exc:
                status = exc.code
                content = exc.read().decode("utf-8", errors="replace")
            except Exception as exc:
                status = None
                content = repr(exc)
            try:
                result = json.loads(content)
            except (ValueError, TypeError):
                result = {}
            accepted = status == 200 and result.get("acknowledged") is True and result.get("batch_id") == batch["batch_id"]
            event = {"timestamp": datetime.now(timezone.utc).isoformat(), "batch_id": batch["batch_id"], "record_ids": [r["record_id"] for r in batch["records"]], "http_status": status, "acknowledged": accepted, "latency_ms": round((time.perf_counter()-started)*1000, 3), "response": content}
            output.write(json.dumps(event) + "\n")
            output.flush()
            print(f"{index}/55: HTTP {status}, acknowledged={accepted}")
            if not accepted:
                print("Stopped after an unsuccessful or uncertain acknowledgement")
                break
    print("Replay evidence:", evidence)


if __name__ == "__main__":
    main()
