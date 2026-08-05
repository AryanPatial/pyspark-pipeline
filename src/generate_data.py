"""
Generate raw, messy event logs to feed the Spark pipeline.

Deliberately imperfect so the pipeline has real work to do:
  * some null user_ids and malformed rows
  * duplicate events (at-least-once delivery, like a real event stream)
  * mixed casing / whitespace in categorical fields
  * a few out-of-range values

Writes newline-delimited JSON, partitioned by date, which is what a Spark job
would actually read from cloud storage.
"""
import json
import random
from pathlib import Path
from datetime import datetime, timedelta

random.seed(42)

EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "search", "login", "logout"]
COUNTRIES = ["US", "us", " US ", "CA", "GB", "IN", "de", None]
DEVICES = ["mobile", "Mobile", "desktop", "DESKTOP", "tablet", ""]


def make_event(user_pool: list[int], day: datetime) -> dict:
    et = random.choice(EVENT_TYPES)
    ts = day + timedelta(seconds=random.randint(0, 86_399))
    ev = {
        "event_id": f"evt_{random.randint(1, 10_000_000)}",
        "user_id": random.choice(user_pool + [None] * 2),  # ~some nulls
        "event_type": et,
        "event_ts": ts.isoformat(),
        "country": random.choice(COUNTRIES),
        "device": random.choice(DEVICES),
        "revenue": round(random.uniform(5, 300), 2) if et == "purchase" else 0.0,
        "session_id": f"sess_{random.randint(1, 500_000)}",
    }
    # inject a few out-of-range revenues (data quality target)
    if et == "purchase" and random.random() < 0.02:
        ev["revenue"] = -abs(ev["revenue"])
    return ev


def generate(n_days: int = 3, events_per_day: int = 20_000,
             out_dir: str = "data/raw") -> None:
    users = list(range(1, 5001))
    base = datetime(2024, 6, 1)
    for d in range(n_days):
        day = base + timedelta(days=d)
        rows = [make_event(users, day) for _ in range(events_per_day)]
        # duplicate ~3% of rows (at-least-once delivery)
        dupes = random.sample(rows, int(events_per_day * 0.03))
        rows.extend(dupes)
        random.shuffle(rows)

        part_dir = Path(out_dir) / f"dt={day.strftime('%Y-%m-%d')}"
        part_dir.mkdir(parents=True, exist_ok=True)
        with open(part_dir / "events.json", "w") as f:
            for r in rows:
                f.write(json.dumps(r) + "\n")
    total = n_days * events_per_day
    print(f"Wrote ~{total:,} events (+3% dupes) across {n_days} daily partitions "
          f"under {out_dir}/")


if __name__ == "__main__":
    generate()
