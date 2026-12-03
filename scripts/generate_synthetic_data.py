#!/usr/bin/env python3
"""生成合成用户行为日志（JSONL），用于本地验证 Doris / Flink 链路。

数据完全随机生成，不含任何真实业务数据。
"""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCENES = ["feed_rec", "tag_rec", "related_item", "search", "detail"]
ITEM_TYPES = ["ARTICLE", "PHOTO", "VIDEO", "AUDIO", "TAG"]
PLATFORMS = [1, 2, 3]
VERSIONS = ["6.9.0", "6.10.0", "6.10.1", "6.11.0"]
FLOWS = ["hot", "tag", "related", "search", "new"]
ALGS = ["ALG_A", "ALG_B", "ALG_C"]


def build_event(rng: random.Random, ts: datetime, idx: int) -> dict:
    scene = rng.choice(SCENES)
    clicked = rng.random() < 0.2
    actions = {
        "exposed": 1,
        "click": int(clicked),
        "like": int(clicked and rng.random() < 0.25),
        "comment": int(clicked and rng.random() < 0.04),
        "collect": int(clicked and rng.random() < 0.08),
        "share": int(clicked and rng.random() < 0.03),
        "follow": int(clicked and rng.random() < 0.02),
        "play": int(clicked and rng.random() < 0.35),
        "stay": int(clicked),
        "negative": int(clicked and rng.random() < 0.02),
    }
    return {
        "eventId": f"e{idx:010d}",
        "userId": rng.randint(1, 50000),
        "itemId": f"i{rng.randint(1, 5000):06d}",
        "itemType": rng.choice(ITEM_TYPES),
        "scene": scene,
        "platform": rng.choice(PLATFORMS),
        "appVersion": rng.choice(VERSIONS),
        "recId": "" if scene in {"search", "detail"} or rng.random() < 0.1
                  else f"r{rng.randint(1, 999999):06d}",
        "pos": rng.randint(1, 20),
        "flowName": rng.choice(FLOWS),
        "algName": rng.choice(ALGS),
        "timestamp": int(ts.replace(tzinfo=timezone.utc).timestamp() * 1000),
        "attributes": {"category": rng.choice(["二次元", "摄影", "同人", "游戏"])},
        "actions": actions,
        "costTime": rng.randint(500, 60000) if clicked else 0,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--start", default="2026-11-25T00:00:00")
    parser.add_argument("--out", default="data/events.jsonl")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    start = datetime.fromisoformat(args.start)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    with out.open("w", encoding="utf-8") as f:
        for i in range(args.rows):
            day = rng.randrange(args.days)
            ts = start + timedelta(days=day, seconds=rng.randrange(86400))
            f.write(json.dumps(build_event(rng, ts, i), ensure_ascii=False) + "\n")

    print(f"wrote {args.rows} events ({args.days} days) -> {out}")


if __name__ == "__main__":
    main()
