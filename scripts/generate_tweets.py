#!/usr/bin/env python3
"""
Synthetic Twitter (API v1.1-style) JSON log generator.

Why synthetic? The Twitter/X API is paid, and public tweet dumps can't be
redistributed. This generator produces data that *looks and misbehaves* like
real firehose logs, so the pipeline has real problems to solve:

  * nested JSON (user, entities, retweeted_status, quoted_status, extended_tweet)
  * Twitter's odd timestamp format: "Wed Nov 04 18:23:51 +0000 2026"
  * delete events ({"delete": {...}}) mixed into the stream
  * duplicate tweets (same id re-delivered later with higher engagement counts)
  * malformed / truncated JSON lines
  * missing optional fields, multiple languages, emojis

Output layout (Hive-style partitions, one JSON object per line):

    <out>/dt=2026-11-01/hour=00/tweets_000.json
    <out>/dt=2026-11-01/hour=01/tweets_000.json
    ...

Usage:
    python scripts/generate_tweets.py --out data/raw/tweets --days 3 --tweets-per-hour 400
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

# --------------------------------------------------------------------------- #
# Vocabulary
# --------------------------------------------------------------------------- #
TOPICS = {
    # hashtag: (base sentiment bias in [-1, 1], relative popularity)
    "phonelaunch": (0.35, 1.0),
    "ipl": (0.30, 1.4),
    "worldcup": (0.25, 0.9),
    "bigbillionsale": (0.10, 1.1),
    "flightdelay": (-0.65, 0.5),
    "upi": (0.15, 0.6),
    "ai": (0.20, 1.2),
    "layoffs": (-0.55, 0.4),
    "monsoon": (-0.10, 0.5),
    "bangaloretraffic": (-0.70, 0.7),
    "climatechange": (-0.20, 0.4),
    "newmusic": (0.45, 0.6),
}

POSITIVE = [
    "Absolutely love the new {t}! Best thing this year 🔥",
    "{T} is amazing, great job team 👏",
    "So happy with how {t} turned out. Brilliant!",
    "This is awesome 😍 {t} exceeded my expectations",
    "Really impressed by {t}, super smooth experience",
    "Fantastic day thanks to {t}! Can't wait for more",
    "Huge win for {t}. Proud and excited!",
]
NEGATIVE = [
    "Worst experience ever with {t}. Totally disappointed 😡",
    "{T} is a disaster, terrible and frustrating",
    "Hate how bad {t} has become. Awful.",
    "Seriously angry about {t}, this is unacceptable",
    "{T} ruined my whole day 😤 never again",
    "So sad and annoyed with {t} right now",
    "Horrible service, {t} is broken again",
]
NEUTRAL = [
    "Reading about {t} today",
    "Any updates on {t}?",
    "{T} is trending again",
    "Thread on {t} below",
    "Watching the {t} news",
    "What do you all think about {t}?",
]
HINDI = ["{t} के बारे में क्या राय है?", "आज {t} बहुत ट्रेंड कर रहा है"]

SOURCES = [
    '<a href="http://twitter.com/download/android" rel="nofollow">Twitter for Android</a>',
    '<a href="http://twitter.com/download/iphone" rel="nofollow">Twitter for iPhone</a>',
    '<a href="https://mobile.twitter.com" rel="nofollow">Twitter Web App</a>',
    '<a href="https://about.twitter.com/products/tweetdeck" rel="nofollow">TweetDeck</a>',
]

FIRST = ["arjun", "priya", "rahul", "sneha", "vikram", "ananya", "rohan", "kavya",
         "aditya", "isha", "karan", "meera", "dev", "tara", "neel", "zoya"]
LAST = ["_tech", "_tweets", "official", "_in", "codes", "_writes", "_live", "x", "_99", ""]

TW_FMT = "%a %b %d %H:%M:%S +0000 %Y"  # Twitter v1.1 created_at format


def make_users(rng: random.Random, n: int) -> list[dict]:
    users = []
    for i in range(n):
        # Heavy-tailed follower distribution (a few influencers, many small accounts)
        followers = int(rng.paretovariate(1.2) * 50)
        followers = min(followers, 5_000_000)
        users.append({
            "id": 10_000_000 + i,
            "id_str": str(10_000_000 + i),
            "screen_name": f"{rng.choice(FIRST)}{rng.choice(LAST)}{i}",
            "name": f"{rng.choice(FIRST).title()} {i}",
            "followers_count": followers,
            "friends_count": rng.randint(10, 3000),
            "verified": followers > 200_000 and rng.random() < 0.7,
            "location": rng.choice(["Bangalore", "Mumbai", "Delhi", "Pune", "", None, "India"]),
            "created_at": (datetime(2015, 1, 1, tzinfo=timezone.utc)
                           + timedelta(days=rng.randint(0, 3500))).strftime(TW_FMT),
        })
    return users


def pick_topic(rng: random.Random) -> str:
    tags, weights = list(TOPICS), [v[1] for v in TOPICS.values()]
    return rng.choices(tags, weights=weights, k=1)[0]


def make_text(rng: random.Random, tag: str) -> tuple[str, str]:
    bias = TOPICS[tag][0]
    if rng.random() < 0.06:
        return rng.choice(HINDI).format(t=f"#{tag}"), "hi"
    r = rng.random()
    p_pos = 0.33 + bias * 0.4
    p_neg = 0.33 - bias * 0.4
    if r < p_pos:
        tpl = rng.choice(POSITIVE)
    elif r < p_pos + p_neg:
        tpl = rng.choice(NEGATIVE)
    else:
        tpl = rng.choice(NEUTRAL)
    text = tpl.format(t=f"#{tag}", T=f"#{tag}")
    if rng.random() < 0.3:
        text += f" #{pick_topic(rng)}"
    return text, "en"


def hashtags_in(text: str) -> list[dict]:
    out = []
    for word in text.split():
        if word.startswith("#"):
            tag = word[1:].strip(".,!?")
            start = text.find(word)
            out.append({"text": tag, "indices": [start, start + len(word)]})
    return out


def make_tweet(rng, tweet_id, user, ts, users, recent_tweets) -> dict:
    tag = pick_topic(rng)
    text, lang = make_text(rng, tag)

    mentions = []
    if rng.random() < 0.25:
        m = rng.choice(users)
        text = f"@{m['screen_name']} {text}"
        mentions.append({"screen_name": m["screen_name"], "id": m["id"], "id_str": m["id_str"]})

    urls = []
    if rng.random() < 0.15:
        u = f"https://t.co/{rng.randrange(16**8):08x}"
        text = f"{text} {u}"
        urls.append({"url": u, "expanded_url": f"https://news.example.com/{tag}"})

    # Engagement scales with the author's reach + some luck
    reach = max(user["followers_count"], 1)
    base = rng.random() * (reach ** 0.5)
    tweet = {
        "created_at": ts.strftime(TW_FMT),
        "id": tweet_id,
        "id_str": str(tweet_id),
        "text": text[:140] + ("…" if len(text) > 140 else ""),
        "truncated": len(text) > 140,
        "source": rng.choice(SOURCES),
        "lang": lang,
        "user": user,
        "entities": {"hashtags": hashtags_in(text), "user_mentions": mentions, "urls": urls},
        "retweet_count": int(base * rng.uniform(0.0, 0.6)),
        "favorite_count": int(base * rng.uniform(0.2, 2.0)),
        "reply_count": int(base * rng.uniform(0.0, 0.2)),
        "quote_count": int(base * rng.uniform(0.0, 0.1)),
        "in_reply_to_status_id": None,
        "in_reply_to_screen_name": None,
        "is_quote_status": False,
        "geo": None,
        "place": None,
    }
    if len(text) > 140:
        tweet["extended_tweet"] = {"full_text": text}

    # Replies / retweets / quotes reference earlier tweets
    if recent_tweets:
        r = rng.random()
        parent = rng.choice(recent_tweets)
        parent = parent.get("retweeted_status", parent)  # always point at the original
        if r < 0.20:  # retweet
            tweet["retweeted_status"] = parent
            tweet["text"] = f"RT @{parent['user']['screen_name']}: {parent['text']}"[:140]
            tweet["entities"] = parent["entities"]
            tweet["lang"] = parent["lang"]
            # In v1.1, a retweet object's counts mirror the original tweet
            for k in ("retweet_count", "favorite_count"):
                tweet[k] = parent[k]
            tweet["reply_count"] = tweet["quote_count"] = 0
        elif r < 0.30:  # reply
            tweet["in_reply_to_status_id"] = parent["id"]
            tweet["in_reply_to_screen_name"] = parent["user"]["screen_name"]
        elif r < 0.35:  # quote
            tweet["is_quote_status"] = True
            tweet["quoted_status"] = {k: parent[k] for k in ("id", "id_str", "text", "user")}
    return tweet


def generate(out: Path, start: datetime, days: int, per_hour: int, n_users: int, seed: int,
             dirty_rate: float) -> dict:
    rng = random.Random(seed)
    users = make_users(rng, n_users)
    tweet_id = 1_850_000_000_000_000_000
    recent: list[dict] = []
    weights = [u["followers_count"] ** 0.3 + 1 for u in users]  # active accounts post more
    stats = {"tweets": 0, "deletes": 0, "duplicates": 0, "malformed": 0, "files": 0}

    for h in range(days * 24):
        hour_start = start + timedelta(hours=h)
        # Diurnal pattern: busier in IST evening (≈ 12:00–17:00 UTC)
        diurnal = 0.5 + 0.8 * max(0.0, 1 - abs(hour_start.hour - 14.5) / 9)
        n = int(per_hour * diurnal * rng.uniform(0.85, 1.15))
        lines = []
        for _ in range(n):
            ts = hour_start + timedelta(seconds=rng.randint(0, 3599))
            user = rng.choices(users, weights=weights)[0]
            tweet_id += rng.randint(1, 50)
            t = make_tweet(rng, tweet_id, user, ts, users, recent[-200:])
            recent.append(t)
            lines.append(json.dumps(t, ensure_ascii=False))
            stats["tweets"] += 1

            roll = rng.random()
            if roll < dirty_rate * 0.4:
                # Duplicate delivery of an older tweet with grown engagement
                old = dict(rng.choice(recent[-500:]))
                old["favorite_count"] = int(old["favorite_count"] * 1.5) + 1
                old["retweet_count"] = int(old["retweet_count"] * 1.3)
                lines.append(json.dumps(old, ensure_ascii=False))
                stats["duplicates"] += 1
            elif roll < dirty_rate * 0.7:
                old = rng.choice(recent[-500:])
                lines.append(json.dumps({"delete": {"status": {
                    "id": old["id"], "id_str": old["id_str"], "user_id": old["user"]["id"]},
                    "timestamp_ms": str(int(ts.timestamp() * 1000))}}))
                stats["deletes"] += 1
            elif roll < dirty_rate:
                good = json.dumps(t, ensure_ascii=False)
                lines.append(good[: rng.randint(10, len(good) // 2)])  # truncated write
                stats["malformed"] += 1

        part = out / f"dt={hour_start:%Y-%m-%d}" / f"hour={hour_start:%H}"
        part.mkdir(parents=True, exist_ok=True)
        (part / "tweets_000.json").write_text("\n".join(lines) + "\n", encoding="utf-8")
        stats["files"] += 1
    return stats


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default="data/raw/tweets")
    p.add_argument("--start", default="2026-11-01", help="UTC start date (YYYY-MM-DD)")
    p.add_argument("--days", type=int, default=3)
    p.add_argument("--tweets-per-hour", type=int, default=400)
    p.add_argument("--users", type=int, default=2000)
    p.add_argument("--dirty-rate", type=float, default=0.05,
                   help="fraction of extra dirty records (dupes/deletes/malformed)")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()

    start = datetime.strptime(a.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    stats = generate(Path(a.out), start, a.days, a.tweets_per_hour, a.users, a.seed, a.dirty_rate)
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
