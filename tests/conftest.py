import json
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def tweet(id, text="hello world", user_id=1, created="Sun Nov 01 10:00:00 +0000 2026",
          lang="en", favs=0, rts=0, replies=0, quotes=0, followers=100, hashtags=(), **extra):
    t = {
        "created_at": created, "id": id, "text": text, "lang": lang, "truncated": False,
        "source": '<a href="http://twitter.com/download/android">Twitter for Android</a>',
        "user": {"id": user_id, "screen_name": f"user{user_id}", "followers_count": followers, "verified": False},
        "entities": {"hashtags": [{"text": h} for h in hashtags], "user_mentions": [], "urls": []},
        "favorite_count": favs, "retweet_count": rts, "reply_count": replies, "quote_count": quotes,
    }
    t.update(extra)
    return t


@pytest.fixture
def make_raw(tmp_path):
    """Write records (dicts or raw strings) into a dt=/hour= partition and return the base path."""
    def _make(records, dt="2026-11-01", hour="10", fname="part.json"):
        d = tmp_path / "raw" / f"dt={dt}" / f"hour={hour}"
        d.mkdir(parents=True, exist_ok=True)
        lines = [r if isinstance(r, str) else json.dumps(r) for r in records]
        (d / fname).write_text("\n".join(lines) + "\n")
        return str(tmp_path / "raw")
    return _make
