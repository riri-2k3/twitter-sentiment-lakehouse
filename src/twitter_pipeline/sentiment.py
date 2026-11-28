"""
Sentiment scoring with VADER, distributed via a pandas (vectorised) UDF.

Why VADER?  It's a lexicon + rules model built *for social media* (handles emojis,
CAPS, "!!!", negations like "not good") and needs no GPU or model download, so it
runs on any Spark executor. Trade-off: English only and weaker on sarcasm than a
transformer. Swapping in a HuggingFace model later only changes `_score_batch`.

Why a pandas UDF and not a plain Python UDF?  A regular @udf ships rows one at a
time between the JVM and Python (pickle per row). A pandas UDF ships Arrow batches
(thousands of rows at once) -> typically several times faster.
"""
from __future__ import annotations

import sys

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType

POS_THRESHOLD = 0.05   # standard VADER cut-offs
NEG_THRESHOLD = -0.05

# Ship this module's code to executors *by value* inside the pickled UDF, so workers
# don't need `twitter_pipeline` installed (handy on Databricks, where the repo is only
# on the driver's sys.path). Executors still need `vaderSentiment` pip-installed.
try:
    from pyspark import cloudpickle
    cloudpickle.register_pickle_by_value(sys.modules[__name__])
except Exception:  # pragma: no cover - very old PySpark
    pass

_analyzer = None  # one analyzer per Python worker, created lazily on the executor


def _get_analyzer():
    global _analyzer
    if _analyzer is None:
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
        _analyzer = SentimentIntensityAnalyzer()
    return _analyzer


def _score_batch(texts: pd.Series) -> pd.Series:
    sia = _get_analyzer()
    return texts.map(lambda t: sia.polarity_scores(t)["compound"] if isinstance(t, str) and t else None)


@pandas_udf(DoubleType())
def vader_compound(texts: pd.Series) -> pd.Series:
    return _score_batch(texts)


def sentiment_label(score: Column) -> Column:
    return (F.when(score.isNull(), F.lit("unscored"))
             .when(score >= POS_THRESHOLD, F.lit("positive"))
             .when(score <= NEG_THRESHOLD, F.lit("negative"))
             .otherwise(F.lit("neutral")))
