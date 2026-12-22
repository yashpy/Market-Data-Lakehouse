"""Symbol recommendations from clickstream behavior: item-item collaborative filtering.

1. Score each (user, symbol) by summed event weights, damped with ln(1 + x).
2. Similarity between two symbols is the cosine of their user-score vectors.
3. A candidate's score is the similarity-weighted sum over everything the user touched.
4. Symbols the user already purchased are excluded.

Plain SQL over the curated table, so redelivered events cannot inflate a score.
"""

from __future__ import annotations

TARGET = "mart_user_recommendations"
POPULAR = "mart_popular_symbols"


def build(con, source: str = "fct_clickstream_events", top_n: int = 20) -> None:
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE user_symbol AS
        SELECT user_id, properties->>'symbol' AS symbol,
               ln(1 + SUM(CASE event_type
                   WHEN 'purchase' THEN 5 WHEN 'add_to_cart' THEN 3
                   WHEN 'click' THEN 2 ELSE 1 END)) AS score,
               BOOL_OR(event_type = 'purchase') AS owned
        FROM {source}
        WHERE properties->>'symbol' IS NOT NULL
        GROUP BY ALL
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {TARGET} AS
        WITH norms AS (
            SELECT symbol, sqrt(SUM(score * score)) AS norm FROM user_symbol GROUP BY symbol
        ),
        sim AS (
            SELECT a.symbol AS seen, b.symbol AS candidate,
                   SUM(a.score * b.score) / ANY_VALUE(na.norm * nb.norm) AS cosine
            FROM user_symbol a
            JOIN user_symbol b ON a.user_id = b.user_id AND a.symbol <> b.symbol
            JOIN norms na ON na.symbol = a.symbol
            JOIN norms nb ON nb.symbol = b.symbol
            GROUP BY a.symbol, b.symbol
        ),
        scored AS (
            SELECT u.user_id, s.candidate AS symbol, SUM(u.score * s.cosine) AS score
            FROM user_symbol u JOIN sim s ON s.seen = u.symbol
            GROUP BY ALL
        )
        SELECT c.user_id, c.symbol, c.score,
               ROW_NUMBER() OVER (PARTITION BY c.user_id ORDER BY c.score DESC, c.symbol) AS rank
        FROM scored c
        LEFT JOIN user_symbol o ON o.user_id = c.user_id AND o.symbol = c.symbol AND o.owned
        WHERE o.symbol IS NULL
        QUALIFY rank <= {int(top_n)}
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {POPULAR} AS
        SELECT symbol, SUM(score) AS score FROM user_symbol
        GROUP BY symbol ORDER BY score DESC, symbol LIMIT {int(top_n)}
        """
    )
