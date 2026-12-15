#!/usr/bin/env python3
"""
Read the newest observation clock from the EDW.

Kept as its own module because the seed runs inside the Superset container,
which has psycopg2 and the Grocery database connection but NOT the docker socket
— so the query cannot be shelled out to the postgres container from there, and
`subprocess.run(["docker", ...])` raises FileNotFoundError inside the container.

`observed_at_max()` returns a string formatted the way the mart stores it
(timestamp without a timezone), which is what the chart filter compares against;
the endpoint rejects a string that Postgres cannot parse as a timestamp with
"date/time field value out of range", so the format has to be the EDW's own.
"""


def observed_at_max(ds_uri=None):
    """Newest `observed_at` in the mart, or None when the mart has no rows.

    None is a real answer, not an error: on a slot where the mart has never been
    built there is nothing to filter to, and the caller then creates the charts
    unfiltered rather than pinning them to a timestamp that does not exist.
    """
    import os

    import psycopg2

    uri = ds_uri or os.environ.get("GROCERY_DB_URI") or _uri_from_env()
    conn = psycopg2.connect(uri)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "select to_char(max(observed_at), 'YYYY-MM-DD HH24:MI:SS.US') "
                "from mart.mart_source_freshness"
            )
            row = cur.fetchone()
            return row[0] if row and row[0] else None
    finally:
        conn.close()


def _uri_from_env():
    """The EDW connection URI, from its one owner (`setup.py`).

    `setup.grocery_uri()` builds the `Grocery` connection every chart reads:
    the slot's POSTGRES_PASSWORD (required at use, never a published default —
    t_521f96b2) and the EDW's TLS anchor (`sslmode=verify-full&sslrootcert=
    /etc/pg/tls/ca.crt`, t_2cecee9b). Building a second, hand-rolled DSN here
    would be one more place those two can diverge, and a default password would
    authenticate with a value the repo publishes. psycopg2 accepts a plain
    `postgresql://` URI, so the SQLAlchemy driver prefix is the only difference.
    """
    import setup

    return setup.grocery_uri().replace("postgresql+psycopg2://", "postgresql://", 1)


if __name__ == "__main__":
    print(observed_at_max())