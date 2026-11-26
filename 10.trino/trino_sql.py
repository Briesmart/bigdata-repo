import os

import pandas as pd
import trino

CATALOG = "lakehouse"
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)
pd.set_option("display.max_colwidth", 80)

conn = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "student")),
    http_scheme="http",
    catalog=CATALOG,
)


def sql(statement):
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()
    columns = [c[0] for c in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=columns)


def show(statement, title=None):
    df = sql(statement)
    if title:
        print(f"\n=== {title}")
    print(df.to_string(index=False) if not df.empty else "(no rows)")
    return df


def explain(statement, title=None):
    if title:
        print(f"\n=== {title}")
    print(sql(statement).iloc[0, 0])
