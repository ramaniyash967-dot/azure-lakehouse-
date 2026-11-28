from common.config import SILVER, path
from lakehouse.silver import clean, merge_into_silver

COLS = 'order_id string, customer_id string, order_status string'


def read_orders(spark):
    rows = spark.read.format('delta').load(path(SILVER, 'olist', 'orders')).collect()
    return {r.order_id: r.order_status for r in rows}


def test_merge_is_idempotent_and_updates_changed_rows(spark):
    v1 = spark.createDataFrame([('o1', 'c1', 'shipped'), ('o2', 'c2', 'shipped')], COLS)
    merge_into_silver(spark, v1, 'orders')
    merge_into_silver(spark, v1, 'orders')      # a rerun adds nothing
    v2 = spark.createDataFrame([('o1', 'c1', 'delivered'), ('o3', 'c3', 'shipped')], COLS)
    merge_into_silver(spark, v2, 'orders')      # one update, one insert
    assert read_orders(spark) == {'o1': 'delivered', 'o2': 'shipped', 'o3': 'shipped'}


def test_clean_trims_text_and_lowercases_status(spark):
    df = spark.createDataFrame([('o1 ', 'c1', ' DELIVERED')], COLS)
    row = clean(df, 'orders').collect()[0]
    assert (row.order_id, row.order_status) == ('o1', 'delivered')