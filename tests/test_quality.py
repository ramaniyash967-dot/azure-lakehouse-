import pytest

from common.config import GOLD, path
from lakehouse.quality import check, split_valid

ORDERS = 'order_id string, customer_id string, order_purchase_timestamp string'


def test_rows_that_break_a_rule_are_split_out(spark):
    df = spark.createDataFrame([('o1', 'c1', '2017-01-01 10:00:00'), (None, 'c2', '2017-01-02 10:00:00')], ORDERS)
    good, bad = split_valid(df, 'orders')
    assert good.count() == 1 and bad.count() == 1


def test_too_many_bad_rows_fails_the_run(spark):
    df = spark.createDataFrame([(None, 'c1', 'x')], ORDERS)
    with pytest.raises(ValueError):
        check(spark, df, 'orders', '2026-01-01')


def test_rerunning_a_date_does_not_duplicate_metrics(spark):
    df = spark.createDataFrame([('o1', 'c1', 'x')], ORDERS)
    check(spark, df, 'orders', '2026-01-01')
    check(spark, df, 'orders', '2026-01-01')
    assert spark.read.format('delta').load(path(GOLD, 'ops', 'dq_results')).count() == 1