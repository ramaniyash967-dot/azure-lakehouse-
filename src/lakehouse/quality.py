from functools import reduce

from pyspark.sql import functions as F

from common.config import GOLD, QUARANTINE, path

RULES = {
    'orders': ['order_id IS NOT NULL', 'customer_id IS NOT NULL', 'order_purchase_timestamp IS NOT NULL'],
    'order_items': ['order_id IS NOT NULL', 'product_id IS NOT NULL', 'price >= 0', 'freight_value >= 0'],
    'order_payments': ['order_id IS NOT NULL', 'payment_value >= 0'],
    'order_reviews': ['order_id IS NOT NULL', 'review_score BETWEEN 1 AND 5'],
    'customers': ['customer_id IS NOT NULL'],
    'products': ['product_id IS NOT NULL'],
    'sellers': ['seller_id IS NOT NULL'],
    'category_translation': ['product_category_name IS NOT NULL'],
}
MAX_BAD_PCT = 5.0


def split_valid(df, table):
    checks = [F.coalesce(F.expr(rule), F.lit(False)) for rule in RULES[table]]
    ok = reduce(lambda a, b: a & b, checks)
    return df.filter(ok), df.filter(~ok)


def check(spark, df, table, run_date):
    good, bad = split_valid(df, table)
    total, n_bad = df.count(), bad.count()
    pct = round(100.0 * n_bad / total, 3) if total else 0.0
    if n_bad:
        (
            bad.withColumn('_dq_run_date', F.lit(run_date)).write.format('delta').mode('overwrite')
            .option('replaceWhere', f"_dq_run_date = '{run_date}'")
            .partitionBy('_dq_run_date').save(path(QUARANTINE, 'olist', table))
        )
    metrics = spark.createDataFrame(
        [(table, run_date, total, n_bad, pct)],
        'table_name string, run_date string, total long, bad long, bad_pct double'
    )
    (
        metrics.write.format('delta').mode('overwrite')
        .option('replaceWhere', f"run_date = '{run_date}' AND table_name = '{table}'")
        .save(path(GOLD, 'ops', 'dq_results'))
    )
    print('quality', table, 'bad rows:', n_bad, 'of', total)
    if pct > MAX_BAD_PCT:
        raise ValueError(f'{table}: {pct:.2f}% bad rows exceeds the {MAX_BAD_PCT:.1f}% limit')
    return good