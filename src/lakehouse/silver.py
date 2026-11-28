from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common.config import BRONZE, SILVER, TABLES, path
from lakehouse.quality import check

KEYS = {
    'customers': ['customer_id'],
    'orders': ['order_id'],
    'order_items': ['order_id', 'order_item_id'],
    'order_payments': ['order_id', 'payment_sequential'],
    'order_reviews': ['review_id', 'order_id'],
    'products': ['product_id'],
    'sellers': ['seller_id'],
    'category_translation': ['product_category_name'],
}


def clean(df, table):
    for name, dtype in df.dtypes:
        if dtype == 'string':
            df = df.withColumn(name, F.trim(F.col(name)))
    if table == 'orders':
        df = df.withColumn('order_status', F.lower(F.col('order_status')))
    return df.dropDuplicates(KEYS[table])


def merge_into_silver(spark, df, table):
    target = path(SILVER, 'olist', table)
    if not DeltaTable.isDeltaTable(spark, target):
        df.write.format('delta').save(target)
        return
    cond = ' AND '.join(f't.{k} = s.{k}' for k in KEYS[table])
    (
        DeltaTable.forPath(spark, target).alias('t')
        .merge(df.alias('s'), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_silver(spark, run_date):
    for t in TABLES:
        bronze = (
            spark.read.format('delta').load(path(BRONZE, 'olist', t))
            .filter(F.col('_run_date') == run_date)
        )
        good = check(spark, clean(bronze, t), t, run_date)
        merge_into_silver(spark, good, t)
        print('silver', t, 'merged', good.count())