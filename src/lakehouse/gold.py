from pyspark.sql import functions as F

from common.config import GOLD, SILVER, path

GOLD_TABLES = ['dim_customer', 'dim_product', 'dim_seller', 'dim_date', 'fact_order_items', 'agg_daily_sales']


def read_silver(spark, table):
    return spark.read.format('delta').load(path(SILVER, 'olist', table))


def build_dim_date(spark):
    days = spark.sql("SELECT explode(sequence(to_date('2016-01-01'), to_date('2018-12-31'), interval 1 day)) AS date")
    return days.select(
        F.date_format('date', 'yyyyMMdd').cast('int').alias('date_key'), 'date',
        F.year('date').alias('year'), F.month('date').alias('month'),
        F.dayofweek('date').alias('day_of_week')
    )


def build_gold(spark):
    orders, items = read_silver(spark, 'orders'), read_silver(spark, 'order_items')
    reviews = read_silver(spark, 'order_reviews')
    customers, products = read_silver(spark, 'customers'), read_silver(spark, 'products')
    sellers, trans = read_silver(spark, 'sellers'), read_silver(spark, 'category_translation')
    dim_customer = customers.select('customer_id', 'customer_unique_id', 'customer_city', 'customer_state')
    dim_product = (
        products.join(trans, 'product_category_name', 'left')
        .select(
            'product_id',
            F.coalesce('product_category_name_english', 'product_category_name').alias('category'),
            'product_weight_g'
        )
    )
    dim_seller = sellers.select('seller_id', 'seller_city', 'seller_state')
    review_avg = reviews.groupBy('order_id').agg(F.avg('review_score').alias('review_score'))
    fact = (
        items.join(orders, 'order_id')
        .join(review_avg, 'order_id', 'left')
        .select(
            'order_id', 'order_item_id', 'customer_id', 'product_id', 'seller_id',
            F.date_format(F.to_date('order_purchase_timestamp'), 'yyyyMMdd').cast('int').alias('date_key'),
            'order_status', 'price', 'freight_value', 'review_score',
            F.datediff('order_delivered_customer_date', 'order_purchase_timestamp').alias('delivery_days'),
            (F.col('order_delivered_customer_date') > F.col('order_estimated_delivery_date')).alias('is_late')
        )
    )
    agg_daily = (
        fact.filter(F.col('order_status') != 'canceled')
        .groupBy('date_key')
        .agg(
            F.countDistinct('order_id').alias('orders'), F.sum('price').alias('revenue'),
            F.avg('delivery_days').alias('avg_delivery_days')
        )
    )
    tables = {
        'dim_customer': dim_customer, 'dim_product': dim_product, 'dim_seller': dim_seller,
        'dim_date': build_dim_date(spark), 'fact_order_items': fact, 'agg_daily_sales': agg_daily
    }
    counts = {}
    for name, df in tables.items():
        (
            df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
            .save(path(GOLD, 'olist', name))
        )
        counts[name] = df.count()
        print('gold', name, counts[name])
    return counts