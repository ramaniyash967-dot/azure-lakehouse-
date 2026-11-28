from datetime import datetime

from lakehouse.gold import build_dim_date, build_gold
from lakehouse.silver import merge_into_silver


def test_dim_date_has_every_day_from_2016_to_2018(spark):
    assert build_dim_date(spark).count() == 1096


def test_fact_has_one_row_per_order_item(spark):
    def put(table, ddl, rows):
        merge_into_silver(spark, spark.createDataFrame(rows, ddl), table)

    put('orders', 'order_id string, customer_id string, order_status string, order_purchase_timestamp timestamp, '
                  'order_delivered_customer_date timestamp, order_estimated_delivery_date timestamp',
        [('o1', 'c1', 'delivered', datetime(2017, 1, 1), datetime(2017, 1, 5), datetime(2017, 1, 10))])
    put('order_items', 'order_id string, order_item_id int, product_id string, seller_id string, price double, freight_value double',
        [('o1', 1, 'p1', 's1', 10.0, 2.0), ('o1', 2, 'p2', 's1', 5.0, 1.0)])
    put('order_reviews', 'review_id string, order_id string, review_score int', [('r1', 'o1', 5)])
    put('customers', 'customer_id string, customer_unique_id string, customer_city string, customer_state string',
        [('c1', 'u1', 'sao paulo', 'SP')])
    put('products', 'product_id string, product_category_name string, product_weight_g double',
        [('p1', 'cama', 100.0), ('p2', 'mesa', 200.0)])
    put('sellers', 'seller_id string, seller_city string, seller_state string', [('s1', 'rio', 'RJ')])
    put('category_translation', 'product_category_name string, product_category_name_english string', [('cama', 'bed')])
    counts = build_gold(spark)
    assert counts['fact_order_items'] == 2
    assert counts['dim_product'] == 2