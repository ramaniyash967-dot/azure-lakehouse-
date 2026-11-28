import argparse
import os

import pandas as pd
from sqlalchemy import create_engine, text

RAW = 'data/raw/olist'
CUTOFFS = {1: '2017-06-30', 2: '2017-12-31', 3: '2018-12-31'}
FILES = {
    'customers': 'olist_customers_dataset.csv',
    'orders': 'olist_orders_dataset.csv',
    'order_items': 'olist_order_items_dataset.csv',
    'order_payments': 'olist_order_payments_dataset.csv',
    'order_reviews': 'olist_order_reviews_dataset.csv',
    'products': 'olist_products_dataset.csv',
    'sellers': 'olist_sellers_dataset.csv',
    'category_translation': 'product_category_name_translation.csv',
}
DATES = {
    'orders': ['order_purchase_timestamp', 'order_approved_at', 'order_delivered_carrier_date',
               'order_delivered_customer_date', 'order_estimated_delivery_date'],
    'order_items': ['shipping_limit_date'],
    'order_reviews': ['review_creation_date', 'review_answer_timestamp'],
}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--batch', type=int, choices=[1, 2, 3], required=True)
    args = ap.parse_args()

    tables = {t: pd.read_csv(os.path.join(RAW, f), parse_dates=DATES.get(t, [])) for t, f in FILES.items()}
    for t, df in tables.items():
        print(t, list(df.columns))

    cutoff = pd.Timestamp(CUTOFFS[args.batch]) + pd.Timedelta(days=1)
    orders = tables['orders']
    orders = orders[orders['order_purchase_timestamp'] < cutoff].copy()
    if args.batch >= 2:
        flip = orders[orders['order_status'] == 'delivered'].sample(50, random_state=7).index
        orders.loc[flip, 'order_status'] = 'canceled'
    tables['orders'] = orders

    ids = set(orders['order_id'])
    for t in ('order_items', 'order_payments', 'order_reviews'):
        tables[t] = tables[t][tables[t]['order_id'].isin(ids)]

    engine = create_engine(os.environ['SQL_URL'], fast_executemany=True)
    with engine.begin() as con:
        for schema in ('src', 'dw'):
            con.execute(text(f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{schema}') EXEC('CREATE SCHEMA {schema}')"))

    for t, df in tables.items():
        df.to_sql(t, engine, schema='src', if_exists='replace', index=False, chunksize=1000)
        print('loaded', t, len(df))

if __name__ == '__main__':
    main()