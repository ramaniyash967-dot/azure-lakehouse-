import os

LANDING, BRONZE, SILVER, GOLD, QUARANTINE = 'landing', 'bronze', 'silver', 'gold', 'quarantine'
TABLES = [
    'customers', 'orders', 'order_items', 'order_payments', 'order_reviews',
    'products', 'sellers', 'category_translation'
]


def path(container, *parts):
    """abfss:// path in the cloud (LAKE_ACCOUNT set), a local folder otherwise (tests)."""
    rel = '/'.join(parts)
    account = os.getenv('LAKE_ACCOUNT')
    if account:
        return f'abfss://{container}@{account}.dfs.core.windows.net/{rel}'
    return os.path.join(os.getenv('LAKE_LOCAL_ROOT', 'data/lake'), container, rel)