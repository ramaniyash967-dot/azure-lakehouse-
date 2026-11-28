from common.config import GOLD, path
from common.secrets import secret
from lakehouse.gold import GOLD_TABLES


def load_gold_to_sql(spark):
    url = secret(spark, 'sql-jdbc-url')
    user, password = secret(spark, 'sql-user'), secret(spark, 'sql-password')
    for name in GOLD_TABLES:
        df = spark.read.format('delta').load(path(GOLD, 'olist', name))
        (
            df.write.format('jdbc')
            .option('url', url).option('dbtable', 'dw.' + name)
            .option('user', user).option('password', password)
            .option('truncate', 'true')
            .mode('overwrite').save()
        )
        print('loaded dw.' + name)