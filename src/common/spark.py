import os

from pyspark.sql import SparkSession

from common.secrets import secret


def configure_storage(spark):
    host = '{}.dfs.core.windows.net'.format(os.environ['LAKE_ACCOUNT'])
    tenant = secret(spark, 'tenant-id')
    spark.conf.set('fs.azure.account.auth.type.' + host, 'OAuth')
    spark.conf.set(
        'fs.azure.account.oauth.provider.type.' + host,
        'org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider'
    )
    spark.conf.set('fs.azure.account.oauth2.client.id.' + host, secret(spark, 'sp-client-id'))
    spark.conf.set('fs.azure.account.oauth2.client.secret.' + host, secret(spark, 'sp-client-secret'))
    spark.conf.set(
        'fs.azure.account.oauth2.client.endpoint.' + host,
        f'https://login.microsoftonline.com/{tenant}/oauth2/token'
    )


def get_spark(app='lakehouse'):
    if os.getenv('DATABRICKS_RUNTIME_VERSION'):          # running on Databricks
        spark = SparkSession.builder.getOrCreate()
        configure_storage(spark)
        return spark
    from delta import configure_spark_with_delta_pip  # local development and tests
    builder = (
        SparkSession.builder.master('local[2]').appName(app)
        .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.sql.shuffle.partitions', '4')
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()