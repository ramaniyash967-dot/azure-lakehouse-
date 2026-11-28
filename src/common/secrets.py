import os


def secret(spark, key):
    """Read from the Databricks secret scope 'lakehouse'; fall back to an environment variable locally."""
    try:
        from pyspark.dbutils import DBUtils
        return DBUtils(spark).secrets.get(scope='lakehouse', key=key)
    except ImportError:
        return os.environ[key.upper().replace('-', '_')]