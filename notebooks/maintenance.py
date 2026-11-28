# Databricks notebook source
import os
import sys

# COMMAND ----------
dbutils.widgets.text('lake_account', '')
os.environ['LAKE_ACCOUNT'] = dbutils.widgets.get('lake_account')
sys.path.insert(0, os.path.join(os.path.dirname(os.getcwd()), 'src'))
# COMMAND ----------
from common.config import TABLES, path
from common.spark import get_spark
from lakehouse.gold import GOLD_TABLES

spark = get_spark('maintenance')
for layer, names in (('silver', TABLES), ('gold', GOLD_TABLES)):
    for name in names:
        p = path(layer, 'olist', name)
        before = spark.sql(f'DESCRIBE DETAIL delta.`{p}`').collect()[0].numFiles
        spark.sql(f'OPTIMIZE delta.`{p}`')
        spark.sql(f'VACUUM delta.`{p}` RETAIN 168 HOURS')
        after = spark.sql(f'DESCRIBE DETAIL delta.`{p}`').collect()[0].numFiles
        print(layer, name, 'files:', before, '->', after)