# Databricks notebook source
import os
import sys

# COMMAND ----------
dbutils.widgets.text('run_date', '')
dbutils.widgets.text('lake_account', '')
dbutils.widgets.text('skip_sql', 'false')
os.environ['LAKE_ACCOUNT'] = dbutils.widgets.get('lake_account')
run_date = dbutils.widgets.get('run_date')
assert run_date, 'run_date is required, for example 2026-11-02'
# make the repo's src folder importable (this notebook lives in <repo>/notebooks)
sys.path.insert(0, os.path.join(os.path.dirname(os.getcwd()), 'src'))
# COMMAND ----------
from common.spark import get_spark
from lakehouse.bronze import run_bronze
from lakehouse.gold import build_gold
from lakehouse.load_sql import load_gold_to_sql
from lakehouse.silver import run_silver

spark = get_spark('lakehouse')
run_bronze(spark, run_date)
run_silver(spark, run_date)
build_gold(spark)
if dbutils.widgets.get('skip_sql') != 'true':
    load_gold_to_sql(spark)
dbutils.notebook.exit('ok ' + run_date)