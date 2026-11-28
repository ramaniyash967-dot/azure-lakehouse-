from pyspark.sql import functions as F

from common.config import BRONZE, LANDING, TABLES, path


def run_bronze(spark, run_date):
    counts = {}
    for t in TABLES:
        df = (
            spark.read.parquet(path(LANDING, 'olist', t, 'run_date=' + run_date))
            .withColumn('_run_date', F.lit(run_date))
            .withColumn('_ingested_at', F.current_timestamp())
        )
        (
            df.write.format('delta').mode('overwrite')
            .option('replaceWhere', f"_run_date = '{run_date}'")
            .partitionBy('_run_date')
            .save(path(BRONZE, 'olist', t))
        )
        counts[t] = df.count()
        print('bronze', t, counts[t])
    return counts