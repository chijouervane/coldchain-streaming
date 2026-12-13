import os, shutil, glob, time
from datetime import datetime, timedelta, timezone
from pyspark.sql import SparkSession
from pipeline import aggregate, SILVER_SCHEMA

spark = SparkSession.builder.master('local[2]').config('spark.sql.session.timeZone', 'UTC').config('spark.sql.shuffle.partitions', '2').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
for d in ('/tmp/b_in', '/tmp/b_out', '/tmp/b_ck', '/tmp/b_tmp'): shutil.rmtree(d, ignore_errors=True)
os.makedirs('/tmp/b_in')
T = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

def row(i, site, city, off, src, temp=None, door=None, mx=4.0):
    alert = bool(src == 'sensor' and temp > mx)
    return (f'e{i}', site, T + timedelta(seconds=off), src, temp, door, city, mx, alert, 1000, 't', 0, i)

def deposer(rows, name):
    spark.createDataFrame(rows, SILVER_SCHEMA).coalesce(1).write.parquet('/tmp/b_tmp')
    shutil.move(glob.glob('/tmp/b_tmp/part-*.parquet')[0], f'/tmp/b_in/{name}.parquet')
    shutil.rmtree('/tmp/b_tmp')

deposer([row(1, 'S01', 'Bordeaux', 3, 'sensor', 7.0), row(2, 'S01', 'Bordeaux', 8, 'sensor', 2.0),
         row(3, 'S01', 'Bordeaux', 10, 'door', door=True), row(4, 'S01', 'Bordeaux', 14, 'door', door=False),
         row(5, 'S02', 'Lyon', 5, 'door', door=True)], 'a')

silver = spark.readStream.schema(SILVER_SCHEMA).parquet('/tmp/b_in')
q = (aggregate(silver).writeStream.format('parquet').outputMode('append')
     .option('path', '/tmp/b_out').option('checkpointLocation', '/tmp/b_ck')
     .trigger(processingTime='1 seconds').start())
time.sleep(20)
deposer([row(6, 'S03', 'Lille', 100, 'sensor', 3.0, mx=6.0)], 'b')   # fait avancer le watermark
time.sleep(25)
q.stop()

df = spark.read.parquet('/tmp/b_out').orderBy('site_id', 'window_start')
df.show(truncate=False)
print(df.dtypes)
print('clé max :', df.groupBy('site_id', 'window_start', 'window_end').count().agg({'count': 'max'}).collect()[0][0])