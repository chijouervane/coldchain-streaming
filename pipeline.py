import argparse, json, pathlib, time
from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA=T.StructType([T.StructField(n,t) for n,t in [('schema_version',T.IntegerType()),('event_id',T.StringType()),('site_id',T.StringType()),('event_time',T.StringType()),('temp_c',T.DoubleType()),('device_id',T.StringType()),('door_open',T.BooleanType()),('door_id',T.StringType())]])
SILVER_SCHEMA='event_id string, site_id string, event_time timestamp, source string, temp_c double, door_open boolean, city string, max_temp_c double, alert boolean, event_age_ms long, topic string, partition int, offset long'

def kafka(spark, cap):
    return (spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092').option('subscribe','coldchain.sensors,coldchain.doors').option('startingOffsets','earliest').option('maxOffsetsPerTrigger',cap).load().select(F.col('key').cast('string').alias('key'),F.col('value').cast('string').alias('raw'), 'topic','partition','offset',F.col('timestamp').alias('kafka_time')))

def classify(raw, sites):
    # Le référentiel doit avoir exactement une ligne par site_id
    assert sites.count() == sites.select('site_id').distinct().count(), 'sites.csv: site_id dupliqué'
    # A. Parsing
    p = (raw.withColumn('e', F.from_json('raw', SCHEMA))
            .select('raw', 'topic', 'partition', 'offset', 'kafka_time', 'e.*')
            .withColumn('event_time', F.try_to_timestamp('event_time'))
            .withColumn('source', F.when(F.col('topic') == 'coldchain.sensors', 'sensor').otherwise('door')))
    # B. Jointure left avec le référentiel (known = site reconnu)
    ref = F.broadcast(sites.withColumn('known', F.lit(True)))
    j = p.join(ref, 'site_id', 'left')
    # C. Règles dans l'ordre : la première qui correspond gagne
    sensor_bad = (F.col('device_id').isNull() | F.col('temp_c').isNull() | F.isnan('temp_c')
                  | (F.col('temp_c') < -50) | (F.col('temp_c') > 60))
    door_bad = F.col('door_id').isNull() | F.col('door_open').isNull()
    reason = (F.when(F.col('event_id').isNull(), 'missing_id_or_invalid_json')
               .when(F.col('schema_version').isNull() | (F.col('schema_version') != 1), 'schema_version')
               .when(F.col('event_time').isNull(), 'invalid_timestamp')
               .when(F.col('known').isNull(), 'unknown_site')
               .when((F.col('source') == 'sensor') & sensor_bad, 'invalid_sensor')
               .when((F.col('source') == 'door') & door_bad, 'invalid_door'))
    return j.withColumn('reason', reason).drop('known')

def clean(classified):
    # A. Filtre + déduplication par ID métier (état conservé 30 s après le watermark)
    valid = classified.filter(F.col('reason').isNull())
    dedup = valid.withWatermark('event_time', '30 seconds').dropDuplicatesWithinWatermark(['event_id'])
    # B. Normalisation et enrichissement
    out = (dedup
        .withColumn('alert', F.coalesce((F.col('source') == 'sensor') & (F.col('temp_c') > F.col('max_temp_c')), F.lit(False)))
        .withColumn('temp_c', F.when(F.col('source') == 'sensor', F.col('temp_c')))
        .withColumn('door_open', F.when(F.col('source') == 'door', F.col('door_open')))
        .withColumn('event_age_ms', ((F.current_timestamp().cast('double') - F.col('event_time').cast('double')) * 1000).cast('long')))
    # C. Contrat de sortie : ordre exact de SILVER_SCHEMA
    return out.select('event_id', 'site_id', 'event_time', 'source', 'temp_c', 'door_open', 'city',
                      'max_temp_c', 'alert', 'event_age_ms', 'topic', 'partition', 'offset')

def aggregate(silver):
    w = (silver.withWatermark('event_time', '15 seconds')
         .groupBy(F.window('event_time', '20 seconds'), 'site_id', 'city')
         .agg(F.count('*').alias('events'),
              F.count('temp_c').alias('sensor_count'),
              F.avg('temp_c').alias('avg_temp_c'),
              F.max('temp_c').alias('max_temp_c'),
              F.sum(F.when(F.col('door_open'), 1).otherwise(0)).alias('door_opens'),
              F.sum(F.when(F.col('alert'), 1).otherwise(0)).alias('alerts')))
    return w.select(F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'),
                    'site_id', 'city', 'events', 'sensor_count', 'avg_temp_c', 'max_temp_c', 'door_opens', 'alerts')

def aggregate_sliding(silver):
    w = (silver.withWatermark('event_time', '15 seconds')
         .groupBy(F.window('event_time', '60 seconds', '20 seconds'), 'site_id', 'city')
         .agg(F.count('*').alias('events'),
              F.count('temp_c').alias('sensor_count'),
              F.avg('temp_c').alias('avg_temp_c'),
              F.max('temp_c').alias('max_temp_c'),
              F.sum(F.when(F.col('door_open'), 1).otherwise(0)).alias('door_opens'),
              F.sum(F.when(F.col('alert'), 1).otherwise(0)).alias('alerts'),
              F.count('door_open').alias('door_count'),
              F.max(F.when(F.col('temp_c').isNotNull(), F.greatest(F.col('temp_c') - F.col('max_temp_c'), F.lit(0.0)))).alias('max_excess_c')))
    return w.select(F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'),
                    'site_id', 'city', 'events', 'sensor_count', 'avg_temp_c', 'max_temp_c', 'door_opens', 'alerts',
                    'door_count',
                    F.when(F.col('sensor_count') > 0, F.col('alerts') / F.col('sensor_count')).alias('alert_rate'),
                    'max_excess_c')

def sink(df,name,trigger):
    return (df.writeStream.queryName(name).format('parquet').outputMode('append').option('path',f'output/{name}').option('checkpointLocation',f'checkpoints/{name}').trigger(processingTime=f'{trigger} seconds').start())

def main():
    p=argparse.ArgumentParser(); p.add_argument('--stage',choices=['bronze','quality','gold','all','sliding','goldplus','all_plus'],default='bronze'); p.add_argument('--trigger',type=int,default=5); p.add_argument('--cap',type=int,default=10000); p.add_argument('--shuffle',type=int,default=4); a=p.parse_args()
    spark=(SparkSession.builder.appName('ColdChain').master('local[2]').config('spark.jars.packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3').config('spark.sql.shuffle.partitions',a.shuffle).config('spark.sql.session.timeZone','UTC').config('spark.driver.memory','2g').getOrCreate()); spark.sparkContext.setLogLevel('WARN')
    queries=[]; seen={}; pathlib.Path('metrics').mkdir(exist_ok=True)
    try:
        if a.stage in ('bronze','all','all_plus'): queries.append(sink(kafka(spark,a.cap).withColumn('processed_at',F.current_timestamp()),'bronze',a.trigger))
        if a.stage in ('quality','all','all_plus'):
            sites=spark.read.option('header',True).schema('site_id string, city string, max_temp_c double').csv('data/sites.csv')
            c=classify(kafka(spark,a.cap),sites)
            queries.append(sink(c.filter(F.col('reason').isNotNull()).select('raw','topic','partition','offset','kafka_time','reason'),'rejects',a.trigger))
            queries.append(sink(clean(c),'silver',a.trigger))
        if a.stage in ('gold','all','goldplus','all_plus','sliding'):
            pathlib.Path('output/silver').mkdir(parents=True,exist_ok=True)
            silver=spark.readStream.schema(SILVER_SCHEMA).parquet('output/silver')
            if a.stage in ('gold','all','goldplus','all_plus'): queries.append(sink(aggregate(silver),'gold',a.trigger))
            if a.stage in ('sliding','goldplus','all_plus'): queries.append(sink(aggregate_sliding(silver),'gold_sliding',a.trigger))
        while True:
            for q in queries:
                if not q.isActive: raise RuntimeError(f'{q.name} stopped: {q.exception()}')
                for progress in q.recentProgress:
                    batch=progress['batchId']
                    # Un trigger à vide porte l'id du lot suivant : on sépare le lot actif du lot à vide, sinon le vrai lot est ignoré
                    cle=(batch,progress['numInputRows']>0)
                    if cle in seen.setdefault(q.name,set()): continue
                    seen[q.name].add(cle)
                    with open(f'metrics/{q.name}.jsonl','a') as f: f.write(json.dumps(progress)+'\n')
                    print(q.name,batch,'rows',progress['numInputRows'],'rate',round(progress['processedRowsPerSecond'],1),'duration',progress['durationMs'])
            time.sleep(2)
    except KeyboardInterrupt: pass
    finally:
        for q in queries: q.stop()
        spark.stop()
if __name__=='__main__': main()

