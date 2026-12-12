"""Kafka -> raw Delta -> validated Delta -> windowed Delta + local serving projection."""
import json
import os
from pathlib import Path
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener
from streamscope.store import Store
from streamscope.telemetry import validate

ROOT = os.getenv('LAKE_ROOT','/data/lakehouse')
spark = (SparkSession.builder.appName('StreamScope').config('spark.sql.session.timeZone','UTC')
         .config('spark.sql.shuffle.partitions','4')
         .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
store = Store(os.getenv('SERVING_DB','/data/serving.db'))


class Progress(StreamingQueryListener):
    def onQueryStarted(self,event):
        pass

    def onQueryTerminated(self,event):
        pass

    def onQueryIdle(self,event):
        pass

    def onQueryProgress(self,event):
        p = json.loads(event.progress.json)
        name = p.get('name') or 'unknown'
        values = {f'spark_{name}_input_rows_per_second':p.get('inputRowsPerSecond',0),
                  f'spark_{name}_batch_duration_ms':p.get('durationMs',{}).get('triggerExecution',0)}
        if name == 'bronze':
            for source in p.get('sources',[]):
                latest,end = source.get('latestOffset'),source.get('endOffset')
                if isinstance(latest,str):
                    latest = json.loads(latest)
                if isinstance(end,str):
                    end = json.loads(end)
                if isinstance(latest,dict) and isinstance(end,dict):
                    values['spark_kafka_offset_backlog'] = sum(max(0,int(offset)-int(end.get(topic,{}).get(partition,offset)))
                        for topic,partitions in latest.items() for partition,offset in partitions.items())
        store.record_progress(values)


spark.streams.addListener(Progress())

schema = T.StructType([T.StructField(name, typ) for name,typ in [
    ('schema_version',T.IntegerType()),('event_id',T.StringType()),('session_id',T.StringType()),
    ('event_time',T.DoubleType()),('stream',T.StringType()),('region',T.StringType()),
    ('cdn',T.StringType()),('cdn_node',T.StringType()),('startup_ms',T.DoubleType()),
    ('bitrate_kbps',T.DoubleType()),('play_ms',T.DoubleType()),('rebuffer_ms',T.DoubleType()),
    ('cdn_latency_ms',T.DoubleType()),('error',T.BooleanType())]])


@F.udf('string')
def invalid_reason(payload, received):
    try:
        event = json.loads(payload)
        validate(event)
        if event['event_time'] > received.timestamp()+30:
            return 'event exceeds future tolerance'
        return None
    except (ValueError,TypeError,KeyError) as exc:
        return str(exc)


def init_table(frame, name):
    path = f'{ROOT}/{name}'
    if not DeltaTable.isDeltaTable(spark,path):
        spark.createDataFrame([],frame.schema).write.format('delta').mode('errorifexists').save(path)


def append(frame, name):
    return (frame.writeStream.queryName(name).format('delta').outputMode('append')
            .option('checkpointLocation',f'{ROOT}/checkpoints/{name}').trigger(processingTime='5 seconds')
            .start(f'{ROOT}/{name}'))


raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers',os.getenv('KAFKA_BOOTSTRAP','kafka:9092'))
       .option('subscribe','playback').option('startingOffsets','earliest').option('failOnDataLoss','true').load()
       .select(F.col('value').cast('string').alias('payload'),'topic','partition','offset',F.col('timestamp').alias('received')))
init_table(raw,'bronze')
bronze = spark.readStream.format('delta').load(f'{ROOT}/bronze')
parsed = bronze.withColumn('reason',invalid_reason('payload','received'))
quarantine = parsed.filter(F.col('reason').isNotNull())
silver = (parsed.filter(F.col('reason').isNull()).select(F.from_json('payload',schema).alias('e')).select('e.*')
          .withColumn('event_ts',F.timestamp_seconds('event_time'))
          .withWatermark('event_ts','120 seconds').dropDuplicatesWithinWatermark(['event_id']))
init_table(silver,'silver')
clean = spark.readStream.format('delta').load(f'{ROOT}/silver').withWatermark('event_ts','120 seconds')
gold = (clean.groupBy(F.window('event_ts','10 seconds'),'stream','region','cdn')
        .agg(F.count('*').alias('samples'),F.sum('startup_ms').alias('startup_ms'),
             F.sum('bitrate_kbps').alias('bitrate_kbps'),F.sum('play_ms').alias('play_ms'),
             F.sum('rebuffer_ms').alias('rebuffer_ms'),F.sum('cdn_latency_ms').alias('cdn_latency_ms'),
             F.sum(F.col('error').cast('long')).alias('errors'),F.max('event_time').alias('max_event_time'))
        .select(F.col('window.start').cast('double').alias('window_start'),'stream','region','cdn',
                'samples','startup_ms','bitrate_kbps','play_ms','rebuffer_ms','cdn_latency_ms','errors','max_event_time'))
init_table(gold,'gold')


def publish(batch, batch_id):
    batch.persist()
    try:
        oldest = batch.agg(F.min('window_start')).first()[0]
        if oldest is None:
            return
        # The literal lower bound lets Delta skip files of older windows, so the merge cost
        # tracks the batch size instead of growing with the full gold history.
        condition = ' AND '.join([f't.window_start >= {float(oldest)!r}',
                                  *(f't.{c}=s.{c}' for c in ('window_start','stream','region','cdn'))])
        (DeltaTable.forPath(spark,f'{ROOT}/gold').alias('t').merge(batch.alias('s'),condition)
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        # Bounded cardinality for this demo (18 groups per window); projection is replay-safe.
        store.publish_gold(row.asDict() for row in batch.toLocalIterator())
    finally:
        batch.unpersist()


queries = [append(raw,'bronze'),append(quarantine,'quarantine'),append(silver,'silver'),
           gold.writeStream.queryName('gold').outputMode('update').foreachBatch(publish)
           .option('checkpointLocation',f'{ROOT}/checkpoints/gold').trigger(processingTime='5 seconds').start()]
spark.streams.awaitAnyTermination()
