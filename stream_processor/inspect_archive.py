import argparse
import os
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--equipment')
    parser.add_argument('--type', choices=['generator','pump','compressor','unknown'])
    parser.add_argument('--malformed', action='store_true', help='Show records with invalid JSON envelopes')
    parser.add_argument('--limit', type=int, default=20)
    args = parser.parse_args()
    spark = SparkSession.builder.master('local[1]').appName('inspect-archive').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    df = spark.read.parquet(os.getenv('PARQUET_ARCHIVE_PATH', '/data/telemetry'))
    if args.equipment:
        df = df.filter(F.col('equipment_id') == args.equipment)
    if args.type:
        df = df.filter(F.col('equipment_type') == args.type)
    if args.malformed:
        df = df.filter(F.get_json_object(F.col('raw_payload').cast('string'), '$.schema_version').isNull())
    df = df.withColumn('payload_text', F.col('raw_payload').cast('string'))
    df.printSchema()
    print(f'Archived records: {df.count()}')
    df.show(args.limit, truncate=False)
    spark.stop()


if __name__ == '__main__':
    main()
