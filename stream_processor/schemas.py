from pyspark.sql.types import StructType, StructField, StringType, IntegerType, MapType, DoubleType

ENVELOPE = StructType([
    StructField('schema_version', IntegerType()), StructField('event_id', StringType()),
    StructField('equipment_id', StringType()), StructField('equipment_type', StringType()),
    StructField('timestamp', StringType()), StructField('readings', MapType(StringType(), DoubleType())),
    StructField('error_code', StringType())])
