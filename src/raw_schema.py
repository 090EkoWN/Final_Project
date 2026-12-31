from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType)

# Kontrak data Role 1 -> Role 2: satu kolom per field hasil flatten(), tipe eksplisit.
# nullable=True di semua kolom: keputusan valid atau ditolak dibuat oleh quality gate
# (Role 2), bukan oleh Spark saat membaca data.
RAW_SCHEMA = StructType([
    StructField("id",             StringType(),    True),
    StructField("magnitude",      DoubleType(),    True),
    StructField("place",          StringType(),    True),
    StructField("event_time",     TimestampType(), True),
    StructField("longitude",      DoubleType(),    True),
    StructField("latitude",       DoubleType(),    True),
    StructField("depth_km",       DoubleType(),    True),
    StructField("magnitude_type", StringType(),    True),
    StructField("alert",          StringType(),    True),
    StructField("tsunami",        IntegerType(),   True),
    StructField("significance",   IntegerType(),   True),
    StructField("event_type",     StringType(),    True),
    StructField("status",         StringType(),    True),
    StructField("net",            StringType(),    True),
    StructField("felt",           IntegerType(),   True),
    StructField("cdi",            DoubleType(),    True),
    StructField("mmi",            DoubleType(),    True),
    StructField("nst",            IntegerType(),   True),
    StructField("gap",            DoubleType(),    True),
    StructField("rms",            DoubleType(),    True),
    StructField("updated_time",   TimestampType(), True),
])
