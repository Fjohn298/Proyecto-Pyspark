from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, date_format, year, month, dayofmonth, avg, sum, count, when
from pyspark.sql.types import StructType, StructField, DoubleType, TimestampType, IntegerType, StringType

# Inicializar la sesión de Spark
spark = SparkSession.builder \
    .appName("NYCTaxiETL") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.1,com.google.cloud.hadoop:hadoop-gcs:3.0.0") \
    .getOrCreate()

# Configuración para AWS S3 (si aplica)
# spark._jsc.hadoopConfiguration().set("fs.s3a.access.key", "YOUR_AWS_ACCESS_KEY")
# spark._jsc.hadoopConfiguration().set("fs.s3a.secret.key", "YOUR_AWS_SECRET_KEY")

# Ruta de los datos de entrada (asumiendo que están en S3 o GCS)
INPUT_PATH = "s3a://your-bucket-name/nyc-taxi-data/yellow_tripdata_*.csv"  # O gs://...
OUTPUT_PATH = "s3a://your-bucket-name/processed-data/nyc_taxi_trips_processed/"