from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("Scadaponics-Dependency-Check")
    .getOrCreate()
)

print("\n=== SPARK VERSION ===")
print(spark.version)

classes = [
    "org.apache.spark.sql.kafka010.KafkaSourceProvider",
    "org.apache.iceberg.spark.SparkCatalog",
    "org.apache.iceberg.aws.s3.S3FileIO"
]

print("\n=== INTEGRATION CHECK ===")

loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()

for name in classes:
    loader.loadClass(name)
    print(f"OK: {name}")

spark.stop()
