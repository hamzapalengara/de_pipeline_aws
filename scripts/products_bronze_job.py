import sys, os, io, json
import boto3
import yaml
from pyspark.sql import functions as F, types as T
from pyspark.sql import SparkSession

def create_spark(app_name: str, configs: dict) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for k, v in configs.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def load_yaml_from_s3(s3_uri: str) -> dict:
    # s3_uri like s3://de-development-bucket/config/pipeline_config_aws.yaml
    assert s3_uri.startswith("s3://")
    _, _, bucket_and_key = s3_uri.partition("s3://")
    bucket, _, key = bucket_and_key.partition("/")
    s3 = boto3.client("s3")
    obj = s3.get_object(Bucket=bucket, Key=key)
    return yaml.safe_load(obj["Body"].read())

def main():
    # Read args (Glue passes them via sys.argv or default args). You can set this as a default argument in the Glue job:
    # --CONFIG_S3_URI s3://de-development-bucket/config/pipeline_config_aws.yaml
    args = sys.argv
    config_s3_uri = None
    for i, a in enumerate(args):
        if a == "--CONFIG_S3_URI" and i + 1 < len(args):
            config_s3_uri = args[i + 1]
    if not config_s3_uri:
        raise ValueError("Missing required arg: --CONFIG_S3_URI s3://bucket/config/pipeline_config_aws.yaml")

    cfg = load_yaml_from_s3(config_s3_uri)
    spark = create_spark(cfg["spark"]["app_name"], cfg["spark"]["configs"])

    base = cfg["paths"]["base_path"]
    landing_batch = cfg["paths"]["landing"]["batch"].replace("${paths.base_path}", base)
    bronze_products = cfg["paths"]["bronze"]["products"].replace("${paths.base_path}", base)

    schema = T.StructType([
        T.StructField("product_id", T.StringType(), True),
        T.StructField("product_name", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("sub_category", T.StringType(), True),
        T.StructField("brand", T.StringType(), True),
        T.StructField("unit_price", T.DoubleType(), True),
        T.StructField("launch_date", T.StringType(), True),
        T.StructField("is_active", T.BooleanType(), True),
    ])

    products_path = os.path.join(landing_batch, "products.csv")
    df = (spark.read.option("header", True).schema(schema).csv(products_path))

    df_bronze = (df.withColumn("ingestion_timestamp", F.current_timestamp())
                   .withColumn("source_file", F.input_file_name())
                   .withColumn("batch_date", F.current_date())
                   .withColumn("record_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in df.columns]), 256)))

    dq_valid = (F.col("product_id").isNotNull() &
                F.col("product_name").isNotNull() &
                ((F.col("unit_price").isNull()) | (F.col("unit_price") >= F.lit(0.0))))
    df_bronze = df_bronze.withColumn("dq_is_valid", dq_valid)

    (df_bronze.write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("batch_date")
        .parquet(bronze_products))

if __name__ == "__main__":
    main()