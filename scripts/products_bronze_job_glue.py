import sys
import json
from datetime import datetime
import boto3
from pyspark.sql import functions as F, types as T
from pyspark.context import SparkContext
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

def create_glue_context():
    """Create Glue context with proper configuration"""
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    spark.sparkContext.setLogLevel("WARN")
    job = Job(glueContext)
    return glueContext, spark, job

def process_products(spark, args):
    """Process products data from landing to bronze"""
    
    # Build paths from arguments
    base_path = args['BASE_PATH']
    landing_batch = f"{base_path}/landing/batch"
    bronze_products = f"{base_path}/bronze/products"
    
    # Define schema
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
    
    # Read data
    products_path = f"{landing_batch}/products.csv"
    print(f"Reading data from: {products_path}")
    df = spark.read.option("header", True).schema(schema).csv(products_path)
    
    # Add metadata columns
    df_bronze = (df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("batch_date", F.current_date())
        .withColumn("record_hash", F.sha2(
            F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) 
                               for c in df.columns]), 256))
    )
    
    # Data quality validation
    dq_valid = (
        F.col("product_id").isNotNull() &
        F.col("product_name").isNotNull() &
        ((F.col("unit_price").isNull()) | (F.col("unit_price") >= F.lit(0.0)))
    )
    df_bronze = df_bronze.withColumn("dq_is_valid", dq_valid)
    
    # Add metrics
    total_records = df_bronze.count()
    valid_records = df_bronze.filter(F.col("dq_is_valid") == True).count()
    invalid_records = total_records - valid_records
    
    print(f"Processing metrics:")
    print(f"  Total records: {total_records}")
    print(f"  Valid records: {valid_records}")
    print(f"  Invalid records: {invalid_records}")
    
    # Write to bronze layer
    print(f"Writing data to: {bronze_products}")
    (df_bronze.write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("batch_date")
        .parquet(bronze_products))
    
    return {
        "total_records": total_records,
        "valid_records": valid_records,
        "invalid_records": invalid_records
    }

def main():
    """Main entry point for Glue job"""
    
    # Required parameters
    required_params = ['JOB_NAME', 'BASE_PATH']
    
    # Optional parameters with defaults
    optional_params = ['ENVIRONMENT']
    
    # Get all parameters
    args = getResolvedOptions(sys.argv, required_params)
    
    # Try to get optional parameters
    try:
        optional_args = getResolvedOptions(sys.argv, optional_params)
        args.update(optional_args)
    except:
        args['ENVIRONMENT'] = 'dev'  # Default environment
    
    print(f"Starting Glue job: {args['JOB_NAME']}")
    print(f"Environment: {args.get('ENVIRONMENT', 'dev')}")
    print(f"Base path: {args['BASE_PATH']}")
    
    try:
        # Initialize Glue context
        glueContext, spark, job = create_glue_context()
        
        # Configure Spark for S3
        spark.conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        spark.conf.set("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        spark.conf.set("spark.hadoop.fs.s3a.fast.upload", "true")
        spark.conf.set("spark.hadoop.fs.s3a.path.style.access", "true")
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        
        # Initialize job
        job.init(args['JOB_NAME'], args)
        
        # Process data
        metrics = process_products(spark, args)
        
        # Log metrics to CloudWatch
        print(json.dumps({
            "job_name": args['JOB_NAME'],
            "environment": args.get('ENVIRONMENT', 'dev'),
            "timestamp": datetime.now().isoformat(),
            "metrics": metrics
        }))
        
        # Commit job
        job.commit()
        print("Job completed successfully")
        
    except Exception as e:
        print(f"Job failed with error: {str(e)}")
        raise

if __name__ == "__main__":
    main()