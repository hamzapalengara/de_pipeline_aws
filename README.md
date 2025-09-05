de_pipeline_aws

Purpose: Hands-on, industry-aligned data engineering on AWS using Spark (Glue), S3 data lake zones, and CI/CD.

Learning objectives
- Data lake layering: landing → bronze → silver → gold.
- Config-driven pipelines: YAML paths, Spark settings, env separation.
- Spark: schemas, partitioning, idempotency, DQ flags, lineage.
- AWS runtimes: Glue Spark jobs, S3A access, CloudWatch logs.
- CI/CD: build versioned artifacts from Git and deploy to S3.

Project layout
- config/: env YAMLs (base_path = s3a://..., Spark configs)
- src/: reusable modules (transforms, validation, IO)
- scripts/: thin Glue entrypoints calling src
- .github/workflows/: CI to zip and upload job + config to S3

S3 data zones
- landing/: raw
- bronze/: enriched raw with audit + DQ (partitioned by batch_date)
- silver/: cleaned/typed (partitioned by business date)
- gold/: serving/report-ready

Running on Glue
- Script location: a plain .py driver in S3
- Attach src as --extra-py-files (zipped) or inline for simple jobs
- Default args commonly include:
  - --CONFIG_S3_URI s3://<bucket>/config/pipeline_config_aws.yaml
  - --additional-python-modules pyyaml,boto3
  - spark.jars.packages and spark.hadoop.fs.s3a.* configs

CI/CD
- On push to main: zip src + scripts → upload to s3://<bucket>/code/jobs/de_pipeline_aws/<sha>/job.zip
- Copy config to s3://<bucket>/config/
- Optionally maintain .../latest/ for dev

Practices mirrored
- Keep all rows in bronze with DQ flags; filter in silver
- Partition bronze by batch_date; silver/gold by business date
- Use dynamic partition overwrite for idempotency
- Track lineage: ingestion_timestamp, source_file, record_hash
- Code in Git; data and artifacts in S3 (versioned by commit SHA)


