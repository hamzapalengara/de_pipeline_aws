# AWS Glue Setup Guide

## Using YAML Configuration in AWS Glue

### The Solution: --additional-python-modules

AWS Glue now supports installing Python packages at runtime using the `--additional-python-modules` parameter. This is the **recommended approach** for production data engineering projects.

### How It Works

1. **In Glue Job Configuration:**
   ```
   --additional-python-modules pyyaml==6.0.1
   ```

2. **Your Original Script Works!**
   - Use `products_bronze_job.py` (the YAML-based version)
   - Glue installs PyYAML before running your job
   - No code changes needed

### Manual Setup in AWS Console

When creating/editing your Glue job:

1. **Go to Job Details → Advanced Properties**
2. **Add Job Parameters:**
   - Key: `--CONFIG_S3_URI`
   - Value: `s3://your-bucket/config/pipeline_config_aws.yaml`
   
3. **Add Python Libraries:**
   - Key: `--additional-python-modules`
   - Value: `pyyaml==6.0.1`

### Why Config Files Are Essential

For production DE projects, you need config files for:

- **Schema Management**: Define schemas for 100s of tables
- **Data Quality Rules**: Complex validation logic
- **Environment Settings**: Dev/Staging/Prod configurations
- **Pipeline Dependencies**: DAG definitions, job sequences
- **Business Logic**: Transformation rules, aggregations
- **Monitoring Thresholds**: SLAs, alert conditions

### Alternative Approaches

1. **JSON Config** (built-in support, no extra libraries)
2. **AWS Systems Manager Parameter Store** (for secrets)
3. **AWS Secrets Manager** (for credentials)
4. **S3 Select** (query config without loading full file)

### Best Practices

1. **Version your configs** alongside code
2. **Use environment-specific config files**
3. **Validate configs before deployment**
4. **Keep secrets separate from configs**
5. **Use schema validation (jsonschema/pydantic)**

### CI/CD Pipeline

The updated workflow now:
1. Uploads both YAML config and script
2. Sets `--additional-python-modules` automatically
3. Points to the original YAML-based script
4. Maintains versioning for rollbacks