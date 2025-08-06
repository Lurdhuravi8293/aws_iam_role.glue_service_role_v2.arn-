import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Initialize Glue Context
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Input path (update if needed)
input_path = "s3://my-wholeproject/raw-data/"

# Read CSV files
df = spark.read.option("header", True).csv(input_path)

# Sample transformation: drop rows with nulls and rename a column
clean_df = df.dropna()
clean_df = clean_df.withColumnRenamed("name", "full_name")  # Change as per your CSV

# Output path
output_path = "s3://my-wholeproject/curated-data/"

# Write as parquet
clean_df.write.mode("overwrite").parquet(output_path)

job.commit()
# End of ETL script
print("ETL job completed successfully.")