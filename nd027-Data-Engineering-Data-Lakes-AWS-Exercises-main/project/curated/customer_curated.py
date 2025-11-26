import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

# Job Initialize
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Load Trusted Sources
customer_trusted_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted"
)

accelerometer_trusted_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted"
)

# Filter customers who consented to research
customer_filtered_dyf = Filter.apply(
    frame=customer_trusted_dyf,
    f=lambda row: row["shareWithResearchAsOfDate"] is not None
)

# Keep only customers with accelerometer data
customer_df = customer_filtered_dyf.toDF()
accelerometer_df = accelerometer_trusted_dyf.toDF()

# Semi-join: keep only customers that exist in accelerometer
customers_with_accel_df = customer_df.join(
    accelerometer_df.select("user").distinct(),
    customer_df.email == accelerometer_df.user,
    "inner"
).select(customer_df["*"]).dropDuplicates()

# Convert back to DynamicFrame
customers_curated_dyf = DynamicFrame.fromDF(customers_with_accel_df, glueContext, "customers_curated_dyf")

# Write to S3 Curated Zone and update Glue Catalog
sink = glueContext.getSink(
    path="s3://stedi-project-sites/customer/curated/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="sink"
)

sink.setCatalogInfo(
    catalogDatabase="stedi",
    catalogTableName="customer_curated"
)

sink.setFormat("json")
sink.writeFrame(customers_curated_dyf)

# Commit Job
job.commit()
