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

# Load Trusted Tables
step_trainer_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="step_trainer_trusted"
)
accelerometer_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted"
)

# Convert to DataFrame
step_df = step_trainer_dyf.toDF()
accel_df = accelerometer_dyf.toDF()

# Join on sensorReadingTime = timestamp
ml_df = step_df.join(
    accel_df,
    step_df.sensorReadingTime == accel_df.timestamp,
    "inner"
)

# Drop duplicate timestamp column from accelerometer
ml_df = ml_df.drop("timestamp")

# Drop duplicates
ml_df = ml_df.dropDuplicates()

# Convert back to DynamicFrame
ml_dyf = DynamicFrame.fromDF(ml_df, glueContext, "ml_dyf")

# Write to S3 curated zone and update catalog
sink = glueContext.getSink(
    path="s3://stedi-project-sites/machine_learning/curated/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True,
    transformation_ctx="sink"
)

sink.setCatalogInfo(
    catalogDatabase="stedi",
    catalogTableName="machine_learning_curated"
)

sink.setFormat("json")
sink.writeFrame(ml_dyf)

# Commit Job
job.commit()