import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col

# initialize
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Load sources
step_trainer_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="step_trainer_landing"
)
customer_curated_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_curated"
)

# Convert DynamicFrames to DataFrames for optimized Spark processing
step_trainer_df = step_trainer_dyf.toDF()
customer_curated_df = customer_curated_dyf.toDF()

# Join Step Trainer with Customer Curated
joined_df = step_trainer_df.join(
    customer_curated_df,
    step_trainer_df["serialnumber"] == customer_curated_df["serialnumber"],
    "inner"
)

# Drop duplicates
joined_df = joined_df.drop(customer_curated_df["serialnumber"])

# Drop unnecessary customer fields
columns_to_drop = [
    "z", "birthday", "sharewithpublicasofdate", "sharewithresearchasofdate",
    "registrationdate", "customername", "user", "y", "sharewithfriendsasofdate",
    "x", "timestamp", "email", "phone", "lastupdatedate"
]

columns_to_keep = [c for c in joined_df.columns if c not in columns_to_drop]
clean_df = joined_df.select(columns_to_keep)

# Drop duplicates
clean_df = clean_df.dropDuplicates()

# Convert back to DynamicFrame for Glue catalog
clean_dyf = DynamicFrame.fromDF(clean_df, glueContext, "clean_dyf")

# Apply Data Quality Rules
DEFAULT_DATA_QUALITY_RULESET = """
Rules = [
    ColumnCount > 0
]
"""

EvaluateDataQuality().process_rows(
    frame=clean_dyf,
    ruleset=DEFAULT_DATA_QUALITY_RULESET,
    publishing_options={
        "dataQualityEvaluationContext": "dq_ctx",
        "enableDataQualityResultsPublishing": True
    },
    additional_options={
        "dataQualityResultsPublishing.strategy": "BEST_EFFORT",
        "observations.scope": "ALL"
    }
)

# Write to S3 Trusted Zone & Update Glue Catalog
sink = glueContext.getSink(
    path="s3://stedi-project-sites/step_trainer/trusted/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True
)

sink.setCatalogInfo(
    catalogDatabase="stedi",
    catalogTableName="step_trainer_trusted"
)

sink.setFormat("json")
sink.writeFrame(clean_dyf)

# Commit job
job.commit()