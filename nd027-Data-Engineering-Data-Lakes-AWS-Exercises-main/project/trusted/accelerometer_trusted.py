import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node customer_trusted
customer_trusted_node1764107657868 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="customer_trusted_node1764107657868")

# Script generated for node accelerometer_landing
accelerometer_landing_node1764101154430 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_landing", transformation_ctx="accelerometer_landing_node1764101154430")

# Script generated for node Join
Join_node1764107704287 = Join.apply(frame1=accelerometer_landing_node1764101154430, frame2=customer_trusted_node1764107657868, keys1=["user"], keys2=["email"], transformation_ctx="Join_node1764107704287")

# Script generated for node Select Fields
SelectFields_node1764107965453 = SelectFields.apply(frame=Join_node1764107704287, paths=["user", "timestamp", "x", "y", "z"], transformation_ctx="SelectFields_node1764107965453")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SelectFields_node1764107965453, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1764101070926", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1764101256007 = glueContext.getSink(path="s3://stedi-project-sites/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1764101256007")
AmazonS3_node1764101256007.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AmazonS3_node1764101256007.setFormat("json")
AmazonS3_node1764101256007.writeFrame(SelectFields_node1764107965453)
job.commit()