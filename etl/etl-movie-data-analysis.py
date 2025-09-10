import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsgluedq.transforms import EvaluateDataQuality
import concurrent.futures
import re

class GroupFilter:
      def __init__(self, name, filters):
        self.name = name
        self.filters = filters

def apply_group_filter(source_DyF, group):
    return(Filter.apply(frame = source_DyF, f = group.filters))

def threadedRoute(glue_ctx, source_DyF, group_filters) -> DynamicFrameCollection:
    dynamic_frames = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        future_to_filter = {executor.submit(apply_group_filter, source_DyF, gf): gf for gf in group_filters}
        for future in concurrent.futures.as_completed(future_to_filter):
            gf = future_to_filter[future]
            if future.exception() is not None:
                print('%r generated an exception: %s' % (gf, future.exception()))
            else:
                dynamic_frames[gf.name] = future.result()
    return DynamicFrameCollection(dynamic_frames, glue_ctx)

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

# Script generated for node s3_data_source
s3_data_source_node1757410805877 = glueContext.create_dynamic_frame.from_catalog(database="quality_movie_data_analysis", table_name="input_data", transformation_ctx="s3_data_source_node1757410805877")

# Script generated for node Evaluate Data Quality
EvaluateDataQuality_node1757410878077_ruleset = """
    # Example rules: Completeness "colA" between 0.4 and 0.8, ColumnCount > 10
    Rules = [
        IsComplete "imdb_rating",
        ColumnValues "imdb_rating" between 8.5 and 10.3
    ]
"""

EvaluateDataQuality_node1757410878077 = EvaluateDataQuality().process_rows(frame=s3_data_source_node1757410805877, ruleset=EvaluateDataQuality_node1757410878077_ruleset, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1757410878077", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True}, additional_options={"observations.scope":"ALL","performanceTuning.caching":"CACHE_NOTHING"})

# Script generated for node ruleOutcomes
ruleOutcomes_node1757410947236 = SelectFromCollection.apply(dfc=EvaluateDataQuality_node1757410878077, key="ruleOutcomes", transformation_ctx="ruleOutcomes_node1757410947236")

# Script generated for node rowLevelOutcomes
rowLevelOutcomes_node1757410943544 = SelectFromCollection.apply(dfc=EvaluateDataQuality_node1757410878077, key="rowLevelOutcomes", transformation_ctx="rowLevelOutcomes_node1757410943544")

# Script generated for node Conditional Router
ConditionalRouter_node1757411612354 = threadedRoute(glueContext,
  source_DyF = rowLevelOutcomes_node1757410943544,
  group_filters = [GroupFilter(name = "failed_output", filters = lambda row: (bool(re.match("Failed", row["DataQualityEvaluationResult"])))), GroupFilter(name = "default_group", filters = lambda row: (not(bool(re.match("Failed", row["DataQualityEvaluationResult"])))))])

# Script generated for node failed_output
failed_output_node1757411612660 = SelectFromCollection.apply(dfc=ConditionalRouter_node1757411612354, key="failed_output", transformation_ctx="failed_output_node1757411612660")

# Script generated for node default_group
default_group_node1757411612606 = SelectFromCollection.apply(dfc=ConditionalRouter_node1757411612354, key="default_group", transformation_ctx="default_group_node1757411612606")

# Script generated for node drop_columns
drop_columns_node1757411902818 = ApplyMapping.apply(frame=default_group_node1757411612606, mappings=[("poster_link", "string", "poster_link", "string"), ("series_title", "string", "series_title", "string"), ("released_year", "string", "released_year", "string"), ("certificate", "string", "certificate", "string"), ("runtime", "string", "runtime", "string"), ("genre", "string", "genre", "string"), ("imdb_rating", "double", "imdb_rating", "decimal"), ("overview", "string", "overview", "string"), ("meta_score", "long", "meta_score", "int"), ("director", "string", "director", "string"), ("star1", "string", "star1", "string"), ("star2", "string", "star2", "string"), ("star3", "string", "star3", "string"), ("star4", "string", "star4", "string"), ("no_of_votes", "long", "no_of_votes", "int"), ("gross", "string", "gross", "string")], transformation_ctx="drop_columns_node1757411902818")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ruleOutcomes_node1757410947236, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1757410789562", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1757411321355 = glueContext.write_dynamic_frame.from_options(frame=ruleOutcomes_node1757410947236, connection_type="s3", format="json", connection_options={"path": "s3://movie-data-analysis-96/rule_outcome/", "partitionKeys": []}, transformation_ctx="AmazonS3_node1757411321355")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=failed_output_node1757411612660, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1757410789562", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1757411740706 = glueContext.write_dynamic_frame.from_options(frame=failed_output_node1757411612660, connection_type="s3", format="json", connection_options={"path": "s3://movie-data-analysis-96/bad_records/", "partitionKeys": []}, transformation_ctx="AmazonS3_node1757411740706")

# Script generated for node output_data_stored
output_data_stored_node1757412144439 = glueContext.write_dynamic_frame.from_catalog(frame=drop_columns_node1757411902818, database="quality_movie_data_analysis", table_name="for_quicksight_dev_movie_imdb_movies_rating", redshift_tmp_dir="s3://temp-intermidiate-data",additional_options={"aws_iam_role": "arn:aws:iam::533266983075:role/reshift_use_test"}, transformation_ctx="output_data_stored_node1757412144439")

job.commit()