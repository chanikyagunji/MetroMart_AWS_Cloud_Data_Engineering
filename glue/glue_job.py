"""AWS Glue entry point for batch CSV sources. NOT yet run on AWS.

Upserts one new raw object into curated, rewriting only the partitions it touches.
Package: zip -r rules.zip metromart/__init__.py metromart/rules.py
"""
import sys
import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException
from metromart.rules import load_contract, map_columns, validate, shape, merge

args = getResolvedOptions(sys.argv, ["bucket", "source", "key", "JOB_RUN_ID"])
spark = (SparkSession.builder.config("spark.sql.session.timeZone", "Asia/Kolkata")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false").getOrCreate())
source, bucket = args["source"], args["bucket"]
contract = load_contract(source, ".")  # --extra-files land in the working directory

df = spark.read.option("header", True).option("escape", '"').csv(f"s3://{bucket}/{args['key']}")
mapping, missing = map_columns(df.columns, contract)
if missing:
    raise ValueError(f"schema drift in {args['key']}: missing {missing}")
# arrival order: epoch seconds of the S3 object, so a later delivery wins for mutable records
arrived = int(boto3.client("s3").head_object(Bucket=bucket, Key=args["key"])["LastModified"].timestamp())
df = df.select(*[F.col(f"`{r}`").alias(c) for r, c in mapping.items()]) \
       .withColumn("_file_id", F.lit(arrived)).withColumn("_row", F.monotonically_increasing_id())
checked = validate(df, contract).cache()
total, bad = checked.count(), checked.where("reject_reason is not null")
n_bad = bad.count()
pct = 100 * n_bad / max(total, 1)
boto3.client("cloudwatch").put_metric_data(Namespace="MetroMart", MetricData=[{"MetricName": "RejectRatePercent", "Value": pct}])
bad.drop("email", "_t_email").write.mode("overwrite").json(f"s3://{bucket}/quarantine/source={source}/run_id={args['JOB_RUN_ID']}/")
if pct > 50:
    raise ValueError(f"reject rate {pct:.1f}%")

new = shape(checked.where("reject_reason is null"), contract)
target = f"s3://{bucket}/curated/{source}/"
part, key = contract["partition_column"], contract["key"]
try:
    old = spark.read.parquet(target)
except AnalysisException:
    old = None  # first load
if old is not None:
    if part:
        parts = {r[0] for r in new.select(part).distinct().collect()}
        parts |= {r[0] for r in old.join(new.select(key), key, "left_semi").select(part).distinct().collect()}
        old = old.where(F.col(part).isin(sorted(parts)))
    new = old.unionByName(new)
result = merge(new, contract).localCheckpoint()  # detach from the files being overwritten
writer = (result.repartition(part) if part else result.coalesce(1)).write.mode("overwrite")
(writer.partitionBy(part) if part else writer).parquet(target)
