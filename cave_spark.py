import os
import re
import sys
import time
from collections import defaultdict
from datetime import datetime as dt

import boto3
import botocore.exceptions
import pandas as pd
import pytz
import requests
from awsglue.utils import getResolvedOptions

# PySpark imports
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


class Cave:
    """
    This class provides for CAVE/AMCOS common functions/methods to standardize the process and steps across all Glue Jobs using PySpark.
    It assumes that we are always acting on one phase at a time, although some methods allow you to get data from a prior phase.

    Parameters:
        program (str): The program name
        datasourcename (str): The name of the datasource we are acting on, it is also used to construct the bucket name
        datasetname (str): The name of the dataset from the above datasource, it is used to construct the folder name
        phase (str): the phase you are in
        jobname (str): name of the job so we can log that
        debug (boolean): determines a partition for writing to the log
    """

    # Regex for yyyy-mm-dd date format check
    REGEX_DATE_YYYY_MM_DD = r"\\d{4}-\\d{2}-\\d{2}"
    # Expected date format constants
    X_DATE_YYYY_MM_DD = "%Y-%m-%d"
    X_DATE_MM_DD_YYYY = "%m/%d/%Y"

    def __init__(
        self,
        program: str,
        datasourcename: str,
        datasetname: str,
        phase: str,
        jobname: str,
        debug=False,
        environment=None,
    ):
        # Initialize SparkSession
        self.spark = SparkSession.builder.appName(jobname).getOrCreate()
        # Configure Spark for dynamic partition overwrites, similar to awswrangler's "overwrite_partitions"
        self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

        ## logger variables
        self.loggerbucket = "amcos-general"
        self.loggerfolder = "pipelinelog"
        # Define schema for the logger DataFrame
        self.logger_schema = T.StructType(
            [
                T.StructField("logtime", T.TimestampType(), False),
                T.StructField("program", T.StringType(), False),
                T.StructField("enddatasource", T.StringType(), False),
                T.StructField("enddataset", T.StringType(), False),
                T.StructField("jobname", T.StringType(), False),
                T.StructField("phase", T.StringType(), False),
                T.StructField("area", T.StringType(), False),
                T.StructField("rulename", T.StringType(), False),
                T.StructField("rulestatus", T.StringType(), False),
                T.StructField("ruledetail", T.StringType(), False),
            ]
        )
        # Use a list to collect log entries (as Spark DFs are immutable)
        self.log_entries = []

        # set input parameters
        self.datasourcename = datasourcename.lower()
        self.datasetname = datasetname.lower()
        self.phase = phase.lower()
        self.program = program.lower()
        self.jobname = jobname.lower()
        self.debug = debug
        self.rolename = program + "-Glue"

        self.area_job = "job"
        self.area_quality = "quality"

        self.put_to_log(
            area="job",
            rulename="Jobstart",
            rulestatus="passed",
            ruledetail="job started",
        )

        ## phase variables
        self.phase1 = "raw"
        self.phase2 = "staged"
        self.phase3 = "curated"

        allowedphases = [self.phase1, self.phase2, self.phase3]
        if phase not in allowedphases:
            detail = f"Phase must conform to one of the allowed phase names which are case sensitive: {', '.join(allowedphases)}"
            self._raise_error(msg=detail)

        # Detect environment and account suffix using the same logic as
        # AmcosBucket CDK construct so bucket names stay in sync.
        accountid = boto3.client("sts").get_caller_identity()["Account"]
        self._last_four = str(accountid)[-4:]
        prod_account_id = os.environ.get("PROD_ACCOUNT_ID", "")

        if environment is not None:
            self.environment = environment
        elif accountid == prod_account_id and prod_account_id != "":
            self.environment = "prod"
        elif os.environ.get("CI_COMMIT_BRANCH", "") == "dev":
            self.environment = "dev"
        else:
            self.environment = "test"

        print(
            f"Account id is {accountid} setting environment to {self.environment}"
        )

        self.bucket = self._build_bucket_name(
            self.datasourcename, self.phase, self.environment, self._last_four
        )
        self.folder = self.datasetname
        self.s3path = f"s3://{self.bucket}/{self.folder}/"

        # Ensure the bucket exists; create it if not (mirrors CDK construct settings)
        self._ensure_bucket_exists(self.bucket)

    @staticmethod
    def _build_bucket_name(
        datasource: str, stage: str, environment: str, last_four: str
    ) -> str:
        """
        Build a bucket name matching the AmcosBucket CDK construct convention:
        {datasource}-{stage}-{environment}-{last4}
        """
        return f"{datasource}-{stage}-{environment}-{last_four}"

    @staticmethod
    def _ensure_bucket_exists(bucket_name: str) -> None:
        """Check if an S3 bucket exists; create it with standard settings if not."""
        s3_client = boto3.client("s3")
        try:
            s3_client.head_bucket(Bucket=bucket_name)
            print(f"Bucket '{bucket_name}' already exists.")
        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] == "404":
                print(f"Bucket '{bucket_name}' not found. Creating.")
                region = os.environ.get("AWS_REGION", "us-gov-west-1")
                s3_client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={"LocationConstraint": region},
                )
                s3_client.put_public_access_block(
                    Bucket=bucket_name,
                    PublicAccessBlockConfiguration={
                        "BlockPublicAcls": True,
                        "IgnorePublicAcls": True,
                        "BlockPublicPolicy": True,
                        "RestrictPublicBuckets": True,
                    },
                )
                s3_client.put_bucket_encryption(
                    Bucket=bucket_name,
                    ServerSideEncryptionConfiguration={
                        "Rules": [
                            {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}
                        ]
                    },
                )
                s3_client.put_bucket_versioning(
                    Bucket=bucket_name,
                    VersioningConfiguration={"Status": "Enabled"},
                )
                print(f"Bucket '{bucket_name}' created with standard security settings.")
            else:
                raise

    def _raise_error(self, msg: str):
        """Raise an error and log it."""
        self.put_to_log(
            area=self.area_job,
            rulename="code execution",
            rulestatus="failed",
            ruledetail=msg,
        )
        self._PostLoggerToS3()
        raise Exception(msg)

    def put_to_log(self, area: str, rulename: str, rulestatus: str, ruledetail: str):
        """Append a log entry to the list of logs."""
        areas = [self.area_job, self.area_quality]
        rulesstatuses = ["failed", "passed", "warning", "info"]
        area = area.lower()
        rulestatus = rulestatus.lower()

        if area not in areas:
            detail = f"Area of {area} must conform to one of the allowed area types: {', '.join(areas)}"
            self._raise_error(msg=detail)
        elif rulestatus not in rulesstatuses:
            detail = f"Rule status of {rulestatus} must conform to one of the allowed types: {', '.join(rulesstatuses)}"
            self._raise_error(msg=detail)
        else:
            eastern = pytz.timezone("US/Eastern")
            mydatetime = dt.now(eastern)
            # Create a Row object for the log entry
            log_row = Row(
                logtime=mydatetime,
                program=self.program,
                enddatasource=self.datasourcename,
                enddataset=self.datasetname,
                jobname=self.jobname,
                phase=self.phase,
                area=area.lower(),
                rulename=rulename.lower(),
                rulestatus=rulestatus.lower(),
                ruledetail=ruledetail.lower(),
            )
            self.log_entries.append(log_row)

    def _PostLoggerToS3(self):
        """Create a Spark DataFrame from log entries and post it to S3 as a Parquet file and Glue table."""
        if not self.log_entries:
            return  # Nothing to log

        try:
            # Create a Spark DataFrame from the list of Row objects
            df_logger = self.spark.createDataFrame(self.log_entries, self.logger_schema)

            df_logger = (
                df_logger.withColumn("debug", F.lit(self.debug))
                .withColumn("year", F.year(F.col("logtime")))
                .withColumn("month", F.month(F.col("logtime")))
            )

            if self.environment == "dev":
                df_logger.show(truncate=False)

            log_path = f"s3://{self.loggerbucket}/{self.loggerfolder}/"

            # Save the logger DataFrame to S3 and update the Glue table
            (
                df_logger.write.partitionBy("debug", "year", "month")
                .mode("append")
                .format("parquet")
                .option("path", log_path)
                .saveAsTable(f"{self.program}.pipelinelog")
            )

        except Exception as e:
            # Cannot use _raise_error here as it would cause a recursive loop
            print(f"FATAL: The log file cannot save: {str(e)}")
            raise Exception(f"The log file cannot save: {str(e)}")

    def get_job_param_redownload(self):
        """Get the job parameter 'redownload'."""
        paramtofind = "redownload"
        try:
            args = getResolvedOptions(sys.argv, [paramtofind])
            redownload = args[paramtofind]
            if redownload.strip().lower() == "true":
                self.put_to_log(
                    area=self.area_job,
                    rulename="get_job_param_redownload",
                    rulestatus="info",
                    ruledetail="job called with redownload=true (redownload everything)",
                )
                return True
            else:
                self.put_to_log(
                    area=self.area_job,
                    rulename="get_job_param_redownload",
                    rulestatus="info",
                    ruledetail="job called with redownload=false",
                )
                return False
        except SystemExit:
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_param_redownload",
                rulestatus="info",
                ruledetail="job called without a redownload param so default is false",
            )
            return False
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_param_redownload",
                rulestatus="failed",
                ruledetail=f"{e}",
            )
            return False

    def get_job_param_year(self):
        """Get the job parameter 'year'."""
        paramtofind = "year"
        try:
            args = getResolvedOptions(sys.argv, [paramtofind])
            strYear = args[paramtofind]
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_param_year",
                rulestatus="info",
                ruledetail=f"job called with file param {strYear}",
            )
            return strYear
        except SystemExit:
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_param_year",
                rulestatus="info",
                ruledetail="job called without year param",
            )
            return None

    def get_job_param_file_url(self):
        """Get the job parameter 'file_url'."""
        try:
            args = getResolvedOptions(sys.argv, ["file_url"])
            file_url = args["file_url"]
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_param_file_url",
                rulestatus="info",
                ruledetail=f"job called with file param {file_url}",
            )
            return file_url
        except SystemExit:
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_param_file_url",
                rulestatus="info",
                ruledetail="job called without file param",
            )
            return None

    def get_job_params(self, param_names: list) -> dict:
        """Resolve multiple Glue job parameters at once via getResolvedOptions."""
        try:
            args = getResolvedOptions(sys.argv, param_names)
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_params",
                rulestatus="info",
                ruledetail=f"resolved params: {list(args.keys())}",
            )
            return args
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get_job_params",
                rulestatus="failed",
                ruledetail=f"failed to resolve params {param_names}: {e}",
            )
            raise

    def pandas_to_spark(self, pdf, numeric_columns=None):
        """
        Convert a pandas DataFrame to a Spark DataFrame.
        Optionally casts columns in numeric_columns to numeric before conversion.
        Adds an _ingested_at timestamp column.
        """
        pdf.columns = [c.replace(".", "_").replace(" ", "_") for c in pdf.columns]

        if numeric_columns:
            for col in numeric_columns:
                if col in pdf.columns:
                    pdf[col] = pd.to_numeric(pdf[col], errors="coerce")

        sdf = self.spark.createDataFrame(pdf)
        sdf = sdf.withColumn("_ingested_at", F.current_timestamp())
        return sdf

    def call_glue_job(self, jobname: str, params: dict = {}):
        """Call another glue job."""
        glue_client = boto3.client("glue")
        try:
            glue_client.start_job_run(JobName=jobname, Arguments=params)
            self.put_to_log(
                area=self.area_job,
                rulename="call job",
                rulestatus="info",
                ruledetail=f"calling {jobname} with params: {params}",
            )
            return True
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="call job",
                rulestatus="failed",
                ruledetail=f"{e} calling {jobname} with params: {params}",
            )
            return False

    # No changes needed for the methods below as they use boto3/requests
    def download_to_s3(self, url, set_file_name=None, redownload: bool = False):
        """Download a file to s3. This method remains unchanged."""
        # ... (original code for this method is retained) ...
        self.put_to_log(
            area=self.area_job,
            rulename="download_to_s3",
            rulestatus="info",
            ruledetail=f"starting download of {str(url)}",
        )
        if self.datasourcename is None or self.datasetname is None:
            self.put_to_log(
                area=self.area_job,
                rulename="download_to_s3",
                rulestatus="failed",
                ruledetail="datasourcename/datasetname may not be None",
            )
            return False
        if set_file_name:
            file_name = set_file_name
        else:
            file_name = url.split("/")[-1]
        s3path = f"s3://{self.bucket}/{self.folder}/{file_name}"
        self.put_to_log(
            area=self.area_job,
            rulename="download_to_s3",
            rulestatus="info",
            ruledetail=f"now checking if filename: {file_name} exists in {s3path}",
        )
        s3 = boto3.client("s3")
        try:
            response = s3.head_object(
                Bucket=self.bucket, Key=os.path.join(self.folder, file_name)
            )
            self.put_to_log(
                area=self.area_job,
                rulename="download_to_s3",
                rulestatus="info",
                ruledetail=f"{s3path} already exists",
            )
            file_exists = True
        except botocore.exceptions.ClientError:
            self.put_to_log(
                area=self.area_job,
                rulename="download_to_s3",
                rulestatus="info",
                ruledetail=f"{s3path} does not exist",
            )
            file_exists = False
        if file_exists and not redownload:
            self.put_to_log(
                self.area_job,
                "download_to_s3",
                "info",
                f"{s3path} already exists and a redownload was not requested",
            )
            return None
        else:
            try:
                fileurl = f"{self.folder}/{file_name}"
                self.put_to_log(
                    area=self.area_job,
                    rulename="download_to_s3",
                    rulestatus="info",
                    ruledetail=f"now attempting to download {url} using filename {file_name}, full path is {s3path}",
                )
                url_request = requests.get(url, timeout=10)
                dat_content = url_request.content
                self.put_to_log(
                    self.area_job,
                    "download_to_s3",
                    "info",
                    f"url content acquired from {url}",
                )
                s3.put_object(Bucket=self.bucket, Key=fileurl, Body=dat_content)
                self.put_to_log(
                    self.area_job,
                    "download_to_s3",
                    "passed",
                    f"downloaded and saved {url} to {s3path}",
                )
                return "s3://" + self.bucket + "/" + fileurl
            except requests.exceptions.HTTPError as e:
                self.put_to_log(
                    self.area_job,
                    "download_to_s3",
                    "failed",
                    "http error " + str(e) + " for " + str(url),
                )
                return None
            except Exception as e:
                self.put_to_log(
                    self.area_job,
                    "download_to_s3",
                    "failed",
                    f"{str(e)} for {str(url)} to {s3path}",
                )
                return None

    def _get_s3_object_from_s3_url(self, s3_url: str):
        """Internal helper function to get an S3 object. Unchanged."""
        # ... (original code for this method is retained) ...
        try:
            s3_url_parts = s3_url.replace("s3://", "").split("/")
            bucket_name = s3_url_parts[0]
            key = "/".join(s3_url_parts[1:])
            s3 = boto3.client("s3")
            obj = s3.get_object(Bucket=bucket_name, Key=key)
            self.put_to_log(
                area=self.area_job,
                rulename="_get_s3_object_from_s3_url",
                rulestatus="info",
                ruledetail=f"returned object for {s3_url}",
            )
            return obj
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="_get_s3_object_from_s3_url",
                rulestatus="failed",
                ruledetail=f"get s3 object failed with: {e}",
            )
            return None

    def get_html_content_from_s3_url(self, s3_url: str):
        """Get html content from an s3 url file. Unchanged."""
        # ... (original code for this method is retained) ...
        try:
            obj = self._get_s3_object_from_s3_url(s3_url=s3_url)
            obj_body = obj["Body"].read()
            html_content = obj_body.decode("utf-8")
            self.put_to_log(
                area=self.area_job,
                rulename="get_html_content_from_s3_url",
                rulestatus="info",
                ruledetail=f"returned html_content for {s3_url}",
            )
            return html_content
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get_html_content_from_s3_url",
                rulestatus="failed",
                ruledetail=f"{e}",
            )
            return None

    def get_dfs_from_s3_html(self, s3_url: str):
        """
        Get dataframes from an HTML file in S3.
        This method still uses pandas.read_html as there is no direct PySpark equivalent.
        Returns a list of pandas DataFrames. The caller can convert them to Spark DFs if needed.
        """
        try:
            obj = self._get_s3_object_from_s3_url(s3_url=s3_url)
            html_content = obj["Body"].read().decode("utf-8")
            dfs = pd.read_html(html_content)
            self.put_to_log(
                area=self.area_job,
                rulename="get_dfs_from_s3_html",
                rulestatus="info",
                ruledetail=f"returned list of pandas dataframes for {s3_url}",
            )
            return dfs
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get_dfs_from_s3_html",
                rulestatus="failed",
                ruledetail=f"get dfs failed with: {e}",
            )
            return None

    def get_s3_object(self, s3_url: str):
        """Get an s3 object based on an s3 based url. Unchanged."""
        # ... (original code for this method is retained) ...
        try:
            s3_object = self._get_s3_object_from_s3_url(s3_url=s3_url)
            self.put_to_log(
                area=self.area_job,
                rulename="get_s3_object",
                rulestatus="info",
                ruledetail=f"returned s3 object for {s3_url}",
            )
            return s3_object
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get_s3_object",
                rulestatus="failed",
                ruledetail=f"get object failed with: {e}",
            )
            return None

    def to_glue_table(self, df, tablename: str, partition_keys: list = []):
        """
        Take a PySpark dataframe and save it to S3 and create/add to a Glue table.
        """
        tablename = tablename.lower()

        # Specific logic for 'payschedule' table using PySpark functions
        if "payschedule" in tablename:
            partition_keys = ["payplan", "effectivedate", "locationcode"]
            if "locationcode" not in df.columns:
                df = df.withColumn("locationcode", F.lit("none"))
            else:
                df = df.withColumn(
                    "locationcode",
                    F.when(F.col("locationcode") == "", "none").otherwise(
                        F.col("locationcode")
                    ),
                )
                df = df.na.fill({"locationcode": "none"})

        self.put_to_log(
            area=self.area_job,
            rulename="to_glue_table",
            rulestatus="info",
            ruledetail=f"now attempting to save dataframe to {tablename} with partition keys: {partition_keys}",
        )

        parquet_path = ""
        database = ""
        if self.phase == "curated":
            parquet_path = f"s3://cave-curated/{self.program}/{tablename}/"
            database = self.program
        else:
            parquet_path = f"s3://{self.bucket}/{self.folder}/"
            database = f"{self.program}_staged"

        self.put_to_log(
            area=self.area_job,
            rulename="to_glue_table",
            rulestatus="info",
            ruledetail=f"now attempting a save to {parquet_path} using database: {database} and table: {tablename}",
        )

        try:
            writer = (
                df.write.partitionBy(*partition_keys)
                .mode("overwrite")
                .option("compression", "gzip")
                .option("path", parquet_path)
            )

            writer.saveAsTable(f"{database}.{tablename}")

            self.put_to_log(
                area=self.area_job,
                rulename="to_glue_table",
                rulestatus="passed",
                ruledetail=f"successfully saved to {parquet_path} using database: {database} and table: {tablename}",
            )
            record_count = df.count()
            self.put_to_log(
                area=self.area_quality,
                rulename="records saved",
                rulestatus="info",
                ruledetail=f"successfully saved {record_count} rows",
            )
            # self._data_quality_check(dfNewData=df, tablename=tablename)
            return True
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="table commit",
                rulestatus="failed",
                ruledetail=str(e),
            )
            return False

    def _data_quality_check(self, dfNewData: pd.DataFrame, tablename: str):
        """
        Conduct numerous data quality checks on the data

        Parameters:
            dfNewData (pd.DataFrame): df containing new data
            tablename(str): tablename we saved data to

        Returns:
            No return

        Raises:
            none
        """
        # we need a standard case for the columns to make this work right so set everything to lower
        dfNewData.columns = [col.lower() for col in dfNewData.columns]
        tablename = tablename.lower()
        # if the table being committed is payschedule then let's do some quality checks
        if "payschedule" in tablename:
            self._data_quality_validate_pay_plans(dfNewData)
            self._data_quality_above_zero(dfNewData)
            self._data_quality_frequency(dfNewData)
            self._data_quality_locationcode(dfNewData)
        else:
            self.put_to_log(
                area=self.area_quality,
                rulename="quality check",
                rulestatus="info",
                ruledetail=f"no current quality checks for table: {tablename}",
            )

    def _data_quality_locationcode(self, dfNewData: pd.DataFrame):
        sql = "SELECT distinct code FROM lookup_location"
        try:
            dfLocations = self.read_athena_query(sql=sql)
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get locations from athena table location",
                rulestatus="failed",
                ruledetail=f"{e}",
            )
            return None

        try:
            # Check for values in dfNewData's 'payplan' that are not in dfPayPlans' 'payplan'
            non_matches = dfNewData[
                ~dfNewData["locationcode"].isin(dfLocations["code"])
            ]["locationcode"].unique()

            if len(non_matches) > 0:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="valid locations",
                    rulestatus="failed",
                    ruledetail=f"you have invalid location codes in your data: {non_matches}",
                )
            else:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="valid locations",
                    rulestatus="passed",
                    ruledetail="all locationcodes used are valid",
                )

        except KeyError:
            self.put_to_log(
                area=self.area_job,
                rulename="locationcode column",
                rulestatus="failed",
                ruledetail="your data does not have the required locationcode column",
            )

    def _data_quality_validate_pay_plans(self, dfNewData: pd.DataFrame):
        sql = "SELECT distinct payplan FROM lookup_payplan where description <>''   and payplan <>''"
        try:
            dfPayPlans = self.read_athena_query(sql=sql)
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get payplans from athena table lookup_payplan",
                rulestatus="failed",
                ruledetail=f"{e}",
            )
            return None

        try:
            # Check for values in dfNewData's 'payplan' that are not in dfPayPlans' 'payplan'
            non_matches = dfNewData[~dfNewData["payplan"].isin(dfPayPlans["payplan"])][
                "payplan"
            ].unique()

            if len(non_matches) > 0:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="valid payplans",
                    rulestatus="failed",
                    ruledetail=f"you have invalid pay plans in your data: {non_matches}",
                )
            else:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="valid payplans",
                    rulestatus="passed",
                    ruledetail="all payplans used are valid",
                )

        except KeyError:
            self.put_to_log(
                area=self.area_job,
                rulename="payplan column",
                rulestatus="failed",
                ruledetail="your data does not have the required payplan column",
            )

    def _data_quality_above_zero(self, dfNewData: pd.DataFrame):
        try:
            # Check if any values in 'rate' are at or below 0
            if (dfNewData["rate"] <= 0).any():
                self.put_to_log(
                    area=self.area_quality,
                    rulename="above zero values",
                    rulestatus="failed",
                    ruledetail="you have <=0 values, check athena to see the values and correct",
                )
            else:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="above zero values",
                    rulestatus="passed",
                    ruledetail="no values found at/below 0",
                )

        except KeyError:
            self.put_to_log(
                area=self.area_job,
                rulename="rate column",
                rulestatus="failed",
                ruledetail="your data does not have the required rate column",
            )

    def _data_quality_frequency(self, dfNewData: pd.DataFrame):
        allowed_frequencies = [
            "Annual",
            "Annualized",
            "Hourly",
            "Overtime",
            "Monthly",
            "1 Drill",
            "4 Drills",
        ]
        try:
            # Filter for values in 'frequency' not in 'mylist' and get distinct values
            not_in_list = dfNewData.loc[
                ~dfNewData["frequency"].isin(allowed_frequencies), "frequency"
            ].unique()

            if len(not_in_list) > 0:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="frequency",
                    rulestatus="failed",
                    ruledetail=f"not allowed values found: {not_in_list}, allowed values: {allowed_frequencies}",
                )
            else:
                self.put_to_log(
                    area=self.area_quality,
                    rulename="frequency",
                    rulestatus="passed",
                    ruledetail="values in the frequency column were found to be correct",
                )

        except KeyError:
            self.put_to_log(
                area=self.area_job,
                rulename="frequency column",
                rulestatus="failed",
                ruledetail="your data does not have the required frequency column",
            )

    def get_single_value(self, payplan: str, name: str, effectivedate: str):
        """
        Return a single value from the athena database table lookup_singlevalue

        Parameters:
            payplan (str): the pay plan associated with the single value
            name (str): name of the single value
            effectivedate(str): effective date as a string you are looking for the single value for

        Returns:
            The value found, or None if nothing found

        Raises:
            none
        """
        sql = ""
        if self.check_date_format(effectivedate):
            sql = f"SELECT value FROM lookup_singlevalues where payplan='{payplan}' and name='{name}' and effectivedate <= cast ('{effectivedate}' as date) order by effectivedate desc limit 1"
            df = self.read_athena_query(sql, "amcos")
            # if the df is empty we have a big problem as the wrong SV will be used
            if df.empty:
                self.put_to_log(
                    area=self.area_job,
                    rulename="get single value",
                    rulestatus="failed",
                    ruledetail=f"this sql produced no results: {sql}",
                )
                return None
            else:
                self.put_to_log(
                    area=self.area_job,
                    rulename="get single value",
                    rulestatus="passed",
                    ruledetail=f"{sql}",
                )
                return df.iloc[0, 0]
        else:
            self.put_to_log(
                area=self.area_job,
                rulename="get single value",
                rulestatus="failed",
                ruledetail=f"{sql} failed with: invalid effective date",
            )
            return None

    def date_try_convert(self, value: str, expected_format: str = X_DATE_YYYY_MM_DD):
        """
        Helper function to try to convert a value to a given datetime format, stripping the time to zeroes
        Default is YYYY-MM-DD

        Parameters:
            value (str): string value to convert to date
            expected_format(str): OPTIONAL param indicating format

        Returns:
            The value found, or None if nothing found

        Raises:
            none
        """

        try:
            self.put_to_log(
                area=self.area_job,
                rulename="date conversion",
                rulestatus="info",
                ruledetail=f"{expected_format} was successfully converted",
            )
            return dt.strptime(value, expected_format)
        except Exception:
            self.put_to_log(
                area=self.area_job,
                rulename="date conversion",
                rulestatus="failed",
                ruledetail=f"{expected_format} could not be converted to a date",
            )
            return ""

    def check_date_format(self, date_string, re_pattern=REGEX_DATE_YYYY_MM_DD):
        """
        Quick generic regex date function check default is yyyy-mm-dd

        Parameters:
            date_string(str): string to check
            re_pattern(str): OPTIONAL param indicating format

        Returns:
            The value found, or None if nothing found

        Raises:
            none
        """

        pattern = re.compile(re_pattern)
        match = re.fullmatch(pattern, date_string)
        return match is not None

    def read_athena_query(self, sql: str, database: str = "amcos"):
        """
        Helper function to run a given athena query using Spark SQL.
        """
        try:
            self.spark.sql(f"USE {database}")
            df = self.spark.sql(sql)
            if df.isEmpty():
                self.put_to_log(
                    area=self.area_job,
                    rulename="athena query",
                    rulestatus="failed",
                    ruledetail=f" nothing returned from: {sql}",
                )
            else:
                self.put_to_log(
                    area=self.area_job,
                    rulename="athena query",
                    rulestatus="info",
                    ruledetail=f" succesfully ran: {sql}",
                )
            return df
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="athena query",
                rulestatus="failed",
                ruledetail=f"{e} for sql: {sql}",
            )
            # Return an empty DataFrame on failure
            return self.spark.createDataFrame([], schema=T.StructType([]))

    def close(self):
        """Run final internal methods to close out the job."""
        self.put_to_log(
            area=self.area_job,
            rulename="job complete",
            rulestatus="passed",
            ruledetail="",
        )
        self._PostLoggerToS3()
        self.spark.stop()

    def get_file_urls(self, from_phase: str):
        """Get a list of file URLs from a given phase

        Parameters:
            from_phase(str): the phase from which to get files

        Returns:
            list of files

        Raises:
            none
        """
        try:
            bucket = self._build_bucket_name(
                self.datasourcename, from_phase, self.environment, self._last_four
            )
            self.put_to_log(
                area=self.area_job,
                rulename="get_file_urls",
                rulestatus="info",
                ruledetail=f"getting a list of files from s3://{bucket}/{self.folder}",
            )
            file_blocks = []
            s3 = boto3.client("s3")

            myprefix = self.folder + "/"
            response = s3.list_objects_v2(Bucket=bucket, Prefix=myprefix)
            # Lets check if the response has all the files needed
            if "NextContinuationToken" in response:
                filtered_contents = [
                    obj for obj in response["Contents"] if not obj["Key"].endswith("/")
                ]
                file_blocks.append(filtered_contents)
                while True:
                    try:
                        response = s3.list_objects_v2(
                            Bucket=bucket,
                            Prefix=myprefix,
                            ContinuationToken=response["NextContinuationToken"],
                        )
                        # Filter out folders (common prefixes) directly in the response
                        filtered_contents = [
                            obj
                            for obj in response["Contents"]
                            if not obj["Key"].endswith("/")
                        ]
                        file_blocks.append(filtered_contents)
                    # a KeyError just means we don't have anymore files to process so we break the loop
                    except KeyError:
                        break
                blocks = []
                for block in file_blocks:
                    blocks += block
                file_urls = []
                for obj in blocks:
                    file_url = f"s3://{bucket}/{obj['Key']}"
                    file_urls.append(file_url)
            else:
                try:
                    # List all objects in the bucket with the specified prefix (folder)
                    response = s3.list_objects_v2(Bucket=bucket, Prefix=myprefix)
                    # Extract file names from the response
                    file_urls = [
                        f"s3://{bucket}/{obj['Key']}"
                        for obj in response.get("Contents", [])
                    ]
                except Exception as e:
                    self.put_to_log(
                        area=self.area_job,
                        rulename="get_file_urls",
                        rulestatus="failed",
                        ruledetail=f"{str(e)}",
                    )

                    return []
            return file_urls
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="get_file_urls",
                rulestatus="failed",
                ruledetail=f"{str(e)}",
            )
            return []

    def save_textract_to_csv(self, to_phase: str, csv_data: str, filename: str):
        #    this was giving a TypeError Esteban so I commented it out -> None|str:
        """take the results from textract and save them to an S3 bucket"""
        s3 = boto3.client("s3")

        # must test for different errors. For now, let it run and see what errors
        # it throws so we can handle them as they come

        bucket = self._build_bucket_name(
            self.datasourcename, to_phase, self.environment, self._last_four
        )
        file_path = os.path.join(self.datasetname, filename)
        self.put_to_log(
            area=self.area_job,
            rulename="save_textract_to_csv",
            rulestatus="info",
            ruledetail=f"now attempting to save to: s3://{bucket}/{file_path}",
        )

        try:
            s3.put_object(Bucket=bucket, Key=file_path, Body=csv_data)
            self.put_to_log(
                area=self.area_job,
                rulename="save_textract_to_csv",
                rulestatus="passed",
                ruledetail=f"saved file to s3://{bucket}/{file_path}",
            )
            return os.path.join(bucket, file_path)
        except Exception as e:
            self.put_to_log(
                area=self.area_job,
                rulename="save_textract_to_csv",
                rulestatus="failed",
                ruledetail=f"save failed: {str(e)}",
            )
            return None

    def _get_textract_response(self, client, from_phase: str, file_name: str):
        """Starts the ASYNCHRONOUS analysis of an input document
        Args:
            file_name: name that you indicated in DownloadRawFileToS3 method
            undet the set_file_name parameter
        """

        match_obj = re.search(
            pattern=r"\.pdf$|\.jpeg$|\.tiff$|\.png$", string=file_name, flags=re.I
        )
        # only get tabular data if the right file_type is passed
        if match_obj:
            response: dict = client.start_document_analysis(
                DocumentLocation={
                    "S3Object": {
                        "Bucket": "-".join([self.datasourcename, from_phase]),
                        "Name": os.path.join(self.folder, file_name),
                    }
                },
                # other options are "FORMS"|"QUERIES"|"SIGNATURES"|"LAYOUT"
                FeatureTypes=["TABLES"],
            )
        else:
            response = None
        return response

    def generate_tables(self, phase, file_name):
        """Acts as 'main'"""
        dfs = []
        # start AWS services
        session = boto3.session.Session()  # your default session is initiated
        # must be a Textract session
        # low level client
        client = session.client(service_name="textract")
        response: dict = self._get_textract_response(client, phase, file_name)

        if response:
            aws_content: list = self._get_content(response, client)
            blocks_map, table_blocks = self._create_block_map(aws_content)
            for table in table_blocks:
                rows: dict = self._contruct_tabular_data(table, blocks_map)
                table = pd.DataFrame.from_dict(data=rows, orient="index")
                dfs.append(table)
        return dfs

    def _get_content(self, response_obj, client) -> list:
        """Get the results of the Asynchronous Textract operation

        Args:
        response: dictionary with 'JobId' and 'ResponseMetaData' from the
        start_document_analysis operation
        """
        # hold the results from get_document_analysis. Each element is a
        # dictionary whose 'Block' field is a list of dictionaries (each
        # dictionary corresponds to a data element) whose max length is 1000.
        # The array of BLOCK objects is returned over one or more responses,
        # stored here
        CONTENT = []
        is_succeeded = False

        while True:
            if is_succeeded:
                break

            # while True:
            # try:
            # 'JobId' is only valid for 7 days
            content = client.get_document_analysis(JobId=response_obj["JobId"])
            status = content["JobStatus"]
            # break
            # except client.exceptions.ProvisionedThroughputExceededException:
            #     time.sleep(5)

            # need to check if the message sent to SNS is 'SUCCEEDED' before we
            # start retrieving data
            if status == "SUCCEEDED":
                is_succeeded = True
                CONTENT.append(content)
                while True:
                    try:
                        # 'NextToken' is a pagination token to retrieve the next
                        # set of blocks. Basically, it's pointer.
                        content = client.get_document_analysis(
                            JobId=response_obj["JobId"], NextToken=content["NextToken"]
                        )
                    except KeyError:
                        break
                    else:
                        # happens when try block executes normally
                        CONTENT.append(content)
            elif status == "FAILED":
                print("job failed")
                break
            else:  ## PARTIAL_SUCCESS|IN_PROGRESS
                time.sleep(1)

        return CONTENT

    def _create_block_map(self, content: list[dict]) -> tuple[dict, list]:
        """Create a mapping for each block Id to it's corresponding data
        dictionary

            content: variable length list of Textract API content (dictionary).
            Each dictionary's block size has a limit is 1000. Each element of
            list has keys: 'DocumentMetadata', 'JobStatus', 'Blocks',
            'AnalyzeDocumentModelVersion', 'ResponseMetadata' and 'NextToken'
            if there is more data to be analyzed.
        """
        blocks_map = {}
        # store all of the tabular data here. The number of elements in the list
        # equals the number of tables
        table_blocks = []
        for cont in content:
            # Get the text blocks
            blocks = cont["Blocks"]
            for block in blocks:
                # create the 'Id' map (blocks_map)
                blocks_map[block["Id"]] = block
                # A TABLE Block object contains information about a detected
                # table
                # A CELL Block object is returned for each cell in a table
                if block["BlockType"] == "TABLE":
                    table_blocks.append(block)
        return (blocks_map, table_blocks)

    def _get_text(self, result: dict, blocks_map: dict) -> str:
        """
        Args: result -> CELL Block (dict). The CELL is the parent of the block
        that contains the text in the cell.
        """
        text = []
        if "Relationships" in result:
            # this is a list typically of length 1
            for relationship in result["Relationships"]:
                if relationship["Type"] == "CHILD":
                    # child_id is associated with a WORD Block which contains
                    # text and is accessed by its 'Text' field
                    for child_id in relationship["Ids"]:
                        text += [blocks_map[child_id]["Text"]]
        text = " ".join(text)
        return text

    def _contruct_tabular_data(self, table: dict, block_map: dict) -> dict:
        """Assign each CELL block, its associated text element, and create
        the table
        """
        rows = {}
        for relationship in table["Relationships"]:
            if relationship["Type"] == "CHILD":
                for child_id in relationship["Ids"]:
                    cell = block_map[child_id]
                    if cell["BlockType"] == "CELL":
                        row_index = cell["RowIndex"]
                        col_index = cell["ColumnIndex"]
                        if row_index not in rows:
                            # create new row
                            rows[row_index] = {}
                        rows[row_index][col_index] = self._get_text(cell, block_map)
        return rows

    def _get_kv_map(self, from_phase, file_name):
        session = boto3.session.Session()
        client = session.client(service_name="textract")

        try:
            response = client.analyze_document(
                Document={
                    "S3Object": {
                        "Bucket": "-".join([self.datasourcename, from_phase]),
                        "Name": os.path.join(self.folder, file_name),
                    }
                },
                FeatureTypes=["FORMS"],
            )
        except client.exceptions.UnsupportedDocumentException:
            response_async = client.start_document_analysis(
                DocumentLocation={
                    "S3Object": {
                        "Bucket": "-".join([self.datasourcename, from_phase]),
                        "Name": os.path.join(self.folder, file_name),
                    }
                },
                FeatureTypes=["FORMS"],
            )
            # wait until the job has finished before moving on
            response = client.get_document_analysis(JobId=response_async["JobId"])
            while response["JobStatus"] != "SUCCEEDED":
                time.sleep(1)
                response = client.get_document_analysis(JobId=response_async["JobId"])

        # Get the text blocks
        blocks = response["Blocks"]

        # get key and value maps
        key_map = {}
        value_map = {}
        block_map = {}
        for block in blocks:
            block_id = block["Id"]
            block_map[block_id] = block
            if block["BlockType"] == "KEY_VALUE_SET":
                if "KEY" in block["EntityTypes"]:
                    key_map[block_id] = block
                else:
                    value_map[block_id] = block

        return key_map, value_map, block_map

    def _find_value_block(self, key_block, value_map):
        for relationship in key_block["Relationships"]:
            if relationship["Type"] == "VALUE":
                for value_id in relationship["Ids"]:
                    value_block = value_map[value_id]
        return value_block

    def _get_form_text(self, result, blocks_map):
        text = ""
        if "Relationships" in result:
            for relationship in result["Relationships"]:
                if relationship["Type"] == "CHILD":
                    for child_id in relationship["Ids"]:
                        word = blocks_map[child_id]
                        if word["BlockType"] == "WORD":
                            text += word["Text"] + " "
                        if word["BlockType"] == "SELECTION_ELEMENT":
                            if word["SelectionStatus"] == "SELECTED":
                                text += "X "

        return text

    def _get_kv_relationship(self, key_map, value_map, block_map):
        kvs = defaultdict(list)
        for block_id, key_block in key_map.items():
            value_block = self._find_value_block(key_block, value_map)
            key = self._get_form_text(key_block, block_map)
            val = self._get_form_text(value_block, block_map)
            kvs[key].append(val)
        return kvs

    def get_form(self, phase, file_name):
        key_map, value_map, block_map = self._get_kv_map(phase, file_name)

        # Get Key Value relationship
        kvs = self._get_kv_relationship(key_map, value_map, block_map)

        return kvs

    def get_textract_table_title(self, file_name: str) -> str:
        """Retrieve the associated table title for each table
        Args:
            tables (list): list of table blocks (dictionaries)
            blocks_map (dict): mapping from id -> block element
        Returns:
            titles (dict): dictionary of the table title where the keys
            are the page numbers. Some tables don't have titles.
        """

        # your default session is initiated
        session = boto3.session.Session()
        client = session.client(service_name="textract")

        response: dict = self._get_textract_response(client, "raw", file_name)
        if response:
            textract_content: list = self._get_content(response, client)
            blocks_map, table_blocks = self._create_block_map(textract_content)

        titles = {}

        for table in table_blocks:
            # table block has keys: 'BlockType', 'Confidence', 'Geometry', 'Id',
            # 'Relationships', 'EntityTypes', 'Page'
            text = ""

            for block in table["Relationships"]:
                if block["Type"] == "TABLE_TITLE":
                    # block  = {"Type": "TABLE_TITLE", "Ids": list["{id}"]}

                    table_title_block = blocks_map[block["Ids"][0]]
                    # this block has the keys: 'BlockType', 'Confidence', 'Geometry'
                    # 'Polygon', 'Id', 'Relationships', 'Page'.
                    # The 'Relationships' element is [{"Type": string, "Ids": list}]

                    table_title_ids = table_title_block["Relationships"][0]["Ids"]
                    for table_title_id in table_title_ids:
                        text += blocks_map[table_title_id]["Text"] + " "
                    titles[table["Page"]] = text
            if not text:
                titles[table["Page"]] = text

        return titles