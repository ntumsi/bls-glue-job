import os
import boto3
from botocore.exceptions import ClientError
from aws_cdk import (
    Tags,
    RemovalPolicy,
    Aws,
    CfnOutput,
    aws_s3 as s3,
)
from constructs import Construct


class AmcosBucket(Construct):
    """
    Self-contained CDK construct for creating S3 buckets with standardized
    naming, security settings, and environment detection.

    Designed to be deployed to S3 as a reusable dependency. Glue job stacks
    import this construct and provide configuration via the same environment
    variables used by the CI/CD pipeline.

    Environment variables:
        BUCKET_NAMES:      Comma-separated datasource names (e.g. "claims,referrals")
        ETL_STAGE:         raw, staged, or curated (default: "staged")
        PROGRAM:           Program name (default: "amcos")
        AWS_REGION:        AWS region (default: "us-gov-west-1")
        AWS_ACCOUNT_ID:    AWS account ID (falls back to CDK token)
        CI_COMMIT_BRANCH:  Git branch for environment detection (default: "main")
        PROD_ACCOUNT_ID:   Production account ID for prod detection

    Usage in a Glue job stack:
        from amcos_bucket_template.s3 import AmcosBucket

        class MyGlueStack(Stack):
            def __init__(self, scope, id, **kwargs):
                super().__init__(scope, id, **kwargs)
                buckets = AmcosBucket(self, "DataBuckets")
                # buckets.bucket_names -> list of full bucket name strings
                # buckets.buckets -> dict of {full_name: s3.IBucket}
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id)

        self._buckets: dict[str, s3.IBucket] = {}
        self._bucket_names: list[str] = []

        config = self._load_config()
        environment, env_suffix = self._detect_environment(
            config["aws_account_id"],
            config["ci_commit_branch"],
            config["prod_account_id"],
        )

        s3_client = boto3.client("s3", region_name=config["aws_region"])

        if config["etl_stage"] == "curated":
            full_name = f"{config['program']}-{config['etl_stage']}-{env_suffix}"
            cid = f"Bucket{self._safe_construct_id(full_name)}"
            bucket = self._create_or_import_bucket(s3_client, full_name, cid)
            self._buckets[full_name] = bucket
            self._bucket_names.append(full_name)
        else:
            parsed = self._parse_bucket_names(config["bucket_names"])
            for idx, name in enumerate(parsed):
                full_name = f"{name}-{config['etl_stage']}-{env_suffix}"
                cid = f"Bucket{idx:03d}{self._safe_construct_id(name)}"
                bucket = self._create_or_import_bucket(s3_client, full_name, cid)
                self._buckets[full_name] = bucket
                self._bucket_names.append(full_name)

        # Apply standard tags
        Tags.of(self).add("Function", "datalake")
        Tags.of(self).add("Environment", environment)
        Tags.of(self).add("Stage", config["etl_stage"])
        Tags.of(self).add("Program", config["program"].upper())
        Tags.of(self).add("Project", "Enduring")
        Tags.of(self).add("CostCenter", "DASA-CE")

    @property
    def buckets(self) -> dict[str, s3.IBucket]:
        """Dict mapping full bucket name to the CDK bucket object."""
        return self._buckets

    @property
    def bucket_names(self) -> list[str]:
        """List of full bucket name strings that were created or imported."""
        return list(self._bucket_names)

    @staticmethod
    def _load_config() -> dict:
        return {
            "bucket_names": os.getenv("BUCKET_NAMES", ""),
            "etl_stage": os.getenv("ETL_STAGE", "staged"),
            "program": os.getenv("PROGRAM", "amcos"),
            "aws_region": os.getenv("AWS_REGION", "us-gov-west-1"),
            "ci_commit_branch": os.getenv("CI_COMMIT_BRANCH", "main"),
            "aws_account_id": os.getenv("AWS_ACCOUNT_ID") or Aws.ACCOUNT_ID,
            "prod_account_id": os.getenv("PROD_ACCOUNT_ID", ""),
        }

    @staticmethod
    def _detect_environment(
        aws_account_id: str, ci_commit_branch: str, prod_account_id: str
    ) -> tuple[str, str]:
        last_four = str(aws_account_id)[-4:] if aws_account_id else "0000"
        is_prod = aws_account_id == prod_account_id and prod_account_id != ""

        if ci_commit_branch == "main" and is_prod:
            return "prod", f"prod-{last_four}"
        elif ci_commit_branch == "dev":
            return "dev", f"dev-{last_four}"
        else:
            return "test", f"test-{last_four}"

    @staticmethod
    def _parse_bucket_names(bucket_names_str: str) -> list[str]:
        if not bucket_names_str:
            return []
        return [n.strip().lower() for n in bucket_names_str.split(",") if n.strip()]

    @staticmethod
    def _safe_construct_id(name: str) -> str:
        return name.replace("-", "").replace("_", "").title()

    def _create_or_import_bucket(
        self, s3_client, full_bucket_name: str, construct_id: str
    ) -> s3.IBucket:
        try:
            s3_client.head_bucket(Bucket=full_bucket_name)
            print(f"Bucket '{full_bucket_name}' already exists. Importing.")
            return s3.Bucket.from_bucket_name(self, construct_id, full_bucket_name)
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                print(f"Bucket '{full_bucket_name}' not found. Creating new bucket.")
                return s3.Bucket(
                    self,
                    construct_id,
                    bucket_name=full_bucket_name,
                    encryption=s3.BucketEncryption.S3_MANAGED,
                    block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
                    enforce_ssl=True,
                    removal_policy=RemovalPolicy.RETAIN,
                    versioned=True,
                )
            else:
                raise e
