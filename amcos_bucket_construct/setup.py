from setuptools import setup, find_packages

setup(
    name="amcos_bucket_construct",
    version="1.0.0",
    description="Reusable CDK construct for AMCOS S3 bucket provisioning",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[
        "aws-cdk-lib>=2.0.0",
        "constructs>=10.0.0",
        "boto3",
    ],
)
