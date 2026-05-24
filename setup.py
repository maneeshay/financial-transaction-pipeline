from setuptools import find_packages, setup

setup(
    name="citi-txn-pipeline",
    version="1.0.0",
    description="Citigroup Financial Transaction Pipeline — PySpark/Glue/Kinesis/Redshift",
    author="Citigroup Data Engineering",
    packages=find_packages(exclude=["tests*"]),
    python_requires=">=3.10",
    install_requires=[
        "pydantic>=2.7",
        "pydantic-settings>=2.2",
        "boto3>=1.34",
        "structlog>=24.1",
        "tenacity>=8.2",
    ],
    extras_require={
        "spark": ["pyspark>=3.5", "delta-spark>=3.1"],
        "ml": ["xgboost>=2.0", "scikit-learn>=1.4", "mlflow>=2.12"],
        "dev": ["pytest>=8.1", "pytest-cov>=5.0", "moto>=5.0", "black", "isort", "mypy"],
    },
    entry_points={
        "console_scripts": [
            "citi-pipeline=etl.spark_pipeline:main",
            "citi-train=ml.model_trainer:main",
            "citi-setup=scripts.setup_infra:main",
        ]
    },
)
