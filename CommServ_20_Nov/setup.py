from setuptools import setup, find_packages

setup(
    name="CommonService",
    version="0.1.0",
    packages=find_packages(),
    # install_requires=[
    #     "opensearch-py>=2.0.0",
    #     "boto3>=1.26.0",
    #     "pydantic>=2.0.0",
    #     "fastapi>=0.110.0",
    #     "sentence-transformers>=2.2.2",
    #     "tenacity",
    #     "aioboto3",
    #     "langchain"
    # ],
    install_requires=[
        "opensearch-py",
        "boto3",
        "pydantic",
        "fastapi",
        "sentence-transformers",
        "tenacity",
        "aioboto3",
        "langchain"
    ],
)
