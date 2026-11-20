"""Test harness: load the received modules by file path (no install) with AWS mocked by moto
and heavy deps (pyspark, databricks-sdk/sql) stubbed."""
import importlib.util, json, os, sys, types
from pathlib import Path
import boto3, pytest
from moto import mock_aws

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC / "common"))
REGION = "eu-central-1"
os.environ.setdefault("AWS_DEFAULT_REGION", REGION)
os.environ.update(AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing", AWS_SESSION_TOKEN="testing")


def load(name, relpath):
    spec = importlib.util.spec_from_file_location(name, SRC / relpath)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def stub_module(name, **attrs):
    m = types.ModuleType(name)
    for k, v in attrs.items():
        setattr(m, k, v)
    sys.modules[name] = m
    return m


@pytest.fixture
def aws():
    with mock_aws():
        sm = boto3.client("secretsmanager", region_name=REGION)
        for sid in ("databricks_token_sync", "databricks_token_secret"):
            sm.create_secret(Name=sid, SecretString=json.dumps({"token": "dapi-test"}))
        sqs = boto3.client("sqs", region_name=REGION)
        q = sqs.create_queue(QueueName="glue-uc-sql-queries-queue")["QueueUrl"]
        glue = boto3.client("glue", region_name=REGION)
        yield types.SimpleNamespace(sqs=sqs, glue=glue, queue_url=q)


def drain(sqs, url):
    out = []
    while True:
        r = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
        msgs = r.get("Messages", [])
        if not msgs:
            return out
        for m in msgs:
            out.append(m["Body"])
            sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
