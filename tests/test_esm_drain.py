import io
import json
import urllib.error
import urllib.request
import uuid
import zipfile

import pytest
from conftest import ENDPOINT

_LAMBDA_ROLE = "arn:aws:iam::000000000000:role/lambda-role"

_COPY_CODE = """
import os
import boto3

def handler(event, context):
    ddb = boto3.client("dynamodb")
    for record in event["Records"]:
        if record["eventName"] == "INSERT":
            ddb.put_item(
                TableName=os.environ["TARGET_TABLE"],
                Item={"pk": record["dynamodb"]["Keys"]["pk"]},
            )
"""

_FAIL_CODE = """
def handler(event, context):
    raise RuntimeError("always fails")
"""


def _zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("index.py", code)
    return buf.getvalue()


def _drain(**params):
    query = "&".join(f"{k}={v}" for k, v in params.items())
    req = urllib.request.Request(f"{ENDPOINT}/_ministack/esm/drain?{query}", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read())


def _stream_table(ddb, name):
    ddb.create_table(
        TableName=name,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    return ddb.describe_table(TableName=name)["Table"]["LatestStreamArn"]


def _function(lam, name, code, env=None):
    lam.create_function(
        FunctionName=name,
        Runtime="python3.12",
        Role=_LAMBDA_ROLE,
        Handler="index.handler",
        Code={"ZipFile": _zip(code)},
        Environment={"Variables": env or {}},
    )


def test_esm_drain_returns_after_a_chain_of_stream_triggers(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    a, b, c = (f"drain-{t}-{suffix}" for t in "abc")
    stream_a = _stream_table(ddb, a)
    stream_b = _stream_table(ddb, b)
    ddb.create_table(
        TableName=c,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    _function(lam, f"copy-a-{suffix}", _COPY_CODE, {"TARGET_TABLE": b})
    _function(lam, f"copy-b-{suffix}", _COPY_CODE, {"TARGET_TABLE": c})
    esm_a = lam.create_event_source_mapping(
        FunctionName=f"copy-a-{suffix}", EventSourceArn=stream_a, StartingPosition="LATEST")["UUID"]
    esm_b = lam.create_event_source_mapping(
        FunctionName=f"copy-b-{suffix}", EventSourceArn=stream_b, StartingPosition="LATEST")["UUID"]
    try:
        ddb.put_item(TableName=a, Item={"pk": {"S": "item-1"}})

        assert _drain(UUID=esm_a) == (200, {"drained": True})
        assert _drain(UUID=esm_b) == (200, {"drained": True})

        assert ddb.get_item(TableName=c, Key={"pk": {"S": "item-1"}}).get("Item") == {"pk": {"S": "item-1"}}
    finally:
        lam.delete_event_source_mapping(UUID=esm_a)
        lam.delete_event_source_mapping(UUID=esm_b)


def test_esm_drain_filters_by_function_name(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    source, target = f"drain-fn-src-{suffix}", f"drain-fn-dst-{suffix}"
    stream = _stream_table(ddb, source)
    ddb.create_table(
        TableName=target,
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    fn = f"copy-fn-{suffix}"
    _function(lam, fn, _COPY_CODE, {"TARGET_TABLE": target})
    esm = lam.create_event_source_mapping(
        FunctionName=fn, EventSourceArn=stream, StartingPosition="LATEST")["UUID"]
    try:
        ddb.put_item(TableName=source, Item={"pk": {"S": "item-1"}})

        assert _drain(FunctionName=fn) == (200, {"drained": True})

        assert "Item" in ddb.get_item(TableName=target, Key={"pk": {"S": "item-1"}})
    finally:
        lam.delete_event_source_mapping(UUID=esm)


def test_esm_drain_times_out_on_a_failing_batch(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    table = f"drain-fail-{suffix}"
    stream = _stream_table(ddb, table)
    fn = f"fail-{suffix}"
    _function(lam, fn, _FAIL_CODE)
    esm = lam.create_event_source_mapping(
        FunctionName=fn, EventSourceArn=stream, StartingPosition="LATEST")["UUID"]
    try:
        ddb.put_item(TableName=table, Item={"pk": {"S": "item-1"}})

        status, body = _drain(UUID=esm, timeout=2)

        assert status == 408
        assert body["drained"] is False
        [pending] = body["EventSourceMappings"]
        assert pending["UUID"] == esm
        assert pending["EventSourceArn"] == stream
        assert pending["PendingRecords"] == 1
    finally:
        lam.delete_event_source_mapping(UUID=esm)


def test_esm_drain_ignores_mappings_in_other_accounts(lam, ddb):
    suffix = uuid.uuid4().hex[:8]
    table = f"drain-acct-{suffix}"
    stream = _stream_table(ddb, table)
    fn = f"fail-acct-{suffix}"
    _function(lam, fn, _FAIL_CODE)
    esm = lam.create_event_source_mapping(
        FunctionName=fn, EventSourceArn=stream, StartingPosition="LATEST")["UUID"]
    try:
        ddb.put_item(TableName=table, Item={"pk": {"S": "item-1"}})

        assert _drain(FunctionName=fn, account="999999999999", timeout=2) == (200, {"drained": True})
        assert _drain(FunctionName=fn, account="000000000000", timeout=1)[0] == 408
    finally:
        lam.delete_event_source_mapping(UUID=esm)


def test_esm_drain_rejects_a_bad_account():
    status, body = _drain(account="123")

    assert status == 400
    assert body["__type"] == "InvalidAccountID"


def test_esm_drain_with_no_matching_mapping_returns_at_once():
    assert _drain(UUID="no-such-mapping") == (200, {"drained": True})


@pytest.mark.parametrize("timeout", ["0", "-1", "301", "soon"])
def test_esm_drain_rejects_a_bad_timeout(timeout):
    status, body = _drain(timeout=timeout)

    assert status == 400
    assert body["__type"] == "InvalidParameterValue"
