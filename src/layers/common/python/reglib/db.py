"""DynamoDB access helpers. Table names come from environment variables set
by the SAM template, so the same code works in every stack/environment."""
import os
from decimal import Decimal

import boto3

_dynamodb = None
_client = None


def resource():
    global _dynamodb
    if _dynamodb is None:
        _dynamodb = boto3.resource("dynamodb")
    return _dynamodb


def client():
    global _client
    if _client is None:
        _client = boto3.client("dynamodb")
    return _client


def reset_clients():
    """Used by the unit tests after moto starts."""
    global _dynamodb, _client
    _dynamodb = None
    _client = None


def table_name(logical):
    return os.environ[f"{logical}_TABLE"]


def table(logical):
    """logical is one of STUDENTS, COURSES, ACADEMIC_HISTORY, ENROLLMENTS, REGISTRATIONS."""
    return resource().Table(table_name(logical))


def query_all(tbl, **kwargs):
    """Query with automatic pagination."""
    items = []
    while True:
        resp = tbl.query(**kwargs)
        items.extend(resp.get("Items", []))
        if "LastEvaluatedKey" not in resp:
            return items
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


def plain(value):
    """Convert DynamoDB Decimals into int/float so results are JSON serialisable
    for Step Functions."""
    if isinstance(value, list):
        return [plain(v) for v in value]
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


# Key helpers -----------------------------------------------------------------

def section_sk(semester, section_id):
    return f"SECTION#{semester}#{section_id}"


def term_sk(semester):
    return f"TERM#{semester}"


def enrollment_sk(semester, course_id):
    return f"{semester}#{course_id}"
