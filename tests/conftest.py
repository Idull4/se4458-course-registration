"""Test fixtures: a moto-mocked AWS account with the tables/buckets defined in
template.yaml, the seed data loaded, and the Lambda handlers imported."""
import importlib.util
import json
import os
import pathlib
import sys

import boto3
import pytest
import yaml
from moto import mock_aws

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src" / "layers" / "common" / "python"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))

FUNCTIONS = {
    "ValidateRequestFunction": "validate_request",
    "AcquireStudentLockFunction": "acquire_student_lock",
    "CheckEligibilityFunction": "check_eligibility",
    "CheckTuitionFunction": "check_tuition",
    "LoadStudentContextFunction": "load_student_context",
    "CheckCourseFunction": "check_course",
    "ResolveConflictsFunction": "resolve_conflicts",
    "EnrollCourseFunction": "enroll_course",
    "FinalizeRegistrationFunction": "finalize_registration",
    "SendNotificationFunction": "send_notification",
    "GenerateReportFunction": "generate_report",
}
TABLE_ENV = {
    "StudentsTable": "STUDENTS", "CoursesTable": "COURSES", "AcademicHistoryTable": "ACADEMIC_HISTORY",
    "EnrollmentsTable": "ENROLLMENTS", "RegistrationsTable": "REGISTRATIONS",
}


class _Loader(yaml.SafeLoader):
    pass


def _any_tag(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    return loader.construct_mapping(node)


_Loader.add_multi_constructor("!", _any_tag)


def load_template():
    return yaml.load((ROOT / "template.yaml").read_text(), Loader=_Loader)


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # so tests can monkeypatch module attributes
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-central-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("ALLOW_FAILURE_SIMULATION", "true")
    monkeypatch.setenv("ACTIVE_SEMESTER", "2026-FALL")
    monkeypatch.setenv("REPORTS_BUCKET", "test-reports")
    with mock_aws():
        template = load_template()
        client = boto3.client("dynamodb")
        names = {}
        for logical, env in TABLE_ENV.items():
            props = dict(template["Resources"][logical]["Properties"])
            name = f"test-{logical}"
            props["TableName"] = name
            client.create_table(**{k: v for k, v in props.items()
                                   if k in ("TableName", "AttributeDefinitions", "KeySchema",
                                            "GlobalSecondaryIndexes", "BillingMode")})
            monkeypatch.setenv(f"{env}_TABLE", name)
            names[env] = name
        s3 = boto3.client("s3")
        for bucket in ("test-incoming", "test-reports"):
            s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})

        import seed_data
        seed_data.load(names, reset=False, dynamodb=boto3.resource("dynamodb"))

        from reglib import db
        db.reset_clients()
        handlers = {
            logical: load_module(f"fn_{folder}", ROOT / "src" / "functions" / folder / "app.py").handler
            for logical, folder in FUNCTIONS.items()
        }
        yield {"handlers": handlers, "tables": names, "s3": s3, "dynamodb": boto3.resource("dynamodb")}


@pytest.fixture
def scenarios():
    return json.loads((ROOT / "test-data" / "scenarios.json").read_text())
