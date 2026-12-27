"""Glue between the ASL interpreter and the local handlers / mocked AWS."""
import json
import pathlib

import boto3

from asl_interpreter import Interpreter

ROOT = pathlib.Path(__file__).resolve().parent.parent
LAMBDA_SUBSTITUTIONS = {
    "ValidateRequestFunctionArn": "ValidateRequestFunction",
    "AcquireStudentLockFunctionArn": "AcquireStudentLockFunction",
    "CheckEligibilityFunctionArn": "CheckEligibilityFunction",
    "CheckTuitionFunctionArn": "CheckTuitionFunction",
    "LoadStudentContextFunctionArn": "LoadStudentContextFunction",
    "CheckCourseFunctionArn": "CheckCourseFunction",
    "ResolveConflictsFunctionArn": "ResolveConflictsFunction",
    "EnrollCourseFunctionArn": "EnrollCourseFunction",
    "FinalizeRegistrationFunctionArn": "FinalizeRegistrationFunction",
    "SendNotificationFunctionArn": "SendNotificationFunction",
    "GenerateReportFunctionArn": "GenerateReportFunction",
}


def load_definition(file_name, substitutions):
    text = (ROOT / "statemachine" / file_name).read_text()
    for key, value in substitutions.items():
        text = text.replace("${" + key + "}", value)
    return json.loads(text)


def _dynamodb_update_item(params):
    boto3.client("dynamodb").update_item(**params)
    return {}


def make_interpreter(file_name, aws, retry_sleep=0.0):
    subs = {k: f"arn:local:lambda:{v}" for k, v in LAMBDA_SUBSTITUTIONS.items()}
    subs.update(RegistrationsTableName=aws["tables"]["REGISTRATIONS"], ActiveSemester="2026-FALL")
    resources = {f"arn:local:lambda:{v}": (lambda h: (lambda payload: h(payload, None)))(aws["handlers"][v])
                 for v in LAMBDA_SUBSTITUTIONS.values()}
    resources["arn:aws:states:::dynamodb:updateItem"] = _dynamodb_update_item
    return Interpreter(load_definition(file_name, subs), resources, retry_sleep=retry_sleep)


def s3_object_created_event(bucket, key):
    """Shape of the event EventBridge delivers for an S3 'Object Created' notification."""
    return {
        "version": "0", "id": "local-event", "detail-type": "Object Created", "source": "aws.s3",
        "account": "123456789012", "region": "eu-central-1", "resources": [f"arn:aws:s3:::{bucket}"],
        "detail": {"version": "0", "bucket": {"name": bucket},
                   "object": {"key": key, "size": 100, "etag": "x"}, "reason": "PutObject"},
    }


def run_registration_file(aws, file_name):
    key = f"incoming/{file_name}"
    body = (ROOT / "test-data" / file_name).read_bytes()
    aws["s3"].put_object(Bucket="test-incoming", Key=key, Body=body)
    return make_interpreter("registration.asl.json", aws).run(s3_object_created_event("test-incoming", key))


def registration_record(aws, registration_id):
    from boto3.dynamodb.conditions import Key
    items = aws["dynamodb"].Table(aws["tables"]["REGISTRATIONS"]).query(
        KeyConditionExpression=Key("pk").eq(registration_id))["Items"]
    meta = next((i for i in items if i["sk"] == "META"), {})
    courses = {f"{i['courseId']}-{i['sectionId']}": (i["registrationStatus"] if i["registrationStatus"] == "APPROVED"
                                                     else i.get("rejectionReason"))
               for i in items if i["sk"].startswith("ITEM#")}
    return meta, courses
