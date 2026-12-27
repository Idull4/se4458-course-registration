"""Look up the status of a Step Functions execution.

Used to decide whether a claim or lock held by an earlier execution is stale
(that execution was aborted, timed out or failed without cleaning up)."""
import boto3
from botocore.exceptions import ClientError

from reglib.errors import log

DEAD_STATUSES = ("ABORTED", "TIMED_OUT", "FAILED")
_sfn = None


def execution_status(execution_arn):
    """Return RUNNING / SUCCEEDED / FAILED / TIMED_OUT / ABORTED, or None if unknown."""
    global _sfn
    if _sfn is None:
        _sfn = boto3.client("stepfunctions")
    try:
        return _sfn.describe_execution(executionArn=execution_arn)["status"]
    except ClientError as exc:
        log("describe_execution_failed", executionArn=execution_arn, code=exc.response["Error"]["Code"])
        return None
    except Exception as exc:  # not an ARN (local runs) or no network
        log("describe_execution_failed", executionArn=execution_arn, message=str(exc))
        return None


def is_dead(execution_arn):
    """True only when we positively know the execution is over without cleanup."""
    return bool(execution_arn) and execution_status(execution_arn) in DEAD_STATUSES
