"""Error types and a handler decorator shared by all Lambda functions.

Step Functions matches on the *class name* of the exception raised by a
Lambda function (the ``errorType`` field). The workflow definition retries
``TransientError`` and sends ``PermanentError`` straight to its Catch block.
"""
import functools
import json
import os

from botocore.exceptions import ClientError, EndpointConnectionError, ConnectTimeoutError, ReadTimeoutError


class TransientError(Exception):
    """A temporary failure (throttling, timeouts, transaction conflicts).

    The workflow retries these with exponential backoff.
    """


class PermanentError(Exception):
    """A failure that will not go away by retrying (bad data, missing object,
    an unavailable downstream provider). The workflow catches these."""


# DynamoDB / S3 error codes that are safe to retry.
TRANSIENT_CODES = {
    "ProvisionedThroughputExceededException",
    "ThrottlingException",
    "Throttling",
    "RequestLimitExceeded",
    "InternalServerError",
    "InternalError",
    "ServiceUnavailable",
    "SlowDown",
    "TransactionInProgressException",
}


def log(event, **fields):
    """Structured JSON log line (searchable in CloudWatch Logs Insights)."""
    record = {"event": event, "function": os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "local")}
    record.update(fields)
    print(json.dumps(record, default=str))


def lambda_handler(func):
    """Wrap a handler so AWS SDK errors are classified as transient or permanent."""

    @functools.wraps(func)
    def wrapper(event, context):
        try:
            return func(event, context)
        except (TransientError, PermanentError) as exc:
            log("handler_error", errorType=type(exc).__name__, message=str(exc))
            raise
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            log("aws_client_error", code=code, message=str(exc))
            if code in TRANSIENT_CODES:
                raise TransientError(f"{code}: {exc}") from exc
            raise
        except (EndpointConnectionError, ConnectTimeoutError, ReadTimeoutError) as exc:
            log("aws_connection_error", message=str(exc))
            raise TransientError(str(exc)) from exc

    return wrapper


def simulation_enabled():
    return os.environ.get("ALLOW_FAILURE_SIMULATION", "false").lower() == "true"
