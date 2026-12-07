"""
What a refusal by AWS means: the one place that reads the error code and the status of a botocore ClientError.

A request that got no answer at all (offline) is a botocore BotoCoreError, which needs no reading: it passes.
"""

from botocore.exceptions import ClientError

# The error codes with which AWS refuses a request for a reason that passes: throttling, and credentials that have
# expired (which are renewed outside this process). A status of 429 or of 500 and above is a passing refusal too.
TRANSIENT_CODES = frozenset({"ExpiredToken", "ExpiredTokenException", "RequestExpired", "RequestLimitExceeded", "RequestTimeout", "SlowDown", "Throttling", "ThrottlingException"})


def error_code(error: ClientError) -> str | None:
    """The code with which AWS refused a request, e.g. "AccessDenied" (None if the answer has none)."""
    code = error.response.get("Error", {}).get("Code")
    return None if code is None else str(code)


def is_transient(error: ClientError) -> bool:
    """True if AWS refused a request for a reason that passes, so that the request is worth making again later."""
    status = int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
    return status == 429 or status >= 500 or error_code(error) in TRANSIENT_CODES


def is_missing(error: ClientError) -> bool:
    """True if S3 refused a read because there is no object with the key."""
    return error_code(error) in ("NoSuchKey", "404")


def is_no_bucket(error: ClientError) -> bool:
    """True if S3 refused a request because the bucket does not exist."""
    return error_code(error) == "NoSuchBucket"


def is_denied(error: ClientError) -> bool:
    """True if AWS refused a request because these credentials are not allowed to make it."""
    return error_code(error) == "AccessDenied"
