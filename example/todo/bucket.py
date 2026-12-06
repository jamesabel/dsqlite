"""The S3 bucket: creating it when syncing has found that it does not exist (dsqlite's BucketNotFoundError)."""

import logging

from awsimple import S3Access, S3BucketAlreadyExistsNotOwnedByYou
from botocore.exceptions import BotoCoreError, ClientError

from .constants import APPLICATION_NAME
from .preferences import TodoPreferences

log = logging.getLogger(APPLICATION_NAME)


def create_bucket(preferences: TodoPreferences) -> str | None:
    """
    Create the bucket of the preferences, in the region of the AWS profile.

    :return: None if the bucket is there to use, else why it is not, in words for the user
    """
    bucket = preferences.bucket
    try:
        created = S3Access(bucket, profile_name=preferences.profile_name()).create_bucket()
    except S3BucketAlreadyExistsNotOwnedByYou:
        problem = f'The name "{bucket}" is already used by a bucket of another AWS account. Bucket names are shared by everyone on AWS, so choose a different name in Preferences.'
    except ClientError as e:  # S3 refused, e.g. AccessDenied, InvalidBucketName, TooManyBuckets
        error = e.response.get("Error", {})
        problem = f'AWS did not create the bucket "{bucket}".\n\n{error.get("Code")}: {error.get("Message")}'
    except BotoCoreError as e:  # the request was not made or not answered, e.g. no connection, no credentials, or a name that can not be a bucket name
        problem = f'The bucket "{bucket}" could not be created.\n\n{e}'
    except RuntimeError as e:  # awsimple: no region is configured to create the bucket in
        problem = f'The bucket "{bucket}" could not be created: {e}'
    else:
        # Not created means that it already exists in this account, e.g. another computer has just created it.
        log.info(f'S3 bucket "{bucket}" {"created" if created else "already exists"}')
        return None
    log.warning(problem)
    return problem
