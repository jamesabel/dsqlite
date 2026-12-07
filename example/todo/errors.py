"""What can go wrong when the application asks the bucket for something itself, instead of leaving it to the background syncing."""

from awsimple import AWSimpleException
from botocore.exceptions import BotoCoreError, ClientError

from dsqlite import DSQLiteError

# What a request to the bucket can raise: no connection or no credentials (botocore's BotoCoreError), a refusal by AWS
# (ClientError), what awsimple says of either, and what dsqlite finds there, such as a bucket that does not exist.
# None of them is a fault of the application: it says what happened and carries on with the local database.
BUCKET_ERRORS = (BotoCoreError, ClientError, AWSimpleException, DSQLiteError)
