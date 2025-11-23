import boto3
import json
from datetime import datetime

import boto3
import json
from datetime import datetime

def lambda_handler(event, context):
    """
    - Reads a file from S3 using bucket/key from event
    - Counts characters
    - Returns metadata including timestamp
    - handles invalid events
    """

    if "bucket" not in event or "key" not in event:
        return {
            "status": "error",
            "message": "Missing required fields: bucket and key"
        }

    bucket = event["bucket"]
    key = event["key"]

    # --- Read file from S3 ---
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=key)

    content = response["Body"].read().decode("utf-8")
    length = len(content)

    return {
        "status": "success",
        "bucket": bucket,
        "key": key,
        "length": length,
        "uppercase": content.upper(),
        "timestamp": datetime.utcnow().isoformat()
    }