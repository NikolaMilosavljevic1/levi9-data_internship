import json
import boto3
import os
from datetime import datetime

dynamodb = boto3.resource("dynamodb")
table_name = os.environ.get("DYNAMO_TABLE")
table = dynamodb.Table(table_name)

ALLOWED_PREFIXES = ["pollution/", "sensor/", "weather/"]

def lambda_handler(event, context):
    for record in event.get("Records", []):
        try:
            body = json.loads(record["body"])
        except json.JSONDecodeError as e:
            print(f"Failed to parse SQS body: {record['body']}")
            raise Exception(f"Invalid JSON in SQS message: {e}")  # optional: can also fail for DLQ

        if "Records" not in body or not body["Records"]:
            print(f"No S3 event found in message: {body}")
            raise Exception("Missing S3 Records in SQS message")  # optional

        s3_event = body["Records"][0]
        bucket = s3_event["s3"]["bucket"]["name"]
        key = s3_event["s3"]["object"]["key"]

        print(f"Received file: {key} in bucket: {bucket}")

        # Fail for files not in allowed folders → goes to DLQ
        if not any(key.startswith(prefix) for prefix in ALLOWED_PREFIXES):
            print(f"File {key} is not in allowed folders. Sending to DLQ.")
            raise Exception(f"File {key} not in allowed folders")

        # Extract filename
        filename = key.split("/")[-1]

        # Insert into DynamoDB
        item = {
            "file_name": filename,
            "timestamp": datetime.utcnow().isoformat(),
            "status": 0
        }

        table.put_item(Item=item)
        print(f"Inserted into DynamoDB: {item}")

    return {"statusCode": 200}