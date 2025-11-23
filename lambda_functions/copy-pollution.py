import boto3
import os

s3 = boto3.client('s3')

def lambda_handler(event, context):
    source_bucket = os.environ['SOURCE_BUCKET']
    source_prefix = 'pollution/1979 - Zelena 27, Lviv, Ukraine/'  # e.g. pollution/1979 - Zelena 27, Lviv, Ukraine/
    
    dest_bucket = os.environ['DEST_BUCKET']
    dest_prefix = 'pollution/'    
    
    print(dest_bucket)
    paginator = s3.get_paginator('list_objects_v2')
    
    for page in paginator.paginate(Bucket=source_bucket, Prefix=source_prefix):
        if 'Contents' not in page:
            print("No files found under prefix:", source_prefix)
            return
        
        for obj in page['Contents']:
            source_key = obj['Key']
            
            # Remove the source_prefix part to get subpaths
            relative_key = source_key[len(source_prefix):]
            
            # Destination key includes the DEST_PREFIX
            dest_key = f"{dest_prefix}{relative_key}"
            
            print(f"Copying {source_key} → {dest_key}")

            s3.copy(
                {
                    'Bucket': source_bucket,
                    'Key': source_key
                },
                dest_bucket,
                dest_key
            )
    
    return {
        "status": "success",
        "message": f"Files copied from {source_prefix} to {dest_prefix}"
    }