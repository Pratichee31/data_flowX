"""
S3 Utilities

Provides a client for interacting with S3-compatible storage (MinIO/LocalStack).
Handles file uploads, downloads, listing, and path management for the data pipeline.
"""

import io
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Union, BinaryIO

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pandas as pd

from dataflowx.config import s3_config

logger = logging.getLogger(__name__)


class S3Client:
    """
    Client for S3-compatible storage operations.
    
    Supports MinIO, LocalStack, or actual AWS S3.
    
    Example usage:
        client = S3Client()
        client.upload_dataframe(df, "raw/iot/2024/01/01/batch_001.parquet")
        files = client.list_files("raw/iot/2024/01/01/")
        df = client.download_dataframe("processed/iot/2024/01/01/data.parquet")
    """
    
    def __init__(
        self,
        endpoint_url: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        bucket_name: Optional[str] = None,
        region: Optional[str] = None
    ):
        """
        Initialize S3 client.
        
        Args:
            endpoint_url: S3 endpoint URL (for MinIO/LocalStack)
            access_key: AWS access key ID
            secret_key: AWS secret access key
            bucket_name: Default bucket name
            region: AWS region
        """
        self.endpoint_url = endpoint_url or s3_config.endpoint_url
        self.access_key = access_key or s3_config.access_key
        self.secret_key = secret_key or s3_config.secret_key
        self.bucket_name = bucket_name or s3_config.bucket_name
        self.region = region or s3_config.region
        
        # Initialize boto3 client with retry configuration
        self._client = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name=self.region,
            config=Config(
                signature_version="s3v4",
                retries={"max_attempts": 3, "mode": "standard"}
            )
        )
        
        logger.info(f"S3Client initialized with endpoint: {self.endpoint_url}")
    
    def create_bucket(self, bucket_name: Optional[str] = None) -> bool:
        """
        Create a bucket if it doesn't exist.
        
        Args:
            bucket_name: Bucket name (uses default if not provided)
            
        Returns:
            True if bucket was created or already exists
        """
        bucket = bucket_name or self.bucket_name
        try:
            self._client.head_bucket(Bucket=bucket)
            logger.info(f"Bucket '{bucket}' already exists")
            return True
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ["404", "NoSuchBucket"]:
                try:
                    self._client.create_bucket(Bucket=bucket)
                    logger.info(f"Created bucket '{bucket}'")
                    return True
                except ClientError as create_error:
                    logger.error(f"Failed to create bucket: {create_error}")
                    return False
            logger.error(f"Error checking bucket: {e}")
            return False
    
    def upload_file(
        self,
        local_path: Union[str, Path],
        s3_key: str,
        bucket_name: Optional[str] = None
    ) -> bool:
        """
        Upload a local file to S3.
        
        Args:
            local_path: Path to local file
            s3_key: S3 object key (path in bucket)
            bucket_name: Target bucket
            
        Returns:
            True if upload successful
        """
        bucket = bucket_name or self.bucket_name
        try:
            self._client.upload_file(str(local_path), bucket, s3_key)
            logger.info(f"Uploaded {local_path} to s3://{bucket}/{s3_key}")
            return True
        except ClientError as e:
            logger.error(f"Failed to upload file: {e}")
            return False
    
    def upload_bytes(
        self,
        data: bytes,
        s3_key: str,
        bucket_name: Optional[str] = None,
        content_type: str = "application/octet-stream"
    ) -> bool:
        """
        Upload bytes directly to S3.
        
        Args:
            data: Bytes to upload
            s3_key: S3 object key
            bucket_name: Target bucket
            content_type: MIME type
            
        Returns:
            True if upload successful
        """
        bucket = bucket_name or self.bucket_name
        try:
            self._client.put_object(
                Bucket=bucket,
                Key=s3_key,
                Body=data,
                ContentType=content_type
            )
            logger.info(f"Uploaded bytes to s3://{bucket}/{s3_key}")
            return True
        except ClientError as e:
            logger.error(f"Failed to upload bytes: {e}")
            return False
    
    def upload_dataframe(
        self,
        df: pd.DataFrame,
        s3_key: str,
        bucket_name: Optional[str] = None,
        file_format: str = "parquet"
    ) -> bool:
        """
        Upload a Pandas DataFrame to S3.
        
        Args:
            df: DataFrame to upload
            s3_key: S3 object key
            bucket_name: Target bucket
            file_format: Output format ('parquet', 'csv', 'json')
            
        Returns:
            True if upload successful
        """
        bucket = bucket_name or self.bucket_name
        buffer = io.BytesIO()
        
        try:
            if file_format == "parquet":
                df.to_parquet(buffer, index=False)
                content_type = "application/octet-stream"
            elif file_format == "csv":
                df.to_csv(buffer, index=False)
                content_type = "text/csv"
            elif file_format == "json":
                buffer.write(df.to_json(orient="records", lines=True).encode())
                content_type = "application/json"
            else:
                raise ValueError(f"Unsupported format: {file_format}")
            
            buffer.seek(0)
            self._client.put_object(
                Bucket=bucket,
                Key=s3_key,
                Body=buffer.getvalue(),
                ContentType=content_type
            )
            logger.info(f"Uploaded DataFrame ({len(df)} rows) to s3://{bucket}/{s3_key}")
            return True
        except Exception as e:
            logger.error(f"Failed to upload DataFrame: {e}")
            return False
    
    def download_file(
        self,
        s3_key: str,
        local_path: Union[str, Path],
        bucket_name: Optional[str] = None
    ) -> bool:
        """
        Download a file from S3 to local path.
        
        Args:
            s3_key: S3 object key
            local_path: Local destination path
            bucket_name: Source bucket
            
        Returns:
            True if download successful
        """
        bucket = bucket_name or self.bucket_name
        try:
            # Ensure parent directory exists
            Path(local_path).parent.mkdir(parents=True, exist_ok=True)
            self._client.download_file(bucket, s3_key, str(local_path))
            logger.info(f"Downloaded s3://{bucket}/{s3_key} to {local_path}")
            return True
        except ClientError as e:
            logger.error(f"Failed to download file: {e}")
            return False
    
    def download_bytes(
        self,
        s3_key: str,
        bucket_name: Optional[str] = None
    ) -> Optional[bytes]:
        """
        Download S3 object as bytes.
        
        Args:
            s3_key: S3 object key
            bucket_name: Source bucket
            
        Returns:
            File contents as bytes, or None on failure
        """
        bucket = bucket_name or self.bucket_name
        try:
            response = self._client.get_object(Bucket=bucket, Key=s3_key)
            return response["Body"].read()
        except ClientError as e:
            logger.error(f"Failed to download bytes: {e}")
            return None
    
    def download_dataframe(
        self,
        s3_key: str,
        bucket_name: Optional[str] = None,
        file_format: Optional[str] = None
    ) -> Optional[pd.DataFrame]:
        """
        Download S3 object as Pandas DataFrame.
        
        Args:
            s3_key: S3 object key
            bucket_name: Source bucket
            file_format: File format (auto-detected from extension if not provided)
            
        Returns:
            DataFrame or None on failure
        """
        bucket = bucket_name or self.bucket_name
        
        # Auto-detect format from extension
        if file_format is None:
            if s3_key.endswith(".parquet"):
                file_format = "parquet"
            elif s3_key.endswith(".csv"):
                file_format = "csv"
            elif s3_key.endswith(".json"):
                file_format = "json"
            else:
                file_format = "parquet"  # default
        
        try:
            data = self.download_bytes(s3_key, bucket)
            if data is None:
                return None
            
            buffer = io.BytesIO(data)
            
            if file_format == "parquet":
                return pd.read_parquet(buffer)
            elif file_format == "csv":
                return pd.read_csv(buffer)
            elif file_format == "json":
                return pd.read_json(buffer, lines=True)
            else:
                raise ValueError(f"Unsupported format: {file_format}")
        except Exception as e:
            logger.error(f"Failed to download DataFrame: {e}")
            return None
    
    def list_files(
        self,
        prefix: str = "",
        bucket_name: Optional[str] = None,
        max_keys: int = 1000
    ) -> List[dict]:
        """
        List files in S3 with given prefix.
        
        Args:
            prefix: S3 key prefix to filter
            bucket_name: Source bucket
            max_keys: Maximum number of keys to return
            
        Returns:
            List of file metadata dictionaries
        """
        bucket = bucket_name or self.bucket_name
        files = []
        
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            for page in paginator.paginate(
                Bucket=bucket,
                Prefix=prefix,
                PaginationConfig={"MaxItems": max_keys}
            ):
                for obj in page.get("Contents", []):
                    files.append({
                        "key": obj["Key"],
                        "size": obj["Size"],
                        "last_modified": obj["LastModified"].isoformat(),
                        "etag": obj["ETag"].strip('"')
                    })
            logger.info(f"Listed {len(files)} files with prefix '{prefix}'")
            return files
        except ClientError as e:
            logger.error(f"Failed to list files: {e}")
            return []
    
    def delete_file(
        self,
        s3_key: str,
        bucket_name: Optional[str] = None
    ) -> bool:
        """
        Delete a file from S3.
        
        Args:
            s3_key: S3 object key
            bucket_name: Source bucket
            
        Returns:
            True if deletion successful
        """
        bucket = bucket_name or self.bucket_name
        try:
            self._client.delete_object(Bucket=bucket, Key=s3_key)
            logger.info(f"Deleted s3://{bucket}/{s3_key}")
            return True
        except ClientError as e:
            logger.error(f"Failed to delete file: {e}")
            return False
    
    def file_exists(
        self,
        s3_key: str,
        bucket_name: Optional[str] = None
    ) -> bool:
        """
        Check if a file exists in S3.
        
        Args:
            s3_key: S3 object key
            bucket_name: Source bucket
            
        Returns:
            True if file exists
        """
        bucket = bucket_name or self.bucket_name
        try:
            self._client.head_object(Bucket=bucket, Key=s3_key)
            return True
        except ClientError:
            return False
    
    def get_file_metadata(
        self,
        s3_key: str,
        bucket_name: Optional[str] = None
    ) -> Optional[dict]:
        """
        Get metadata for an S3 object.
        
        Args:
            s3_key: S3 object key
            bucket_name: Source bucket
            
        Returns:
            Metadata dictionary or None
        """
        bucket = bucket_name or self.bucket_name
        try:
            response = self._client.head_object(Bucket=bucket, Key=s3_key)
            return {
                "key": s3_key,
                "size": response["ContentLength"],
                "last_modified": response["LastModified"].isoformat(),
                "content_type": response.get("ContentType"),
                "etag": response["ETag"].strip('"')
            }
        except ClientError:
            return None


def generate_s3_path(
    data_type: str,
    timestamp: Optional[datetime] = None,
    batch_id: Optional[str] = None,
    file_format: str = "parquet"
) -> str:
    """
    Generate a standardized S3 path for data files.
    
    Args:
        data_type: Type of data ('iot' or 'business')
        timestamp: Timestamp for partitioning
        batch_id: Unique batch identifier
        file_format: File extension
        
    Returns:
        S3 key path string
        
    Example:
        >>> generate_s3_path('iot', datetime(2024, 1, 15, 10, 30))
        'raw/iot/year=2024/month=01/day=15/hour=10/batch_abc123.parquet'
    """
    if timestamp is None:
        timestamp = datetime.utcnow()
    
    if batch_id is None:
        import uuid
        batch_id = uuid.uuid4().hex[:8]
    
    prefix = s3_config.raw_iot_prefix if data_type == "iot" else s3_config.raw_business_prefix
    
    path = (
        f"{prefix}/"
        f"year={timestamp.year}/"
        f"month={timestamp.month:02d}/"
        f"day={timestamp.day:02d}/"
        f"hour={timestamp.hour:02d}/"
        f"batch_{batch_id}.{file_format}"
    )
    return path


if __name__ == "__main__":
    # Example usage
    print("S3 path examples:")
    print(generate_s3_path("iot"))
    print(generate_s3_path("business"))
    
    # Test client initialization (won't connect without actual S3)
    client = S3Client()
    print(f"\nClient endpoint: {client.endpoint_url}")
    print(f"Client bucket: {client.bucket_name}")
