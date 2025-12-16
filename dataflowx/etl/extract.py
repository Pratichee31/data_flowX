"""
Data Extraction Module

Handles extraction of raw data from S3 storage and registers metadata
about ingested files.
"""

import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import tempfile
import uuid

import pandas as pd

from dataflowx.config import s3_config
from dataflowx.io.s3_utils import S3Client

logger = logging.getLogger(__name__)


class DataExtractor:
    """
    Extracts raw data from S3 storage for processing.
    
    Responsibilities:
    - Discover new files in S3 raw data prefixes
    - Download files to local staging area
    - Track file metadata for lineage
    - Handle multiple file formats (Parquet, CSV, JSON)
    
    Example usage:
        extractor = DataExtractor()
        files = extractor.discover_files("iot", "2024/01/15")
        for file_info, df in extractor.extract_batch(files):
            process(df)
    """
    
    def __init__(
        self,
        s3_client: Optional[S3Client] = None,
        staging_dir: Optional[str] = None
    ):
        """
        Initialize data extractor.
        
        Args:
            s3_client: S3 client instance
            staging_dir: Local directory for staging downloaded files
        """
        self.s3_client = s3_client or S3Client()
        self.staging_dir = staging_dir or tempfile.mkdtemp(prefix="dataflowx_staging_")
        Path(self.staging_dir).mkdir(parents=True, exist_ok=True)
        
        logger.info(f"DataExtractor initialized with staging dir: {self.staging_dir}")
    
    def discover_files(
        self,
        data_type: str,
        date_prefix: Optional[str] = None,
        hour: Optional[int] = None
    ) -> List[Dict]:
        """
        Discover files in S3 for a given data type and time period.
        
        Args:
            data_type: Type of data ('iot' or 'business')
            date_prefix: Date prefix (e.g., 'year=2024/month=01/day=15')
            hour: Specific hour to filter (0-23)
            
        Returns:
            List of file metadata dictionaries
        """
        base_prefix = (
            s3_config.raw_iot_prefix if data_type == "iot" 
            else s3_config.raw_business_prefix
        )
        
        # Build full prefix
        prefix = base_prefix
        if date_prefix:
            prefix = f"{prefix}/{date_prefix}"
        if hour is not None:
            prefix = f"{prefix}/hour={hour:02d}"
        
        logger.info(f"Discovering files with prefix: {prefix}")
        
        files = self.s3_client.list_files(prefix)
        
        # Enrich with additional metadata
        enriched_files = []
        for f in files:
            enriched_files.append({
                **f,
                "data_type": data_type,
                "discovered_at": datetime.utcnow().isoformat(),
                "batch_id": self._extract_batch_id(f["key"]),
            })
        
        logger.info(f"Discovered {len(enriched_files)} files for {data_type}")
        return enriched_files
    
    def _extract_batch_id(self, s3_key: str) -> str:
        """Extract batch ID from S3 key."""
        filename = Path(s3_key).stem
        if filename.startswith("batch_"):
            return filename.replace("batch_", "")
        return filename
    
    def download_file(
        self,
        s3_key: str,
        local_filename: Optional[str] = None
    ) -> Tuple[str, Dict]:
        """
        Download a single file from S3.
        
        Args:
            s3_key: S3 object key
            local_filename: Optional custom filename
            
        Returns:
            Tuple of (local_path, metadata)
        """
        if local_filename is None:
            local_filename = Path(s3_key).name
        
        local_path = os.path.join(self.staging_dir, local_filename)
        
        # Get file metadata before download
        metadata = self.s3_client.get_file_metadata(s3_key) or {}
        
        start_time = datetime.utcnow()
        success = self.s3_client.download_file(s3_key, local_path)
        download_time = (datetime.utcnow() - start_time).total_seconds()
        
        if not success:
            raise RuntimeError(f"Failed to download {s3_key}")
        
        metadata.update({
            "local_path": local_path,
            "download_time_seconds": download_time,
            "downloaded_at": datetime.utcnow().isoformat()
        })
        
        logger.info(f"Downloaded {s3_key} to {local_path} in {download_time:.2f}s")
        return local_path, metadata
    
    def extract_dataframe(
        self,
        s3_key: str,
        file_format: Optional[str] = None
    ) -> Tuple[pd.DataFrame, Dict]:
        """
        Extract data from S3 directly as a DataFrame.
        
        Args:
            s3_key: S3 object key
            file_format: File format (auto-detected if not provided)
            
        Returns:
            Tuple of (DataFrame, metadata)
        """
        start_time = datetime.utcnow()
        
        df = self.s3_client.download_dataframe(s3_key, file_format=file_format)
        
        if df is None:
            raise RuntimeError(f"Failed to extract DataFrame from {s3_key}")
        
        extraction_time = (datetime.utcnow() - start_time).total_seconds()
        
        metadata = {
            "s3_key": s3_key,
            "row_count": len(df),
            "column_count": len(df.columns),
            "columns": list(df.columns),
            "extraction_time_seconds": extraction_time,
            "extracted_at": datetime.utcnow().isoformat(),
            "memory_usage_bytes": df.memory_usage(deep=True).sum()
        }
        
        logger.info(f"Extracted {len(df)} rows from {s3_key} in {extraction_time:.2f}s")
        return df, metadata
    
    def extract_batch(
        self,
        files: List[Dict],
        max_files: Optional[int] = None
    ):
        """
        Extract multiple files as a generator.
        
        Args:
            files: List of file metadata from discover_files
            max_files: Maximum number of files to process
            
        Yields:
            Tuples of (file_metadata, DataFrame)
        """
        files_to_process = files[:max_files] if max_files else files
        
        for file_info in files_to_process:
            try:
                df, extraction_metadata = self.extract_dataframe(file_info["key"])
                combined_metadata = {**file_info, **extraction_metadata}
                yield combined_metadata, df
            except Exception as e:
                logger.error(f"Failed to extract {file_info['key']}: {e}")
                yield {**file_info, "error": str(e)}, None
    
    def register_ingestion(
        self,
        file_metadata: Dict,
        db_client=None
    ) -> str:
        """
        Register file ingestion in the database for lineage tracking.
        
        Args:
            file_metadata: Metadata about the ingested file
            db_client: Database client (optional)
            
        Returns:
            Ingestion ID
        """
        ingestion_id = str(uuid.uuid4())
        
        # For now, just log the ingestion
        # In production, this would write to a lineage/audit table
        logger.info(
            f"Registered ingestion {ingestion_id}: "
            f"{file_metadata.get('s3_key', 'unknown')} "
            f"({file_metadata.get('row_count', 0)} rows)"
        )
        
        return ingestion_id
    
    def cleanup_staging(self):
        """Clean up staging directory."""
        import shutil
        if os.path.exists(self.staging_dir):
            shutil.rmtree(self.staging_dir)
            logger.info(f"Cleaned up staging directory: {self.staging_dir}")


def create_date_prefix(
    year: int,
    month: int,
    day: int
) -> str:
    """Create a date prefix string for S3 paths."""
    return f"year={year}/month={month:02d}/day={day:02d}"


def get_current_date_prefix() -> str:
    """Get date prefix for current date."""
    now = datetime.utcnow()
    return create_date_prefix(now.year, now.month, now.day)


if __name__ == "__main__":
    # Example usage
    print("Date prefix examples:")
    print(f"Current: {get_current_date_prefix()}")
    print(f"Custom: {create_date_prefix(2024, 1, 15)}")
