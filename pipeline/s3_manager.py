"""S3 integration for storing execution artifacts and manifests"""
import json
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from typing import Dict, Any, Optional
import uuid
from pathlib import Path
from pipeline.models import ExecutionManifest, ExecutionEnvironment
from utils.logger import get_logger

logger = get_logger("S3Manager")

class S3Manager:
    """Manages S3 operations for pipeline artifacts"""
    
    def __init__(self, bucket_name: str, region: str = "us-east-1", aws_profile: str = None):
        self.bucket_name = bucket_name
        self.region = region
        self.aws_profile = aws_profile
        
        try:
            # Use AWS profile if specified
            if aws_profile:
                session = boto3.Session(profile_name=aws_profile)
                self.s3_client = session.client('s3', region_name=region)
                logger.info("Using AWS profile for S3", profile=aws_profile, region=region)
            else:
                self.s3_client = boto3.client('s3', region_name=region)
                logger.info("Using default AWS credentials for S3", region=region)
                
            self._ensure_bucket_exists()
        except NoCredentialsError:
            logger.warning("AWS credentials not configured, S3 operations will be mocked")
            self.s3_client = None
    
    def _ensure_bucket_exists(self) -> None:
        """Ensure S3 bucket exists, create if necessary"""
        if not self.s3_client:
            return
            
        try:
            self.s3_client.head_bucket(Bucket=self.bucket_name)
            logger.info("S3 bucket confirmed", bucket=self.bucket_name)
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                try:
                    if self.region == 'us-east-1':
                        self.s3_client.create_bucket(Bucket=self.bucket_name)
                    else:
                        self.s3_client.create_bucket(
                            Bucket=self.bucket_name,
                            CreateBucketConfiguration={'LocationConstraint': self.region}
                        )
                    logger.info("S3 bucket created", bucket=self.bucket_name, region=self.region)
                except ClientError as create_error:
                    logger.error("Failed to create S3 bucket", 
                               bucket=self.bucket_name, 
                               error=str(create_error))
                    raise
            else:
                raise
    
    def upload_manifest(
        self, 
        manifest: ExecutionManifest, 
        exec_env: ExecutionEnvironment
    ) -> str:
        """Upload execution manifest to S3"""
        key = f"manifests/{exec_env.study_name}/{exec_env.environment}/{manifest.exec_id}/manifest.json"
        
        if not self.s3_client:
            # Mock S3 operation - save locally
            local_path = Path(exec_env.output_dir) / "manifest.json"
            with open(local_path, 'w') as f:
                json.dump(manifest.model_dump(mode='json'), f, indent=2, default=str)
            logger.info("Manifest saved locally (S3 mock)", path=str(local_path))
            return f"file://{local_path}"
        
        try:
            manifest_json = json.dumps(manifest.model_dump(mode='json'), indent=2, default=str)
            
            self.s3_client.put_object(
                Bucket=self.bucket_name,
                Key=key,
                Body=manifest_json,
                ContentType='application/json',
                Metadata={
                    'study-name': exec_env.study_name,
                    'environment': exec_env.environment,
                    'exec-id': str(manifest.exec_id)
                }
            )
            
            s3_uri = f"s3://{self.bucket_name}/{key}"
            logger.info("Manifest uploaded to S3", s3_uri=s3_uri)
            return s3_uri
            
        except ClientError as e:
            logger.error("Failed to upload manifest to S3", error=str(e))
            # Fallback to local storage
            local_path = Path(exec_env.output_dir) / "manifest.json"
            with open(local_path, 'w') as f:
                json.dump(manifest.model_dump(mode='json'), f, indent=2, default=str)
            return f"file://{local_path}"
    
    def upload_artifact(
        self, 
        local_path: str, 
        artifact_name: str,
        exec_env: ExecutionEnvironment
    ) -> str:
        """Upload an artifact file to S3"""
        key = f"artifacts/{exec_env.study_name}/{exec_env.environment}/{exec_env.exec_id}/{artifact_name}"
        
        if not self.s3_client:
            logger.info("Artifact kept locally (S3 mock)", path=local_path)
            return f"file://{local_path}"
        
        try:
            self.s3_client.upload_file(local_path, self.bucket_name, key)
            s3_uri = f"s3://{self.bucket_name}/{key}"
            logger.info("Artifact uploaded to S3", local_path=local_path, s3_uri=s3_uri)
            return s3_uri
            
        except ClientError as e:
            logger.error("Failed to upload artifact to S3", 
                        local_path=local_path, 
                        error=str(e))
            return f"file://{local_path}"
    
    def download_manifest(self, s3_uri: str, local_path: str) -> Optional[ExecutionManifest]:
        """Download and parse manifest from S3"""
        if not self.s3_client or not s3_uri.startswith('s3://'):
            # Handle local files
            if s3_uri.startswith('file://'):
                local_file = s3_uri[7:]  # Remove 'file://' prefix
                if Path(local_file).exists():
                    with open(local_file, 'r') as f:
                        manifest_data = json.load(f)
                    return ExecutionManifest(**manifest_data)
            return None
        
        try:
            # Parse S3 URI
            bucket, key = s3_uri[5:].split('/', 1)  # Remove 's3://' and split
            
            # Download manifest
            response = self.s3_client.get_object(Bucket=bucket, Key=key)
            manifest_data = json.loads(response['Body'].read().decode('utf-8'))
            
            return ExecutionManifest(**manifest_data)
            
        except (ClientError, json.JSONDecodeError, ValueError) as e:
            logger.error("Failed to download manifest from S3", s3_uri=s3_uri, error=str(e))
            return None