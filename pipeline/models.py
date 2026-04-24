"""Pydantic models for pipeline execution data"""
from pydantic import BaseModel, Field, field_validator, ConfigDict
from typing import Dict, Any, List, Optional, Union
from enum import Enum
import uuid
from datetime import datetime

class StepType(str, Enum):
    """Enum for step types"""
    TERRAFORM = "terraform"
    ANSIBLE = "ansible"
    ARCHIVE = "archive"
    DATA_EXTRACTION = "data_extraction"
    DATA_VALIDATION = "data_validation"
    S3_UPLOAD = "s3_upload"
    PRE_HOOK = "pre_hook"
    POST_HOOK = "post_hook"

class ExecutionEnvironment(BaseModel):
    """Model for execution environment setup"""
    model_config = ConfigDict(arbitrary_types_allowed=True)
    
    exec_id: uuid.UUID = Field(..., description="Unique execution ID")
    study_name: str = Field(..., description="Study name for grouping")
    environment: str = Field(..., description="Environment (dev/staging/prod)")
    base_dir: str = Field(..., description="Base execution directory")
    tf_dir: str = Field(..., description="Terraform working directory")
    ansible_dir: str = Field(..., description="Ansible working directory")
    output_dir: str = Field(..., description="Output storage directory")
    s3_bucket: str = Field(..., description="S3 bucket for artifacts")
    
    @field_validator('base_dir', 'tf_dir', 'ansible_dir', 'output_dir')
    @classmethod
    def validate_directories(cls, v: str) -> str:
        """Ensure directories exist or can be created"""
        import os
        os.makedirs(v, exist_ok=True)
        return v

class StudyInfo(BaseModel):
    """Model for study information and configuration"""
    study_id: str = Field(..., description="Unique study identifier")
    study_name: str = Field(..., description="Human readable study name")
    region: str = Field(default="us-east-1", description="AWS region")
    vpc_cidr: str = Field(default="10.0.0.0/16", description="VPC CIDR block")
    instance_type: str = Field(default="t3.micro", description="EC2 instance type")
    key_pair_name: Optional[str] = Field(default=None, description="AWS key pair name registered in EC2")
    ssh_private_key_path: str = Field(default="~/.ssh/id_ed25519", description="Local path to SSH private key")
    tags: Dict[str, str] = Field(default_factory=dict, description="Resource tags")
    
    @field_validator('vpc_cidr')
    @classmethod
    def validate_cidr(cls, v: str) -> str:
        """Basic CIDR validation"""
        import ipaddress
        try:
            ipaddress.ip_network(v)
            return v
        except ValueError:
            raise ValueError(f"Invalid CIDR block: {v}")

class TerraformConfig(BaseModel):
    """Model for Terraform configuration"""
    study_info: StudyInfo = Field(..., description="Study configuration")
    backend_config: Dict[str, str] = Field(..., description="Terraform backend configuration")
    variables: Dict[str, Any] = Field(default_factory=dict, description="Terraform variables")
    
class TerraformOutputs(BaseModel):
    """Model for Terraform outputs"""
    vpc_id: str = Field(..., description="Created VPC ID")
    subnet_id: str = Field(..., description="Created subnet ID")
    instance_id: str = Field(..., description="Created EC2 instance ID")
    public_ip: str = Field(..., description="EC2 public IP address")
    private_ip: str = Field(..., description="EC2 private IP address")
    security_group_id: str = Field(..., description="Security group ID")
    
class AnsibleConfig(BaseModel):
    """Model for Ansible configuration"""
    inventory_hosts: List[str] = Field(..., description="Target hosts")
    playbook_vars: Dict[str, Any] = Field(default_factory=dict, description="Ansible variables")
    ssh_key_path: Optional[str] = Field(default=None, description="Path to SSH private key")
    ssh_user: str = Field(default="ubuntu", description="SSH username")
    
class AnsibleOutputs(BaseModel):
    """Model for Ansible execution outputs"""
    playbook_status: str = Field(..., description="Playbook execution status")
    tasks_completed: int = Field(..., description="Number of completed tasks")
    tasks_failed: int = Field(default=0, description="Number of failed tasks")
    deployment_info: Dict[str, Any] = Field(default_factory=dict, description="Deployment details")
    
class ExecutionManifest(BaseModel):
    """Model for execution manifest"""
    exec_id: uuid.UUID = Field(..., description="Execution ID")
    study_name: str = Field(..., description="Study name")
    environment: str = Field(..., description="Environment")
    timestamp: datetime = Field(default_factory=datetime.now, description="Execution timestamp")
    terraform_outputs: Optional[TerraformOutputs] = Field(None, description="Terraform results")
    ansible_outputs: Optional[AnsibleOutputs] = Field(None, description="Ansible results")
    artifacts: Dict[str, str] = Field(default_factory=dict, description="Artifact locations")
    status: str = Field(..., description="Overall execution status")
    
class PreStepContext(BaseModel):
    """Model for pre-step context and configuration"""
    step_type: StepType = Field(..., description="Type of step being prepared")
    exec_env: ExecutionEnvironment = Field(..., description="Execution environment")
    study_info: Optional[StudyInfo] = Field(None, description="Study information")
    previous_outputs: Dict[str, Any] = Field(default_factory=dict, description="Previous step outputs")
    
class PostStepContext(BaseModel):
    """Model for post-step context and outputs"""
    step_type: StepType = Field(..., description="Type of step that was executed")
    step_outputs: Dict[str, Any] = Field(..., description="Step execution outputs")
    exec_env: ExecutionEnvironment = Field(..., description="Execution environment")
    success: bool = Field(..., description="Whether step succeeded")
    error_message: Optional[str] = Field(None, description="Error message if failed")