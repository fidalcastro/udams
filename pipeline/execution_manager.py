"""Execution environment and directory management"""
import os
import uuid
from pathlib import Path
from typing import Dict, Any
from pipeline.models import ExecutionEnvironment, StudyInfo
from utils.logger import get_logger

logger = get_logger("ExecutionManager")

class ExecutionManager:
    """Manages execution directories and environment setup"""
    
    def __init__(self, base_path: str = "executions"):
        self.base_path = Path(base_path)
        self.base_path.mkdir(exist_ok=True)
    
    def create_execution_env(
        self, 
        exec_id: uuid.UUID, 
        study_name: str, 
        environment: str,
        s3_bucket: str = "clini-expert-artifacts"
    ) -> ExecutionEnvironment:
        """Create execution environment with directory structure"""
        
        # Create nested directory structure: executions/{study_name}/{environment}/{exec_id}
        exec_base = self.base_path / study_name / environment / str(exec_id)
        
        directories = {
            "base_dir": str(exec_base),
            "tf_dir": str(exec_base / "terraform"),
            "ansible_dir": str(exec_base / "ansible"),
            "output_dir": str(exec_base / "outputs"),
        }
        
        logger.info("Creating execution environment", 
                   exec_id=str(exec_id), 
                   study_name=study_name,
                   base_dir=directories["base_dir"])
        
        return ExecutionEnvironment(
            exec_id=exec_id,
            study_name=study_name,
            environment=environment,
            s3_bucket=s3_bucket,
            **directories
        )
    
    def cleanup_execution_env(self, exec_env: ExecutionEnvironment, keep_outputs: bool = True) -> None:
        """Clean up execution directories, optionally keeping outputs"""
        import shutil
        
        base_path = Path(exec_env.base_dir)
        if not base_path.exists():
            return
            
        if keep_outputs and Path(exec_env.output_dir).exists():
            # Move outputs to a permanent location
            permanent_outputs = self.base_path / "archived" / exec_env.study_name / str(exec_env.exec_id)
            permanent_outputs.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(exec_env.output_dir, str(permanent_outputs))
            logger.info("Outputs archived", archived_to=str(permanent_outputs))
        
        # Remove execution directory
        if base_path.exists():
            shutil.rmtree(base_path)
            logger.info("Execution directory cleaned up", exec_id=str(exec_env.exec_id))

def get_study_info(study_name: str) -> StudyInfo:
    """Retrieve study information (mock implementation)"""
    # In real implementation, this would fetch from DAO or config service
    study_configs = {
        "clinical_trial_alpha": StudyInfo(
            study_id="ct_alpha_001",
            study_name=study_name,
            region="ap-south-1",
            vpc_cidr="10.1.0.0/16",
            instance_type="t3.small",
            key_pair_name="cliniexpert-test-key",
            ssh_private_key_path="~/.ssh/id_ed25519",
            tags={
                "Project": "CliniExpert",
                "Environment": "research",
                "Cost-Center": "clinical-trials"
            }
        ),
        "data_processing_beta": StudyInfo(
            study_id="dp_beta_002", 
            study_name=study_name,
            region="ap-south-1",
            vpc_cidr="10.2.0.0/16",
            instance_type="t3.medium",
            key_pair_name="cliniexpert-test-key",
            ssh_private_key_path="~/.ssh/id_ed25519",
            tags={
                "Project": "CliniExpert",
                "Environment": "processing",
                "Cost-Center": "data-ops"
            }
        )
    }
    
    return study_configs.get(
        study_name, 
        StudyInfo(
            study_id=f"default_{study_name[:10]}",
            study_name=study_name,
            region="ap-south-1",
            key_pair_name="cliniexpert-test-key",
            ssh_private_key_path="~/.ssh/id_ed25519"
        )
    )