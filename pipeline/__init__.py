"""Enhanced CliniExpert Pipeline Package

This package provides comprehensive pipeline orchestration with:
- Pre/Post step hooks for advanced workflow control
- Execution environment management with directory structures
- Terraform/Ansible integration for infrastructure deployment  
- Pydantic models for type safety throughout
- S3 integration for artifact and manifest storage
- Enhanced DAO with composite locking
"""

from .builder import Pipeline, build_pipeline
from .steps import (
    STEP_RUNNERS, UC_REGISTRY, 
    run_step_with_hooks,
    register_pre_step_hook, 
    register_post_step_hook
)
from .models import (
    StepType, ExecutionEnvironment, StudyInfo,
    TerraformConfig, TerraformOutputs,
    AnsibleConfig, AnsibleOutputs,
    ExecutionManifest, PreStepContext, PostStepContext
)
from .execution_manager import ExecutionManager, get_study_info
from .s3_manager import S3Manager

__all__ = [
    # Main pipeline components
    "Pipeline",
    "build_pipeline", 
    
    # Step execution
    "STEP_RUNNERS",
    "UC_REGISTRY", 
    "run_step_with_hooks",
    "register_pre_step_hook",
    "register_post_step_hook",
    
    # Pydantic models
    "StepType",
    "ExecutionEnvironment",
    "StudyInfo", 
    "TerraformConfig",
    "TerraformOutputs",
    "AnsibleConfig",
    "AnsibleOutputs",
    "ExecutionManifest",
    "PreStepContext",
    "PostStepContext",
    
    # Environment and storage management
    "ExecutionManager",
    "get_study_info",
    "S3Manager",
]