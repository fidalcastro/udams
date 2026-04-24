"""Enhanced Pipeline builder with execution environment and hooks support"""
import concurrent.futures
import hashlib
import json
import uuid
import subprocess
from typing import Dict, Any, List, Optional
from pydantic import BaseModel, Field, ConfigDict
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from utils.logger import get_logger
from dao import SqliteDao, DaoInterface, StepRecord, StepOutputs
from pipeline.steps import STEP_RUNNERS, UC_REGISTRY, run_step_with_hooks
from pipeline.execution_manager import ExecutionManager
from pipeline.models import ExecutionEnvironment

logger = get_logger("Pipeline")

class Pipeline(BaseModel):
    """Enhanced Pydantic model representing an executable pipeline with environment management"""
    model_config = ConfigDict(arbitrary_types_allowed=True)  # Allow DAO interface
    
    exec_id: uuid.UUID = Field(..., description="Execution ID")
    study_name: str = Field(..., description="Study name for locking")
    environment: str = Field(..., description="Environment for locking")
    taxonomy: str = Field(..., description="Taxonomy classification")
    uc_id: str = Field(..., description="Use case ID")
    user_input: Dict[str, Any] = Field(..., description="Initial input data")
    dao: DaoInterface = Field(..., description="Data access object")
    max_concurrent: int = Field(default=1, description="Max concurrent steps (currently sequential)")
    execution_manager: ExecutionManager = Field(default_factory=lambda: ExecutionManager(), description="Execution environment manager")
    s3_bucket: str = Field(default="clini-expert-artifacts", description="S3 bucket for artifacts")
    use_hooks: bool = Field(default=True, description="Whether to use pre/post step hooks")
    
    def run(self) -> Dict[str, Any]:
        """Execute the enhanced pipeline with environment management and hooks"""
        logger.info("Starting enhanced pipeline execution", 
                   exec_id=str(self.exec_id), 
                   study_name=self.study_name,
                   uc_id=self.uc_id)
        
        # Create execution environment
        exec_env = self.execution_manager.create_execution_env(
            exec_id=self.exec_id,
            study_name=self.study_name,
            environment=self.environment,
            s3_bucket=self.s3_bucket
        )
        
        logger.info("Execution environment created", 
                   exec_id=str(self.exec_id),
                   base_dir=exec_env.base_dir)
        
        # 1. Try to acquire distributed lock
        if not self.dao.try_acquire_lock(self.study_name, self.environment, self.exec_id, self.taxonomy):
            logger.error("Execution already running", study=self.study_name, env=self.environment)
            raise RuntimeError(f"Execution already running for {self.study_name} in {self.environment}")
        
        # 2. Get step chain for use case
        chain = UC_REGISTRY.get(self.uc_id, [])
        if not chain:
            logger.error("Unknown use case", uc_id=self.uc_id)
            raise ValueError(f"Unknown use case: {self.uc_id}")
        
        logger.info("Pipeline starting", exec_id=str(self.exec_id), uc_id=self.uc_id, steps=chain)
        
        try:
            current_data = self.user_input
            prev_hash = ""
            all_step_outputs = {}
            
            # 3. Execute steps sequentially with enhanced hooks
            for step_name in chain:
                current_data, prev_hash, step_outputs = self._run_step_with_retry_and_hooks(
                    step_name, current_data, prev_hash, exec_env, all_step_outputs
                )
                all_step_outputs[step_name] = step_outputs
                logger.info("Step completed", step=step_name, exec_id=str(self.exec_id))
            
            logger.info("Pipeline completed successfully", 
                       exec_id=str(self.exec_id), 
                       root_hash=prev_hash)
            
            return {
                "status": "completed",
                "exec_id": str(self.exec_id),
                "final_outputs": current_data,
                "step_outputs": all_step_outputs,
                "completed_steps": chain,
                "execution_environment": {
                    "base_dir": exec_env.base_dir,
                    "outputs_dir": exec_env.output_dir
                },
                "root_hash": prev_hash
            }
            
        except Exception as e:
            logger.error("Pipeline failed", exec_id=str(self.exec_id), error=str(e))
            raise
        finally:
            # 4. Always release lock when done
            self.dao.release_lock(self.study_name, self.environment)
            logger.info("Lock released", study=self.study_name, env=self.environment)
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((RuntimeError, subprocess.CalledProcessError))
    )
    def _run_step_with_retry_and_hooks(
        self, 
        step_name: str, 
        current_data: Dict[str, Any], 
        prev_hash: str,
        exec_env: ExecutionEnvironment,
        all_step_outputs: Dict[str, Any]
    ) -> tuple[Dict[str, Any], str, Dict[str, Any]]:
        """Execute a single step with retry logic, hooks, and DAO persistence"""
        # Check if step already completed (idempotency)
        existing_status = self.dao.get_step_status(self.exec_id, step_name)
        if existing_status == "COMPLETED":
            logger.info("Step already completed, retrieving cached result", step=step_name)
            cached_outputs = self.dao.get_step_outputs(self.exec_id, step_name)
            if cached_outputs and cached_outputs.data:
                return cached_outputs.data, cached_outputs.metadata.get("hash_chain", prev_hash), cached_outputs.data
        
        # Mark step as running
        self.dao.update_step_status(self.exec_id, step_name, "RUNNING")
        logger.info("Step started", step=step_name, exec_id=str(self.exec_id))
        
        try:
            if self.use_hooks:
                # Execute step with hooks
                result = run_step_with_hooks(
                    step_name=step_name,
                    exec_id=self.exec_id,
                    inputs=current_data,
                    exec_env=exec_env,
                    previous_outputs=all_step_outputs
                )
            else:
                # Execute step without hooks (legacy mode)
                step_func = STEP_RUNNERS.get(step_name)
                if not step_func:
                    raise ValueError(f"Unknown step: {step_name}")
                result = step_func(self.exec_id, current_data)
            
            # Generate hash chain
            current_hash = hashlib.sha256(
                (prev_hash + json.dumps(result, sort_keys=True, default=str)).encode()
            ).hexdigest()
            
            # Persist successful result
            outputs = StepOutputs(
                data=result,
                metadata={"hash_chain": current_hash, "prev_hash": prev_hash}
            )
            
            record = StepRecord(
                exec_id=self.exec_id,
                step=step_name,
                status="COMPLETED",
                outputs=outputs,
                hash_chain=current_hash
            )
            
            self.dao.mark_step(record)
            logger.info("Step completed successfully", step=step_name, hash=current_hash)
            
            return result, current_hash, result
            
        except Exception as e:
            # Mark step as failed
            self.dao.update_step_status(self.exec_id, step_name, "FAILED")
            logger.error("Step failed", step=step_name, error=str(e))
            raise


def build_pipeline(
    exec_id: uuid.UUID,
    study_name: str,
    environment: str,
    taxonomy: str,
    uc_id: str,
    user_input: Dict[str, Any],
    dao: Optional[DaoInterface] = None,
    s3_bucket: str = "clini-expert-artifacts",
    use_hooks: bool = True
) -> Pipeline:
    """Enhanced builder function to create a Pipeline object with execution management"""
    if dao is None:
        dao = SqliteDao()  # Use default SQLite DAO
    
    return Pipeline(
        exec_id=exec_id,
        study_name=study_name,
        environment=environment,
        taxonomy=taxonomy,
        uc_id=uc_id,
        user_input=user_input,
        dao=dao,
        s3_bucket=s3_bucket,
        use_hooks=use_hooks
    )