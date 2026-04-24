"""Abstract interfaces for DAO operations"""
from abc import ABC, abstractmethod
from typing import Optional
from uuid import UUID
from .models import StepRecord, StepResult, StepOutputs


class DaoInterface(ABC):
    """Abstract interface for data access operations"""
    
    @abstractmethod
    def try_acquire_lock(self, study_name: str, environment: str, exec_id: UUID, taxonomy: str) -> bool:
        """Return True if lock acquired, False if execution already running for this study+environment"""
        
    @abstractmethod
    def release_lock(self, study_name: str, environment: str) -> bool:
        """Release lock for study+environment combination. Return True if released, False if no lock found"""
        
    @abstractmethod
    def get_step_status(self, exec_id: UUID, step: str) -> str:
        """Returns: PENDING, RUNNING, COMPLETED, FAILED"""
        
    @abstractmethod
    def update_step_status(self, exec_id: UUID, step: str, status: str) -> StepResult:
        """Update only the step status (for state transitions like PENDING->RUNNING)"""
        
    @abstractmethod
    def mark_step(self, record: StepRecord) -> StepResult:
        """Persist complete step result with outputs and hash_chain"""
        
    @abstractmethod
    def get_step_outputs(self, exec_id: UUID, step: str) -> Optional[StepOutputs]:
        """Retrieve cached outputs for idempotent replays"""
    
    @abstractmethod
    def get_step_result(self, exec_id: UUID, step: str) -> Optional[StepResult]:
        """Get complete step result with metadata"""