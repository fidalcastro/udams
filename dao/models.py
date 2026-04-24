"""Pydantic models for DAO operations"""
from typing import Optional
from pydantic import BaseModel, Field, field_validator, ConfigDict, model_validator
from datetime import datetime
from uuid import UUID


class StepOutputs(BaseModel):
    """Validated structure for step outputs"""
    model_config = ConfigDict(extra="allow")  # Allow additional fields for flexibility
    
    data: Optional[dict] = None
    metadata: Optional[dict] = None


class StepRecord(BaseModel):
    exec_id: UUID = Field(..., description="Execution UUID")
    step: str = Field(..., min_length=1, description="Step name")
    status: str = Field(..., description="Step status")
    outputs: Optional[StepOutputs] = None
    hash_chain: Optional[str] = Field(None, description="Hash chain for integrity (required for COMPLETED status)")
    
    @field_validator("status")
    @classmethod
    def validate_status(cls, v: str) -> str:
        allowed_statuses = {"PENDING", "RUNNING", "COMPLETED", "FAILED"}
        if v not in allowed_statuses:
            raise ValueError(f"Status must be one of {allowed_statuses}")
        return v
    
    @model_validator(mode="after")
    def validate_hash_chain_for_completed(self) -> "StepRecord":
        if self.status == "COMPLETED" and not self.hash_chain:
            raise ValueError("hash_chain is required when status is COMPLETED")
        return self


class StepResult(BaseModel):
    """Return type for step queries"""
    exec_id: UUID
    step: str
    status: str
    outputs: Optional[StepOutputs] = None
    hash_chain: Optional[str] = None
    updated_at: datetime