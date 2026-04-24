"""SQLite implementation of DAO interface"""
import sqlite3
from datetime import datetime
import json
from typing import Optional
from uuid import UUID

from .interfaces import DaoInterface
from .models import StepRecord, StepResult, StepOutputs


class SqliteDao(DaoInterface):
    """SQLite implementation of the DAO interface"""
    
    def __init__(self, db_path: str = "orchestrator.db"):
        self.db_path = db_path
        self._init_db()
    
    def _init_db(self) -> None:
        """Initialize database tables"""
        with sqlite3.connect(self.db_path, detect_types=sqlite3.PARSE_DECLTYPES) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS locks (
                    study_name TEXT NOT NULL,
                    environment TEXT NOT NULL,
                    exec_id TEXT NOT NULL,
                    taxonomy TEXT,
                    PRIMARY KEY (study_name, environment)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS steps (
                    exec_id TEXT,
                    step TEXT,
                    status TEXT,
                    outputs TEXT,
                    hash_chain TEXT,
                    updated_at TIMESTAMP,
                    PRIMARY KEY (exec_id, step)
                )
            """)
            conn.commit()
    
    def try_acquire_lock(self, study_name: str, environment: str, exec_id: UUID, taxonomy: str) -> bool:
        """Try to acquire a lock for the given study+environment combination"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute(
                    "INSERT INTO locks (study_name, environment, exec_id, taxonomy) VALUES (?, ?, ?, ?)",
                    (study_name, environment, str(exec_id), taxonomy)
                )
                conn.commit()
            return True
        except sqlite3.IntegrityError:
            # Lock already exists for this study+environment combination
            return False
    
    def release_lock(self, study_name: str, environment: str) -> bool:
        """Release lock for study+environment combination"""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "DELETE FROM locks WHERE study_name = ? AND environment = ?",
                (study_name, environment)
            )
            conn.commit()
            return cursor.rowcount > 0
    
    def get_step_status(self, exec_id: UUID, step: str) -> str:
        """Get the status of a specific step"""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "SELECT status FROM steps WHERE exec_id = ? AND step = ?",
                (str(exec_id), step)
            )
            result = cursor.fetchone()
            return result[0] if result else "PENDING"
    
    def update_step_status(self, exec_id: UUID, step: str, status: str) -> StepResult:
        """Update only the step status for simple state transitions"""
        # Validate status
        allowed_statuses = {"PENDING", "RUNNING", "COMPLETED", "FAILED"}
        if status not in allowed_statuses:
            raise ValueError(f"Status must be one of {allowed_statuses}")
            
        with sqlite3.connect(self.db_path) as conn:
            updated_at = datetime.now()
            
            # Check if step exists
            cursor = conn.execute(
                "SELECT outputs, hash_chain FROM steps WHERE exec_id = ? AND step = ?",
                (str(exec_id), step)
            )
            existing = cursor.fetchone()
            
            if status == "COMPLETED":
                # Check hash_chain requirement for completed status
                hash_chain = existing[1] if existing else None
                if not hash_chain:
                    raise ValueError("Cannot mark step as COMPLETED without a hash_chain. Use mark_step instead.")

            if existing:
                # Update existing step
                conn.execute(
                    "UPDATE steps SET status = ?, updated_at = ? WHERE exec_id = ? AND step = ?",
                    (status, updated_at, str(exec_id), step)
                )
                existing_outputs = existing[0]
                existing_hash = existing[1]
            else:
                # Insert new step with minimal data
                conn.execute(
                    """INSERT INTO steps (exec_id, step, status, outputs, hash_chain, updated_at) 
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (str(exec_id), step, status, None, None, updated_at)
                )
                existing_outputs = None
                existing_hash = None
            
            conn.commit()
            
        # Parse existing outputs if any
        outputs = None
        if existing_outputs:
            try:
                outputs_data = json.loads(existing_outputs)
                outputs = StepOutputs(**outputs_data) if outputs_data else None
            except (json.JSONDecodeError, ValueError):
                outputs = None
                
        return StepResult(
            exec_id=exec_id,
            step=step,
            status=status,
            outputs=outputs,
            hash_chain=existing_hash,
            updated_at=updated_at
        )
    
    def mark_step(self, record: StepRecord) -> StepResult:
        """Persist complete step result with outputs and hash_chain"""
        # Validate the record (Pydantic will automatically validate)
        validated_record = StepRecord(**record.model_dump())
        
        with sqlite3.connect(self.db_path) as conn:
            updated_at = datetime.now()
            conn.execute(
                """INSERT OR REPLACE INTO steps 
                    (exec_id, step, status, outputs, hash_chain, updated_at) 
                    VALUES (?, ?, ?, ?, ?, ?)""",
                (str(validated_record.exec_id), validated_record.step, validated_record.status, 
                 json.dumps(validated_record.outputs.model_dump() if validated_record.outputs else None), 
                 validated_record.hash_chain or "", updated_at)
            )
            conn.commit()
            
        # Return validated result
        return StepResult(
            exec_id=validated_record.exec_id,
            step=validated_record.step,
            status=validated_record.status,
            outputs=validated_record.outputs,
            hash_chain=validated_record.hash_chain,
            updated_at=updated_at
        )
    
    def get_step_outputs(self, exec_id: UUID, step: str) -> Optional[StepOutputs]:
        """Retrieve cached outputs for idempotent replays"""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "SELECT outputs FROM steps WHERE exec_id = ? AND step = ?",
                (str(exec_id), step)
            )
            result = cursor.fetchone()
            if not result or not result[0]:
                return None
            try:
                outputs_data = json.loads(result[0])
                return StepOutputs(**outputs_data) if outputs_data else None
            except (json.JSONDecodeError, ValueError):
                return None
    
    def get_step_result(self, exec_id: UUID, step: str) -> Optional[StepResult]:
        """Get complete step result with metadata"""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                """SELECT exec_id, step, status, outputs, hash_chain, updated_at 
                   FROM steps WHERE exec_id = ? AND step = ?""",
                (str(exec_id), step)
            )
            result = cursor.fetchone()
            if not result:
                return None
            
            try:
                outputs_data = json.loads(result[3]) if result[3] else None
                outputs = StepOutputs(**outputs_data) if outputs_data else None
                
                updated_at_val = result[5]
                if isinstance(updated_at_val, str):
                    updated_at_val = datetime.fromisoformat(updated_at_val)
                
                return StepResult(
                    exec_id=UUID(result[0]),
                    step=result[1],
                    status=result[2],
                    outputs=outputs,
                    hash_chain=result[4],
                    updated_at=updated_at_val
                )
            except (ValueError, json.JSONDecodeError):
                return None