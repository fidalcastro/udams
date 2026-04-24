"""Example usage of the DAO package"""

from uuid import uuid4
from dao import SqliteDao, StepRecord, StepOutputs

def main():
    # Initialize DAO
    dao = SqliteDao("example.db")
    
    # Generate execution details
    exec_id = uuid4()
    study_name = "clinical_study_001"
    environment = "production"
    
    # Try to acquire lock for execution
    if dao.try_acquire_lock(study_name, environment, exec_id, "data_extraction"):
        print(f"✅ Lock acquired for {study_name} in {environment}")
        
        try:
            # Simple status update (no outputs needed)
            dao.update_step_status(exec_id, "data_loading", "RUNNING")
            print("📊 Step 'data_loading' marked as RUNNING")
            
            # Complete step with results
            outputs = StepOutputs(
                data={"records_processed": 1500, "errors": 0},
                metadata={"duration_seconds": 45.2, "source": "database_a"}
            )
            
            record = StepRecord(
                exec_id=exec_id,
                step="data_loading", 
                status="COMPLETED",
                outputs=outputs,
                hash_chain="sha256:abc123def456"  # Required for COMPLETED
            )
            
            result = dao.mark_step(record)
            print(f"✅ Step completed: {result.status} at {result.updated_at}")
            
            # Query step status
            status = dao.get_step_status(exec_id, "data_loading")
            print(f"📋 Current status: {status}")
            
            # Retrieve outputs
            step_outputs = dao.get_step_outputs(exec_id, "data_loading")
            if step_outputs:
                print(f"📄 Records processed: {step_outputs.data['records_processed']}")
            
        finally:
            # Always release lock when done
            dao.release_lock(study_name, environment)
            print(f"🔓 Lock released for {study_name} in {environment}")
    
    else:
        print(f"❌ Could not acquire lock - execution already running for {study_name} in {environment}")

if __name__ == "__main__":
    main()