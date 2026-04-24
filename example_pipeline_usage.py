"""Example usage of the new Pydantic Pipeline"""

from uuid import uuid4
from pipeline import build_pipeline
from dao import SqliteDao

def main():
    # Create execution details
    exec_id = uuid4()
    study_name = "clinical_trial_alpha"
    environment = "production"
    taxonomy = "data_processing"
    
    # User input data
    user_input = {
        "source_database": "clinical_db_prod",
        "target_environment": "analysis_env",
        "patient_cohort": "cohort_2024_q1",
        "processing_mode": "batch"
    }
    
    # Build pipeline using the builder function
    pipeline = build_pipeline(
        exec_id=exec_id,
        study_name=study_name,
        environment=environment,
        taxonomy=taxonomy,
        uc_id="uc_data_validated",  # Use case: data extraction + validation + archive
        user_input=user_input,
        dao=SqliteDao("pipeline_example.db")  # Custom DAO if needed
    )
    
    print(f"🚀 Starting pipeline execution for {study_name}")
    print(f"📋 Execution ID: {exec_id}")
    print(f"🏗️  Use Case: uc_data_validated")
    print(f"🔧 Steps: data_extraction → data_validation → archive")
    
    try:
        # Execute the pipeline
        result = pipeline.run()
        
        print("\n✅ Pipeline completed successfully!")
        print("📊 Final Results:")
        for key, value in result.items():
            print(f"   {key}: {value}")
            
    except RuntimeError as e:
        if "already running" in str(e):
            print(f"⚠️  Pipeline execution blocked: {e}")
        else:
            print(f"❌ Pipeline failed: {e}")
    except Exception as e:
        print(f"💥 Unexpected error: {e}")

def demo_concurrent_execution():
    """Demonstrate concurrent execution protection"""
    print("\n" + "="*50)
    print("🧪 TESTING CONCURRENT EXECUTION PROTECTION")
    print("="*50)
    
    # Try to run the same study+environment combination
    study_name = "concurrent_test_study"
    environment = "test"
    
    # First pipeline
    pipeline1 = build_pipeline(
        exec_id=uuid4(),
        study_name=study_name,
        environment=environment,
        taxonomy="test_taxonomy_1",
        uc_id="uc_test_single",
        user_input={"test": "data1"}
    )
    
    # Second pipeline (same study+environment)
    pipeline2 = build_pipeline(
        exec_id=uuid4(),
        study_name=study_name,
        environment=environment,
        taxonomy="test_taxonomy_2", 
        uc_id="uc_test_single",
        user_input={"test": "data2"}
    )
    
    print(f"🔒 Both pipelines targeting: {study_name} in {environment}")
    
    try:
        # Start first pipeline
        print("🏃 Starting first pipeline...")
        result1 = pipeline1.run()
        print("✅ First pipeline completed")
        
        # Try second pipeline (should fail due to locking)
        print("🏃 Attempting second pipeline...")
        result2 = pipeline2.run()
        print("✅ Second pipeline also completed (unexpected!)")
        
    except RuntimeError as e:
        print(f"🚫 Expected behavior: {e}")


if __name__ == "__main__":
    main()
    demo_concurrent_execution()