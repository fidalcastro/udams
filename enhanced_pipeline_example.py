"""Enhanced pipeline usage example with terraform/ansible and hooks"""
import uuid
from uuid import uuid4
from dao import SqliteDao
from pipeline.builder import build_pipeline
from pipeline.execution_manager import ExecutionManager
from pipeline.s3_manager import S3Manager
from utils.logger import get_logger

logger = get_logger("ExampleUsage")

def main():
    """Demonstrate the enhanced pipeline with terraform/ansible infrastructure deployment"""
    print("🚀 CliniExpert Enhanced Pipeline Example")
    print("=" * 50)
    
    # Initialize components
    dao = SqliteDao("enhanced_pipeline_example.db")
    execution_manager = ExecutionManager(base_path="example_executions")
    
    # Create a clinical trial infrastructure deployment pipeline
    pipeline = build_pipeline(
        exec_id=uuid4(),
        study_name="clinical_trial_alpha",
        environment="staging", 
        taxonomy="infrastructure_deployment",
        uc_id="uc_web_deployment",  # terraform -> ansible -> archive
        user_input={
            "deployment_type": "clinical_trial_infrastructure",
            "requirements": {
                "web_server": True,
                "database": False,  # For this example
                "monitoring": True
            }
        },
        dao=dao,
        s3_bucket="clini-expert-demo",
        use_hooks=True  # Enable pre/post step hooks
    )
    
    print(f"📋 Pipeline Details:")
    print(f"   Execution ID: {pipeline.exec_id}")
    print(f"   Study: {pipeline.study_name}")
    print(f"   Environment: {pipeline.environment}")
    print(f"   Use Case: {pipeline.uc_id}")
    print(f"   Hooks Enabled: {pipeline.use_hooks}")
    print(f"   S3 Bucket: {pipeline.s3_bucket}")
    print()
    
    try:
        print("🔧 Starting pipeline execution...")
        print("   This will demonstrate:")
        print("   1. Pre-terraform hook: S3 backend setup, study info retrieval")
        print("   2. Terraform execution: VPC, EC2, security groups")
        print("   3. Post-terraform hook: Output validation") 
        print("   4. Pre-ansible hook: Inventory setup from terraform outputs")
        print("   5. Ansible execution: Nginx deployment on EC2")
        print("   6. Post-ansible hook: Deployment verification")
        print("   7. Archive step: Manifest creation and S3 storage")
        print()
        
        # Execute the pipeline
        result = pipeline.run()
        
        print("✅ Pipeline execution completed!")
        print(f"   Status: {result['status']}")
        print(f"   Execution ID: {result['exec_id']}")
        print(f"   Completed Steps: {result['completed_steps']}")
        
        # Display execution environment info
        if 'execution_environment' in result:
            env_info = result['execution_environment']
            print(f"   📁 Base Directory: {env_info['base_dir']}")
            print(f"   📁 Outputs Directory: {env_info['outputs_dir']}")
        
        # Display step outputs summary
        if 'step_outputs' in result:
            print()
            print("📊 Step Outputs Summary:")
            for step_name, step_output in result['step_outputs'].items():
                print(f"   🔹 {step_name.title()}:")
                
                if step_name == "terraform":
                    tf_outputs = step_output.get('terraform_outputs', {})
                    if tf_outputs:
                        print(f"      • Instance ID: {tf_outputs.get('instance_id', 'N/A')}")
                        print(f"      • Public IP: {tf_outputs.get('public_ip', 'N/A')}")
                        print(f"      • VPC ID: {tf_outputs.get('vpc_id', 'N/A')}")
                
                elif step_name == "ansible":
                    ansible_outputs = step_output.get('ansible_outputs', {})
                    deployment_info = step_output.get('deployment_info', {})
                    if ansible_outputs:
                        print(f"      • Status: {ansible_outputs.get('playbook_status', 'N/A')}")
                        print(f"      • Tasks Completed: {ansible_outputs.get('tasks_completed', 0)}")
                        print(f"      • Target Host: {deployment_info.get('target_host', 'N/A')}")
                
                elif step_name == "archive":
                    manifest_uri = step_output.get('manifest_uri', 'N/A')
                    artifacts = step_output.get('artifacts', {})
                    print(f"      • Manifest: {manifest_uri}")
                    print(f"      • Artifacts: {len(artifacts)} files")
        
        # Display final outputs
        if 'final_outputs' in result:
            final = result['final_outputs']
            manifest_info = final.get('manifest', {})
            if isinstance(manifest_info, dict):
                print()
                print("📋 Final Manifest:")
                print(f"   • Status: {manifest_info.get('status', 'N/A')}")
                print(f"   • Timestamp: {manifest_info.get('timestamp', 'N/A')}")
        
        print()
        print("🎉 Enhanced pipeline demonstration completed successfully!")
        print()
        print("Key Features Demonstrated:")
        print("✅ Pre/Post step hooks for setup and validation")
        print("✅ Execution directory structure management")
        print("✅ Terraform infrastructure provisioning")
        print("✅ Ansible application deployment")
        print("✅ Pydantic model validation throughout")
        print("✅ S3 integration for manifest storage")
        print("✅ Comprehensive logging and error handling")
        print("✅ DAO persistence with composite locking")
        
    except Exception as e:
        print(f"❌ Pipeline execution failed: {str(e)}")
        logger.error("Pipeline demonstration failed", error=str(e))
        return 1
    
    return 0

def demo_concurrent_pipelines():
    """Demonstrate concurrent pipeline execution with locking"""
    print()
    print("🔄 Concurrent Pipeline Demo")
    print("=" * 30)
    
    dao = SqliteDao("concurrent_demo.db")
    
    # Try to run two pipelines for the same study/environment
    pipeline1 = build_pipeline(
        exec_id=uuid4(),
        study_name="concurrent_test",
        environment="production", 
        taxonomy="test",
        uc_id="uc_test_single",
        user_input={"test": "data1"},
        dao=dao
    )
    
    pipeline2 = build_pipeline(
        exec_id=uuid4(),
        study_name="concurrent_test", 
        environment="production",  # Same study/environment
        taxonomy="test",
        uc_id="uc_test_single",
        user_input={"test": "data2"},
        dao=dao
    )
    
    print("Running first pipeline...")
    try:
        result1 = pipeline1.run()
        print(f"✅ Pipeline 1 completed: {result1['exec_id']}")
    except Exception as e:
        print(f"❌ Pipeline 1 failed: {str(e)}")
    
    print("Running second pipeline (should succeed since first is complete)...")
    try:
        result2 = pipeline2.run()
        print(f"✅ Pipeline 2 completed: {result2['exec_id']}")
    except Exception as e:
        print(f"❌ Pipeline 2 failed: {str(e)}")

if __name__ == "__main__":
    exit_code = main()
    
    # Optional: Demonstrate concurrent execution
    demo_concurrent_pipelines()
    
    exit(exit_code)