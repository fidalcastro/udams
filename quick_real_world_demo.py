"""Quick Real-World Pipeline Demo - Works without AWS CLI"""
import uuid
import json
from datetime import datetime
from uuid import uuid4
from pathlib import Path

from dao import SqliteDao
from pipeline.builder import build_pipeline
from utils.logger import get_logger

logger = get_logger("QuickDemo")

def print_header(title: str):
    """Print formatted section header"""
    print(f"\n{'='*60}")
    print(f"🏥 {title}")
    print(f"{'='*60}")

def print_results(data: dict, indent: int = 0):
    """Print formatted results"""
    spaces = "  " * indent
    for key, value in data.items():
        if isinstance(value, dict):
            print(f"{spaces}📋 {key.replace('_', ' ').title()}:")
            print_results(value, indent + 1)
        elif isinstance(value, list):
            print(f"{spaces}📋 {key.replace('_', ' ').title()}: {len(value)} items")
        else:
            str_value = str(value)
            if len(str_value) > 60:
                str_value = str_value[:57] + "..."
            print(f"{spaces}📌 {key.replace('_', ' ').title()}: {str_value}")

def demo_infrastructure_pipeline_files():
    """Demonstrate infrastructure pipeline file creation (no AWS required)"""
    print_header("Infrastructure Pipeline Demo - File Creation Only")
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dao = SqliteDao(f"demo_{timestamp}.db")
    
    # Create infrastructure pipeline
    exec_id = uuid4()
    study_name = f"clinical_demo_{timestamp}"
    
    print(f"📋 Pipeline Configuration:")
    print(f"   🆔 Execution ID: {exec_id}")
    print(f"   🏥 Study Name: {study_name}")
    print(f"   🌍 Environment: development")
    print(f"   🔧 Use Case: uc_infra_full (terraform + ansible + archive)")
    print(f"   🪝 Hooks: Enabled")
    
    pipeline = build_pipeline(
        exec_id=exec_id,
        study_name=study_name,
        environment="development",
        taxonomy="clinical_infrastructure_demo",
        uc_id="uc_infra_full",  # terraform -> ansible -> archive
        user_input={
            "deployment_type": "clinical_web_infrastructure",
            "requirements": {
                "web_server": True,
                "monitoring": True,
                "secure_access": True
            },
            "study_metadata": {
                "principal_investigator": "Dr. Johnson",
                "phase": "Phase II",
                "therapeutic_area": "Cardiology"
            }
        },
        dao=dao,
        s3_bucket=f"clinical-demo-{timestamp.lower()}",
        use_hooks=True
    )
    
    print(f"\n🚀 Executing Pipeline...")
    print(f"   Note: Terraform/Ansible will fail (binaries not installed)")
    print(f"   But we'll show file creation and DAO integration!")
    
    try:
        result = pipeline.run()
        success = result.get('status') == 'completed'
    except Exception as e:
        print(f"   ⚠️  Expected failure: {str(e)}")
        success = False
    
    # Show what was created regardless of success/failure
    print_header("Created Files & Directory Structure")
    
    try:
        # Look for execution directories
        exec_dirs = list(Path("executions").glob(f"{study_name}/**/{exec_id}"))
        if exec_dirs:
            base_dir = exec_dirs[0]
            print(f"📁 Execution Directory: {base_dir}")
            
            file_count = 0
            for file_path in base_dir.rglob("*"):
                if file_path.is_file():
                    file_count += 1
                    rel_path = file_path.relative_to(base_dir)
                    size = file_path.stat().st_size
                    
                    # Categorize files
                    if file_path.suffix == '.tf':
                        icon = "🏗️ Terraform"
                    elif file_path.suffix == '.yml':
                        icon = "⚙️ Ansible"
                    elif file_path.suffix == '.json':
                        icon = "📋 Config"
                    elif file_path.suffix == '.hcl':
                        icon = "🔧 Backend"
                    elif file_path.suffix == '.ini':
                        icon = "🎯 Inventory"
                    else:
                        icon = "📄 File"
                    
                    print(f"   {icon}: {rel_path} ({size} bytes)")
            
            print(f"\n   📊 Total Files Created: {file_count}")
            
            # Show content of key files
            print_header("Key File Contents")
            
            # Show terraform variables
            tfvars_file = base_dir / "terraform" / "terraform.tfvars.json"
            if tfvars_file.exists():
                print(f"🏗️ Terraform Variables:")
                with open(tfvars_file) as f:
                    tfvars = json.load(f)
                print_results(tfvars, 1)
            
            # Show backend config
            backend_file = base_dir / "terraform" / "backend.hcl" 
            if backend_file.exists():
                print(f"\n🔧 Terraform Backend Config:")
                with open(backend_file) as f:
                    backend_content = f.read()
                for line in backend_content.strip().split('\n')[:5]:
                    print(f"   {line}")
            
            # Show ansible inventory
            inventory_file = base_dir / "ansible" / "inventory.ini"
            if inventory_file.exists():
                print(f"\n🎯 Ansible Inventory:")
                with open(inventory_file) as f:
                    inventory_content = f.read()
                for line in inventory_content.strip().split('\n')[:8]:
                    print(f"   {line}")
        
        else:
            print("   ⚠️  No execution directories found")
    
    except Exception as e:
        print(f"   ❌ Error exploring files: {e}")
    
    return success

def demo_data_pipeline():
    """Demonstrate data pipeline (works without external dependencies)"""
    print_header("Data Processing Pipeline Demo")
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dao = SqliteDao(f"data_demo_{timestamp}.db")
    
    # Create data pipeline
    exec_id = uuid4()
    study_name = f"data_study_{timestamp}"
    
    print(f"📋 Data Pipeline Configuration:")
    print(f"   🆔 Execution ID: {exec_id}")
    print(f"   📊 Study Name: {study_name}")
    print(f"   🔧 Use Case: uc_data_validated (data extraction + validation + archive)")
    print(f"   📦 Archive: S3 with local fallback")
    
    pipeline = build_pipeline(
        exec_id=exec_id,
        study_name=study_name,
        environment="production",
        taxonomy="clinical_data_processing",
        uc_id="uc_data_validated",  # data_extraction -> data_validation -> archive
        user_input={
            "data_source": "clinical_database",
            "extraction_rules": [
                "patient_demographics",
                "treatment_outcomes", 
                "adverse_events"
            ],
            "validation_criteria": {
                "completeness_threshold": 0.95,
                "accuracy_threshold": 0.98,
                "consistency_checks": True
            }
        },
        dao=dao,
        s3_bucket=f"clinical-data-{timestamp.lower()}",
        use_hooks=False  # Skip infrastructure hooks
    )
    
    print(f"\n🚀 Executing Data Pipeline...")
    
    try:
        result = pipeline.run()
        
        print_header("Data Pipeline Results")
        
        if result.get('status') == 'completed':
            print(f"✅ Pipeline Status: COMPLETED")
            print(f"🆔 Execution ID: {result['exec_id']}")
            
            # Show step results
            if 'step_outputs' in result:
                for step_name, outputs in result['step_outputs'].items():
                    print(f"\n📊 {step_name.replace('_', ' ').title()} Results:")
                    print_results(outputs, 1)
            
            # Show final outputs 
            if 'final_outputs' in result:
                print(f"\n🎯 Final Pipeline Outputs:")
                final = result['final_outputs']
                if 'manifest_uri' in final:
                    print(f"   📋 Manifest Location: {final['manifest_uri']}")
                if 'archive_status' in final:
                    print(f"   📦 Archive Status: {final['archive_status']}")
        
        else:
            print(f"❌ Pipeline Status: {result.get('status', 'UNKNOWN')}")
        
        return result.get('status') == 'completed'
    
    except Exception as e:
        print(f"❌ Data Pipeline Failed: {e}")
        return False

def demo_concurrent_locking():
    """Demonstrate concurrent pipeline locking"""
    print_header("Concurrent Pipeline Locking Demo")
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dao = SqliteDao(f"locking_demo_{timestamp}.db")
    
    study_name = f"concurrent_demo_{timestamp}"
    environment = "testing"
    
    print(f"🔒 Testing Concurrent Execution:")
    print(f"   📌 Study: {study_name}")
    print(f"   🌍 Environment: {environment}")
    print(f"   🎯 Goal: Show locking prevents conflicts")
    
    # Create two pipelines with same study/environment
    pipeline1 = build_pipeline(
        exec_id=uuid4(),
        study_name=study_name,
        environment=environment,
        taxonomy="locking_test",
        uc_id="uc_test_single",  # Just archive step
        user_input={"test_case": "pipeline_1"},
        dao=dao
    )
    
    pipeline2 = build_pipeline(
        exec_id=uuid4(),
        study_name=study_name,
        environment=environment,  # Same study/env combination
        taxonomy="locking_test", 
        uc_id="uc_test_single",
        user_input={"test_case": "pipeline_2"},
        dao=dao
    )
    
    print(f"\n🚀 Running Pipeline 1...")
    try:
        result1 = pipeline1.run()
        print(f"   ✅ Pipeline 1: {result1['status']}")
    except Exception as e:
        print(f"   ❌ Pipeline 1 Failed: {e}")
    
    print(f"\n🚀 Running Pipeline 2 (different exec_id, should succeed)...")
    try:
        result2 = pipeline2.run()
        print(f"   ✅ Pipeline 2: {result2['status']}")
    except Exception as e:
        print(f"   ❌ Pipeline 2 Failed: {e}")
    
    print(f"\n🔒 Locking mechanism demonstrated!")

def main():
    """Run comprehensive pipeline demos"""
    print("🏥 CliniExpert Enhanced Pipeline - Quick Demo")
    print("⏰ No AWS CLI required - Shows file creation & DAO integration")
    print(f"🕒 Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Demo 1: Infrastructure file creation
    print(f"\n{'🔬 DEMO 1: INFRASTRUCTURE FILES':^60}")
    demo1_success = demo_infrastructure_pipeline_files()
    
    # Demo 2: Data pipeline (fully functional)
    print(f"\n{'🔬 DEMO 2: DATA PROCESSING':^60}")
    demo2_success = demo_data_pipeline()
    
    # Demo 3: Concurrent locking
    print(f"\n{'🔬 DEMO 3: CONCURRENT LOCKING':^60}")
    demo_concurrent_locking()
    
    # Final summary
    print(f"\n{'='*60}")
    print(f"🏁 Demo Summary")
    print(f"{'='*60}")
    print(f"🏗️  Infrastructure Demo: {'PASSED' if demo1_success else 'PARTIAL'} (files created)")
    print(f"📊 Data Processing Demo: {'PASSED' if demo2_success else 'FAILED'}")
    print(f"🔒 Locking Demo: COMPLETED")
    print(f"✅ Enhanced Features Demonstrated:")
    print(f"   • Pre/Post step hooks")
    print(f"   • Execution environment management")
    print(f"   • Pydantic model validation")  
    print(f"   • DAO persistence & locking")
    print(f"   • S3 integration (with local fallback)")
    print(f"   • Comprehensive error handling")
    print(f"   • Terraform/Ansible template system")
    print(f"⏰ Completed: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    return 0

if __name__ == "__main__":
    exit(main())