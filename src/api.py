from pydantic import BaseModel
from fastapi import FastAPI

class PlanRequest(BaseModel):
    study: str
    taxonomy: str

app = FastAPI()

@app.post("/plan")
def create_plan(request: PlanRequest):
    # Placeholder for plan creation logic
    return {"message": f"Plan created for study '{request.study}' with taxonomy '{request.taxonomy}'"}