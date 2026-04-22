from utils import get_logger
import uvicorn

# initalize logger for app
logger = get_logger("orchestrator", log_file="app.log")

if __name__ == "__main__":
    uvicorn.run("src.api:app", host="0.0.0.0", port=8080, reload=True)