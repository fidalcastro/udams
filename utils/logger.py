import logging
import json
import sys
from datetime import datetime
from typing import Any, Dict, Optional
from enum import Enum

class LogEvent(Enum):
    """Constant event types for structured logging"""
    APP_START = "APP_START"
    APP_STOP = "APP_STOP"
    API_REQUEST = "API_REQUEST"
    API_RESPONSE = "API_RESPONSE"
    API_ERROR = "API_ERROR"
    DATABASE_QUERY = "DATABASE_QUERY"
    DATABASE_ERROR = "DATABASE_ERROR"
    AUTHENTICATION = "AUTHENTICATION"
    AUTHORIZATION = "AUTHORIZATION"
    USER_ACTION = "USER_ACTION"
    VALIDATION_ERROR = "VALIDATION_ERROR"
    BUSINESS_LOGIC_ERROR = "BUSINESS_LOGIC_ERROR"
    EXTERNAL_SERVICE_CALL = "EXTERNAL_SERVICE_CALL"
    CACHE_HIT = "CACHE_HIT"
    CACHE_MISS = "CACHE_MISS"
    PERFORMANCE_METRIC = "PERFORMANCE_METRIC"


class JSONFormatter(logging.Formatter):
    """Custom JSON formatter for structured logging"""

    def format(self, record: logging.LogRecord) -> str:
        log_data = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "event": getattr(record, "event", None),
        }

        if hasattr(record, "extra_data"):
            log_data.update(record.extra_data)

        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        return json.dumps(log_data)


class JSONLogger:
    """Centralized JSON logger for the project"""

    def __init__(self, name: str, log_file: Optional[str] = None):
        self.logger = logging.getLogger(name)
        self.logger.setLevel(logging.DEBUG)

        # Console handler
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(JSONFormatter())
        self.logger.addHandler(console_handler)

        # File handler (optional)
        if log_file:
            file_handler = logging.FileHandler(log_file)
            file_handler.setFormatter(JSONFormatter())
            self.logger.addHandler(file_handler)

    def log_event(
        self,
        event: LogEvent,
        level: str = "INFO",
        message: str = "",
        **kwargs: Any,
    ) -> None:
        """Log a structured event with extra data"""
        log_method = getattr(self.logger, level.lower(), self.logger.info)
        extra_record = {"event": event.value}
        extra_record.update(kwargs)

        log_method(message, extra={"extra_data": extra_record})

    def info(self, event: LogEvent, message: str = "", **kwargs: Any) -> None:
        self.log_event(event, "INFO", message, **kwargs)

    def error(self, event: LogEvent, message: str = "", **kwargs: Any) -> None:
        self.log_event(event, "ERROR", message, **kwargs)

    def warning(self, event: LogEvent, message: str = "", **kwargs: Any) -> None:
        self.log_event(event, "WARNING", message, **kwargs)

    def debug(self, event: LogEvent, message: str = "", **kwargs: Any) -> None:
        self.log_event(event, "DEBUG", message, **kwargs)


# Global logger instance
_logger_instance: Optional[JSONLogger] = None


def get_logger(name: str, log_file: Optional[str] = None) -> JSONLogger:
    """Get or create logger instance"""
    global _logger_instance
    if _logger_instance is None:
        _logger_instance = JSONLogger(name, log_file)
    return _logger_instance