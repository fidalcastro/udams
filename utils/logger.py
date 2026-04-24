import logging
import json
import sys
from datetime import datetime
from typing import Any, Dict, Optional


class JSONFormatter(logging.Formatter):
    """Custom JSON formatter for structured logging"""

    def format(self, record: logging.LogRecord) -> str:
        log_data = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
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

    def info(self, message: str, **kwargs: Any) -> None:
        """Log info message with optional extra data"""
        if kwargs:
            self.logger.info(message, extra={"extra_data": kwargs})
        else:
            self.logger.info(message)

    def error(self, message: str, **kwargs: Any) -> None:
        """Log error message with optional extra data"""
        if kwargs:
            self.logger.error(message, extra={"extra_data": kwargs})
        else:
            self.logger.error(message)

    def warning(self, message: str, **kwargs: Any) -> None:
        """Log warning message with optional extra data"""
        if kwargs:
            self.logger.warning(message, extra={"extra_data": kwargs})
        else:
            self.logger.warning(message)

    def debug(self, message: str, **kwargs: Any) -> None:
        """Log debug message with optional extra data"""
        if kwargs:
            self.logger.debug(message, extra={"extra_data": kwargs})
        else:
            self.logger.debug(message)


# Global logger instance
_logger_instance: Optional[JSONLogger] = None


def get_logger(name: str, log_file: Optional[str] = None) -> JSONLogger:
    """Get or create logger instance"""
    global _logger_instance
    if _logger_instance is None:
        _logger_instance = JSONLogger(name, log_file)
    return _logger_instance