import json
import logging
import os
import sys
from datetime import datetime

class JsonFileHandler(logging.FileHandler):
    def emit(self, record: logging.LogRecord) -> None:
        entry = {
            "timestamp": datetime.fromtimestamp(record.created).strftime(
                "%Y-%m-%d %H:%M:%S"
            ),
            "level":   record.levelname,
            "logger":  record.name,
            "step":    getattr(record, "step", "general"),
            "message": record.getMessage(),
        }

        for key in ("count", "dropped", "columns"):
            if hasattr(record, key):
                entry[key] = getattr(record, key)

        try:
            with open(self.baseFilename, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry) + "\n")
        except Exception:
            self.handleError(record)
    
def build_logger(caller_file: str) -> tuple[logging.Logger, str]:
    now         = datetime.now()
    date_str    = now.strftime("%y%m%d")         
    time_str    = now.strftime("%H%M%S")       
    script_name = os.path.splitext(os.path.basename(caller_file))[0]
    script_dir  = os.path.dirname(os.path.abspath(caller_file))

    log_dir  = os.path.join(script_dir, "logs", date_str)
    log_file = os.path.join(log_dir, f"{script_name}_{date_str}_{time_str}.json")

    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger(script_name)
    logger.setLevel(logging.DEBUG)

    if logger.handlers:
        return logger, log_file

    fh = JsonFileHandler(log_file)
    fh.setLevel(logging.DEBUG)
    logger.addHandler(fh)

    #stdout (plain text)
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))
    logger.addHandler(ch)

    return logger, log_file

