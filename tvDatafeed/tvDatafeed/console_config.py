# console_config.py
import logging

from rich.logging import RichHandler

# Configure logger
logger = logging.getLogger("datafeed")  # Use a named logger to share across modules
logger.setLevel(logging.INFO)

handler = RichHandler(rich_tracebacks=True)
formatter = logging.Formatter("%(message)s", datefmt="%Y-%m-%d %H:%M:%S")
handler.setFormatter(formatter)
logger.addHandler(handler)
logger.propagate = False
