from __future__ import annotations

import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo

try:
    from .redis_store import get_redis_client, set_heartbeat
except ImportError:
    from redis_store import get_redis_client, set_heartbeat  # type: ignore


IST = ZoneInfo("Asia/Kolkata")


def main() -> None:
    logger = logging.getLogger("crypto_infra.execution")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
        logger.addHandler(handler)

    redis_client = get_redis_client()
    logger.info("Execution service heartbeat started. Order-queue migration can be wired here next.")

    while True:
        set_heartbeat(
            redis_client,
            "execution",
            {
                "service": "execution",
                "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
                "status": "idle",
            },
        )
        time.sleep(5)


if __name__ == "__main__":
    main()
