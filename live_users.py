from __future__ import annotations

from typing import Any


def create_live_user_dict_optimized(backtest_db, strategy_id: str) -> dict[str, dict[str, Any]]:
    active_users_ref = (
        backtest_db.collection("active_trading_configs")
        .where("strategy_id", "==", strategy_id)
        .where("trade_bool", "==", True)
    )

    users: dict[str, dict[str, Any]] = {}
    for doc in active_users_ref.stream():
        data = doc.to_dict()
        if data.get("active_plan") is None:
            continue

        email = data.get("email_id")
        if not email:
            continue

        subscribed_at = data.get("subscribed_at")
        if subscribed_at is not None and hasattr(subscribed_at, "isoformat"):
            data["subscribed_at"] = subscribed_at.isoformat()
        data["last_updated"] = ""
        users[email] = data

    return users
