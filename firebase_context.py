from __future__ import annotations

from functools import lru_cache

import firebase_admin
from firebase_admin import credentials, firestore

try:
    from .config import BASE_DIR, FIREBASE_STOCKPRICES, FIREBASE_STRATEGY_VAULT
except ImportError:
    from config import BASE_DIR, FIREBASE_STOCKPRICES, FIREBASE_STRATEGY_VAULT  # type: ignore


def _get_or_init_app(name: str, creds_file: str):
    try:
        return firebase_admin.get_app(name=name)
    except ValueError:
        creds = credentials.Certificate(str(BASE_DIR / creds_file))
        return firebase_admin.initialize_app(creds, name=name)


@lru_cache(maxsize=1)
def get_vault_db():
    app = _get_or_init_app("vault", FIREBASE_STRATEGY_VAULT)
    return firestore.client(app=app)


@lru_cache(maxsize=1)
def get_backtest_db():
    app = _get_or_init_app("backtest", FIREBASE_STOCKPRICES)
    return firestore.client(app=app)
