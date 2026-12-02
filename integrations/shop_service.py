import httpx
from icecream import ic
from typing import Dict, Any, Optional
import os
from dotenv import load_dotenv
load_dotenv()

from infras.read_db.main import MONGO_CLIENT

SHOPEMP_SERVICE_URL = os.getenv("SHOPEMP_SERVICE_URL", "http://127.0.0.1:8001")


async def is_initial_stock_imported(shop_id: str) -> bool:
    if not shop_id:
        return False

    # 1. First check MongoDB directly (fastest, shared mongo)
    try:
        shops_collection = MONGO_CLIENT["ShopEmpDb"]["ShopsCollection"]
        doc = await shops_collection.find_one({"id": shop_id}, {"additional_infos": 1, "initial_stock_imported": 1, "_id": 0})
        if doc:
            if doc.get("initial_stock_imported") is True:
                return True
            add_infos = doc.get("additional_infos") or {}
            if isinstance(add_infos, dict) and add_infos.get("initial_stock_imported") is True:
                return True
    except Exception as e:
        ic(f"Error checking is_initial_stock_imported via Mongo: {e}")

    # 2. Fallback check via HTTP request to ShopEmp Service
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(f"{SHOPEMP_SERVICE_URL}/shops/by/{shop_id}")
            if resp.status_code == 200:
                data = resp.json()
                shop_data = data.get("data") if isinstance(data, dict) and "data" in data else data
                if isinstance(shop_data, dict):
                    if shop_data.get("initial_stock_imported") is True:
                        return True
                    add_infos = shop_data.get("additional_infos") or shop_data.get("datas") or {}
                    if isinstance(add_infos, dict) and add_infos.get("initial_stock_imported") is True:
                        return True
    except Exception as e:
        ic(f"Error checking is_initial_stock_imported via HTTP: {e}")

    return False

async def get_shop_subscription(shop_id: str) -> Dict[str, Any]:
    from datetime import datetime, timezone

    mock_expired = os.getenv("MOCK_SUBSCRIPTION_EXPIRED", "false").lower() in ("true", "1", "yes")
    if mock_expired:
        return {
            "status": "expired",
            "is_expired": True,
            "limits": {"max_skus": 500, "max_users": 2, "max_locations": 1}
        }
    
    sub_env = (os.getenv("SUBSCRIPTION_ENVIRONMENT") or os.getenv("ENVIRONMENT") or "development").strip().lower()
    if sub_env in ("development", "dev"):
        return {
            "status": "active",
            "is_expired": False,
            "limits": {"max_skus": 999999, "max_users": 999999, "max_locations": 999999}
        }
    
    def _is_doc_stale_or_expired(doc: dict) -> bool:
        if doc.get("is_exempt") is True:
            return False
        if doc.get("status") == "expired" or doc.get("is_expired") is True:
            return False
        now = datetime.now(timezone.utc)
        end_raw = doc.get("trial_ends_at") if doc.get("status") in ("trialing", "trial_available") else doc.get("current_period_end")
        if end_raw:
            try:
                end_dt = datetime.fromisoformat(str(end_raw).replace("Z", "+00:00"))
                if end_dt.tzinfo is None:
                    end_dt = end_dt.replace(tzinfo=timezone.utc)
                if now > end_dt:
                    return True
            except Exception:
                pass
        return False

    # 1. Check MongoDB
    try:
        shops_sub_collection = MONGO_CLIENT["ShopEmpDb"]["ShopSubscriptionsCollection"]
        doc = await shops_sub_collection.find_one({"shop_id": shop_id}, {"_id": 0})
        if doc and not _is_doc_stale_or_expired(doc):
            return doc
    except Exception as e:
        ic(f"Error checking subscription via Mongo: {e}")

    # 2. Check HTTP ShopEmp Service (Authoritative source: computes 14-day signup expiry & exemptions)
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            resp = await client.get(f"{SHOPEMP_SERVICE_URL}/shops/subscriptions/current/{shop_id}")
            if resp.status_code == 200:
                return resp.json()
    except Exception as e:
        ic(f"Error checking subscription via HTTP: {e}")

    return {
        "status": "active",
        "is_expired": False,
        "limits": {"max_skus": 500, "max_users": 2, "max_locations": 1}
    }
