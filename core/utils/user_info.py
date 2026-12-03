import base64
import json
import os
from typing import Optional

import httpx
from fastapi import HTTPException, Request

from core.utils.user_context import current_user_ctx

SHOPEMP_SERVICE_URL = os.getenv("SHOPEMP_SERVICE_URL", "http://127.0.0.1:8001")

ROLE_PERMISSIONS = {
    "OWNER": {
        "create_product", "update_product", "delete_product", "read_product",
    },
    "SUPER_ADMIN": {
        "create_product", "update_product", "delete_product", "read_product",
    },
    "ADMIN": {
        "create_product", "update_product", "read_product",
    },
    "BILLER": {
        "read_product",
    },
    "USER": {
        "read_product",
    },
    "CUSTOMER": {
        "read_product",
    },
}


def extract_user_id_from_request(request: Request) -> Optional[str]:
    """
    Extract user_id from X-User-Infos (gateway-injected), x-user-id header,
    or Authorization Bearer JWT sub/user_id claim.
    """
    x_user_infos = request.headers.get("x-user-infos")
    if x_user_infos:
        try:
            user_info = json.loads(x_user_infos)
            uid = user_info.get("user_id") or user_info.get("id")
            if uid:
                return str(uid)
        except Exception:
            pass

    x_user_id = request.headers.get("x-user-id")
    if x_user_id and x_user_id.strip():
        return x_user_id.strip()

    auth_header = request.headers.get("authorization")
    if auth_header and auth_header.startswith("Bearer "):
        try:
            token_parts = auth_header.split(" ", 1)[1].strip().split(".")
            if len(token_parts) == 3:
                padded = token_parts[1] + "=" * ((4 - len(token_parts[1]) % 4) % 4)
                payload = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
                uid = payload.get("user_id") or payload.get("sub")
                if uid:
                    return str(uid)
        except Exception:
            pass

    return None


async def get_current_user_id(request: Request) -> Optional[str]:
    """
    Dependency to extract user_id from X-User-Infos, x-user-id, or Bearer JWT.
    """
    return extract_user_id_from_request(request)


async def verify_user_delete_eligibility(
    request: Request,
    shop_id: str,
    required_permission: str = "delete_product",
) -> str:
    """
    Verify user identity and shop-level role permission via ShopEmp-Service.
    Raises 401 if user_id is missing, or 403 if the user is not authorized.
    """
    user_id = extract_user_id_from_request(request)
    if not user_id:
        raise HTTPException(
            status_code=401,
            detail="Authentication required: missing user identification",
        )

    role = None
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(
                f"{SHOPEMP_SERVICE_URL}/employees/internal/role/{shop_id}/{user_id}"
            )
            if resp.status_code == 200:
                role = resp.json().get("role")
    except Exception:
        role = None

    if not role:
        raise HTTPException(
            status_code=403,
            detail="Access denied: Not an authorized employee/owner of this shop",
        )

    allowed_actions = ROLE_PERMISSIONS.get(role, set())
    if required_permission not in allowed_actions:
        raise HTTPException(
            status_code=403,
            detail=f"Access denied: Role '{role}' does not have '{required_permission}' permission",
        )

    ctx_info = current_user_ctx.get()
    if not isinstance(ctx_info, dict) or not ctx_info.get("user_id"):
        current_user_ctx.set({"user_id": user_id, "id": user_id, "role": role})
    elif not ctx_info.get("role"):
        current_user_ctx.set({**ctx_info, "role": role})

    return user_id


async def require_delete_product_permission(request: Request) -> str:
    """
    FastAPI dependency to enforce delete_product permission on inventory delete routes.
    """
    shop_id = (
        request.path_params.get("shop_id")
        or request.headers.get("x-shop-id")
        or request.query_params.get("shop_id")
    )
    if not shop_id:
        try:
            body_bytes = await request.body()
            if body_bytes:
                body_json = json.loads(body_bytes.decode("utf-8"))
                if isinstance(body_json, dict):
                    shop_id = body_json.get("shop_id")
        except Exception:
            pass

    if not shop_id:
        raise HTTPException(status_code=400, detail="shop_id is required")

    return await verify_user_delete_eligibility(
        request=request,
        shop_id=str(shop_id),
        required_permission="delete_product",
    )
