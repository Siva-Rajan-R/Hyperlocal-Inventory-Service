import httpx
from icecream import ic
from typing import Dict, Any, Optional
from fastapi import UploadFile
import os
from dotenv import load_dotenv
load_dotenv()

# BASE_URL = "http://127.0.0.1:8000/utilities"
_raw_utility_url = (os.getenv("UTILITY_SERVICE_URL") or "http://utility-service:8000").strip().rstrip("/")
BASE_URL = _raw_utility_url if _raw_utility_url.endswith("/utilities") else f"{_raw_utility_url}/utilities"

async def get_shop_category(shop_id: str, category_id: str) -> Dict[str, Any]:
    if not shop_id or not category_id:
        return {}
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(f"{BASE_URL}/shop-categories/by/id/{shop_id}/{category_id}")
            ic("catgory => ",response)
            if response.status_code == 200:
                data = response.json()
                if data and "data" in data:
                    return data["data"]
    except Exception as e:
        ic(f"Error fetching shop category: {e}")
    return {}

async def get_shop_unit(shop_id: str, unit_id: str) -> Dict[str, Any]:
    if not shop_id or not unit_id:
        return {}
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(f"{BASE_URL}/shop-units/by/id/{shop_id}/{unit_id}")
            if response.status_code == 200:
                data = response.json()
                if data and "data" in data:
                    return data["data"]
    except Exception as e:
        ic(f"Error fetching shop unit: {e}")
    return {}


async def get_ui_id(shop_id:str,entity_name:str="PRODUCT"):
    if not shop_id:
        return {}
    try:
        async with httpx.AsyncClient(timeout=5) as request:
            response=await request.get(f"{BASE_URL}/shop-ui-ids/next/{shop_id}/{entity_name}")
            ic("product ui id => ",response)
            if response.status_code == 200:
                data = response.json()
                if data and "data" in data and isinstance(data["data"], dict):
                    return data["data"]

            return {}
    except Exception as e:
        ic(f"Error fetching product ui id: {e}")
    return {}



async def upload_assets(files:list[UploadFile], forward_headers: Optional[Dict[str, str]] = None):
    multipart_files = []
    for file in files:
        content = await file.read()
        multipart_files.append(
            (
                "files",
                (
                    file.filename or "upload.bin",
                    content,
                    file.content_type or "application/octet-stream",
                ),
            )
        )

    try:
        async with httpx.AsyncClient(timeout=90) as client:
            response = await client.post(
                f"{BASE_URL}/upload/assets",
                files=multipart_files,
                headers=forward_headers or {},
            )
        ic(response.status_code, response.text)
        if response.status_code >= 400:
            err_desc = response.text
            try:
                err_body = response.json()
                detail = err_body.get("detail") if isinstance(err_body, dict) else None
                if isinstance(detail, dict):
                    err_desc = detail.get("description") or detail.get("msg") or str(detail)
                elif isinstance(detail, str):
                    err_desc = detail
            except Exception:
                pass
            return {"error": f"Utility service returned HTTP {response.status_code} ({BASE_URL}/upload/assets): {err_desc}"}
        res_data = response.json()
        if isinstance(res_data, dict) and "data" in res_data:
            return res_data["data"]
        return res_data if isinstance(res_data, list) else []
    except Exception as e:
        ic(f"Error uploading images to {BASE_URL}/upload/assets: {e}")
        return {"error": f"Unable to reach Utility service ({BASE_URL}/upload/assets): {e}"}


async def delete_assets(urls:list[str]):
    try:
        async with httpx.AsyncClient(timeout=90) as request:
            url_tosend=f"{BASE_URL}/upload/assets"
            ic(url_tosend, urls)

            response=await request.delete(url_tosend, params=[("urls", u) for u in urls])
            ic("product ui id => ",response)
            if response.status_code == 200:
                data = response.json()
                if data and "data" in data:
                    return data["data"]

            return False
    except Exception as e:
        ic(f"Error fetching product ui id: {e}")
    return {}


async def upload_export_file(file_bytes: bytes, filename: str, content_type: str) -> str:
    try:
        multipart_files = [
            ("files", (filename, file_bytes, content_type))
        ]
        async with httpx.AsyncClient(timeout=90) as client:
            response = await client.post(
                f"{BASE_URL}/upload/assets",
                files=multipart_files,
            )
            if response.status_code == 200:
                res_data = response.json()
                if isinstance(res_data, dict) and "data" in res_data:
                    urls = res_data["data"]
                    if isinstance(urls, list) and len(urls) > 0:
                        return urls[0]
                    return str(urls)
                elif isinstance(res_data, list) and len(res_data) > 0:
                    return res_data[0]
    except Exception as e:
        ic(f"Error uploading export file: {e}")
    return ""


