import httpx
from icecream import ic
from typing import Dict, Any
from fastapi import UploadFile
import os
from dotenv import load_dotenv
load_dotenv()

# BASE_URL = "http://127.0.0.1:8000/utilities"
BASE_URL = f"{os.getenv("UTILITY_SERVICE_URL")}/utilities"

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



async def upload_assets(files:list[UploadFile]):
    try:
        multipart_files = []

        for file in files:
            content = await file.read()

            multipart_files.append(
                (
                    "files",
                    (
                        file.filename,
                        content,
                        file.content_type,
                    ),
                )
            )

        async with httpx.AsyncClient(timeout=90) as client:
            response = await client.post(
                f"{BASE_URL}/upload/assets",
                files=multipart_files,
            )
        ic(response.text)
        res_data = response.json()
        if isinstance(res_data, dict) and "data" in res_data:
            return res_data["data"]
        return res_data if isinstance(res_data, list) else []
    except Exception as e:
        ic(f"Error uploading images: {e}")
    return []


async def delete_assets(urls:list[str]):
    try:
        async with httpx.AsyncClient(timeout=90) as request:
            url_tosend=f"{BASE_URL}/upload/assets"
            prefix="?"
            for url in urls:
                if "?" in url_tosend:
                    prefix="&"
                
                url_tosend+=f"{prefix}urls={url}"
            
            ic(url_tosend)

            response=await request.delete(url_tosend)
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


