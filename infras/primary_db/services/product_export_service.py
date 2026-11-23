import os
import json
from datetime import datetime, timezone
from typing import Tuple, List, Any, Optional
import redis.asyncio as aioredis
from icecream import ic

from infras.primary_db.main import AsyncInventoryLocalSession
from infras.primary_db.repos.product_repo import ProductRepo
from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo
from schemas.v1.product_schemas.request_schemas import GetProductsByShopId
from helpers.export_helper import generate_csv_bytes, generate_xlsx_bytes
from integrations.utility_service import upload_export_file
from helpers.emit_notification import emit_notification
from core.utils.product_stock_filter import compute_product_stock_details

REDIS_URL = os.getenv("PLATFORM_REDIS_URL") or "redis://localhost:6379"

HEADERS = [
    "Product Name",
    "Product ID",
    "SKU",
    "Barcode",
    "Category",
    "Brand",
    "Unit",
    "Sell Price (₹)",
    "MRP (₹)",
    "Buy Price (₹)",
    "Cost to Make (₹)",
    "GST Rate",
    "Current Stock",
    "Physical Stock",
    "Reserved Stock",
    "Reorder Point",
    "Inventory Tracking",
    "Has Variants",
    "Has Batches",
    "Has Serial Numbers",
    "Stock Status",
    "Product Status",
    "Storage Location",
    "Description",
    "Created Date"
]

def _extract_price(p: dict, field: str) -> float:
    pi = p.get("pricing_infos") or {}
    if isinstance(pi, dict) and pi.get(field) is not None:
        try:
            return float(pi.get(field))
        except (ValueError, TypeError):
            pass
    
    iu = p.get("inventory_units") or []
    if isinstance(iu, list) and len(iu) > 0 and isinstance(iu[0], dict):
        unit_pi = iu[0].get("pricing_infos") or {}
        if isinstance(unit_pi, dict) and unit_pi.get(field) is not None:
            try:
                return float(unit_pi.get(field))
            except (ValueError, TypeError):
                pass
            
    variants = p.get("variants") or []
    if isinstance(variants, list) and len(variants) > 0 and isinstance(variants[0], dict):
        v_pi = variants[0].get("pricing_infos") or {}
        if isinstance(v_pi, dict) and v_pi.get(field) is not None:
            try:
                return float(v_pi.get(field))
            except (ValueError, TypeError):
                pass
        if variants[0].get(field) is not None:
            try:
                return float(variants[0].get(field))
            except (ValueError, TypeError):
                pass

    if p.get(field) is not None:
        try:
            return float(p.get(field))
        except (ValueError, TypeError):
            pass
    return 0.0

def _extract_mrp(p: dict) -> float:
    pi = p.get("pricing_infos") or {}
    if isinstance(pi, dict):
        if pi.get("mrp") is not None:
            try: return float(pi.get("mrp"))
            except (ValueError, TypeError): pass
        add_info = pi.get("additional_infos") or {}
        if isinstance(add_info, dict) and add_info.get("mrp") is not None:
            try: return float(add_info.get("mrp"))
            except (ValueError, TypeError): pass

    cf = p.get("custom_fields") or {}
    if isinstance(cf, dict) and cf.get("mrp") is not None:
        try: return float(cf.get("mrp"))
        except (ValueError, TypeError): pass

    ai = p.get("additional_infos") or {}
    if isinstance(ai, dict) and ai.get("mrp") is not None:
        try: return float(ai.get("mrp"))
        except (ValueError, TypeError): pass

    iu = p.get("inventory_units") or []
    if isinstance(iu, list) and len(iu) > 0 and isinstance(iu[0], dict):
        unit_pi = iu[0].get("pricing_infos") or {}
        if isinstance(unit_pi, dict) and unit_pi.get("mrp") is not None:
            try: return float(unit_pi.get("mrp"))
            except (ValueError, TypeError): pass

    if p.get("mrp") is not None:
        try: return float(p.get("mrp"))
        except (ValueError, TypeError): pass
    return 0.0

def _extract_cost_to_make(p: dict) -> float:
    cf = p.get("custom_fields") or {}
    if isinstance(cf, dict) and cf.get("cost_to_make") is not None:
        try: return float(cf.get("cost_to_make"))
        except (ValueError, TypeError): pass
    ai = p.get("additional_infos") or {}
    if isinstance(ai, dict) and ai.get("cost_to_make") is not None:
        try: return float(ai.get("cost_to_make"))
        except (ValueError, TypeError): pass
    if p.get("cost_to_make") is not None:
        try: return float(p.get("cost_to_make"))
        except (ValueError, TypeError): pass
    return 0.0

def _format_product_row(p: dict) -> List[Any]:
    name = p.get("name") or ""
    ui_id = p.get("ui_id") or p.get("id") or ""
    sku = p.get("sku") or ""
    barcode = p.get("barcode") or ""
    
    # Category
    cat_infos = p.get("category_infos") or {}
    cat_name = cat_infos.get("name") if isinstance(cat_infos, dict) else (p.get("category_name") or p.get("category") or "")
    
    # Brand
    cf = p.get("custom_fields") or {}
    ai = p.get("additional_infos") or {}
    brand = (cf.get("brand") if isinstance(cf, dict) else None) or \
            (ai.get("brand") if isinstance(ai, dict) else None) or \
            p.get("brand") or ""
            
    # Unit
    unit_infos = p.get("unit_infos") or {}
    unit_name = unit_infos.get("name") if isinstance(unit_infos, dict) else (p.get("unit_name") or p.get("unit") or "")
    
    # Pricing
    sell_price = _extract_price(p, "sell_price")
    mrp = _extract_mrp(p)
    buy_price = _extract_price(p, "buy_price")
    cost_to_make = _extract_cost_to_make(p)
    
    # GST
    gst = p.get("gst") or (cf.get("gst") if isinstance(cf, dict) else None) or "0%"
    
    # Stock details
    have_tracking = p.get("have_tracking", True)
    if have_tracking is False or p.get("track_stock") is False or p.get("is_stock_tracked") is False:
        current_stock = 0.0
        physical_stock = 0.0
        reserved_stock = 0.0
        rop = 0.0
        stock_status = "Non-Tracked"
        tracking_status = "Untracked"
    else:
        tracking_status = "Tracked"
        tot_stock, tot_rop, found_stk, has_out, has_low, has_in = compute_product_stock_details(p)
        current_stock = tot_stock
        rop = tot_rop
        
        # Try extracting physical and reserved from stock_infos
        si = p.get("stock_infos") or {}
        if isinstance(si, dict):
            physical_stock = float(si.get("physical_stocks") or tot_stock)
            reserved_stock = float(si.get("reserved_stocks") or 0.0)
        else:
            physical_stock = tot_stock
            reserved_stock = 0.0
            
        if has_out:
            stock_status = "Out of Stock"
        elif has_low:
            stock_status = "Low Stock"
        else:
            stock_status = "In Stock"

    # Type flags
    type_infos = p.get("type_infos") or {}
    has_variant = bool(type_infos.get("has_variant") or type_infos.get("have_variant"))
    has_batch = bool(type_infos.get("has_batch") or type_infos.get("have_batch"))
    has_serialno = bool(type_infos.get("has_serialno") or type_infos.get("have_serialno"))

    # Status
    product_status = "Active" if p.get("is_active", True) else "Inactive"
    
    # Storage Location
    storage_loc = ""
    loc_infos = p.get("storage_location_infos")
    if isinstance(loc_infos, list) and len(loc_infos) > 0 and isinstance(loc_infos[0], dict):
        storage_loc = loc_infos[0].get("name") or ""
    elif isinstance(loc_infos, dict):
        storage_loc = loc_infos.get("name") or ""
    elif p.get("storage_location"):
        storage_loc = str(p.get("storage_location"))

    # Description & Created At
    description = p.get("description") or ""
    created_at_raw = p.get("created_at")
    if isinstance(created_at_raw, datetime):
        created_str = created_at_raw.strftime("%Y-%m-%d %H:%M:%S")
    else:
        created_str = str(created_at_raw or "")

    return [
        name,
        ui_id,
        sku,
        barcode,
        cat_name,
        brand,
        unit_name,
        sell_price,
        mrp,
        buy_price,
        cost_to_make,
        gst,
        current_stock,
        physical_stock,
        reserved_stock,
        rop,
        tracking_status,
        "Yes" if has_variant else "No",
        "Yes" if has_batch else "No",
        "Yes" if has_serialno else "No",
        stock_status,
        product_status,
        storage_loc,
        description,
        created_str
    ]

async def fetch_products_for_export(payload: dict) -> List[dict]:
    shop_id = payload.get("shop_id")
    query = payload.get("query")
    from_date = payload.get("from_date")
    to_date = payload.get("to_date")
    category_id = payload.get("category_id")
    unit_id = payload.get("unit_id")
    stock_status = payload.get("stock_status")
    is_active = payload.get("is_active")
    have_tracking = payload.get("have_tracking")
    product_ids = payload.get("product_ids")

    fetch_schema = GetProductsByShopId(
        shop_id=shop_id,
        q=query or "",
        limit=50000,
        offset=1,
        category_id=category_id if category_id and category_id != "All" else None,
        unit_id=unit_id if unit_id and unit_id != "All" else None,
        stock_status=stock_status if stock_status and stock_status != "All" else None,
        active=is_active,
        have_tracking=have_tracking,
        from_date=from_date,
        to_date=to_date
    )

    products: List[dict] = []
    try:
        products = await ProdInvReadDbRepo.get_by_shop_id(data=fetch_schema) or []
    except Exception as e:
        ic(f"Error fetching products from read DB for export: {e}")
        products = []

    if not products:
        try:
            async with AsyncInventoryLocalSession() as session:
                repo = ProductRepo(session=session)
                products = await repo.get_products_by_shop_id(data=fetch_schema) or []
        except Exception as e:
            ic(f"Error fetching products from primary DB for export: {e}")
            products = []

    if product_ids and isinstance(product_ids, list) and len(product_ids) > 0:
        pid_set = set(str(pid) for pid in product_ids)
        products = [p for p in products if str(p.get("id")) in pid_set or str(p.get("ui_id")) in pid_set]

    # Additional in-memory filtering if needed
    if is_active is not None:
        products = [p for p in products if bool(p.get("is_active", True)) == bool(is_active)]
    if have_tracking is not None:
        products = [p for p in products if bool(p.get("have_tracking", True)) == bool(have_tracking)]

    from_record = int(payload.get("from_record", 1))
    to_record = int(payload.get("to_record", len(products) or 1000))
    if from_record > 1 or to_record < len(products):
        start = max(from_record - 1, 0)
        end = max(to_record, start)
        products = products[start:end]

    return products

async def generate_product_export_file(payload: dict) -> Tuple[bytes, str, str, int]:
    shop_id = payload.get("shop_id", "unknown")
    fmt = str(payload.get("format", "xlsx")).lower()
    from_record = int(payload.get("from_record", 1))
    to_record = int(payload.get("to_record", 1000))

    products = await fetch_products_for_export(payload)
    rows = [_format_product_row(p) for p in products]

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    if fmt == "xlsx":
        file_bytes = generate_xlsx_bytes(HEADERS, rows, sheet_name="Products")
        file_name = f"products_{shop_id}_{from_record}_{to_record}_{timestamp}.xlsx"
        content_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    else:
        file_bytes = generate_csv_bytes(HEADERS, rows)
        file_name = f"products_{shop_id}_{from_record}_{to_record}_{timestamp}.csv"
        content_type = "text/csv"

    return file_bytes, file_name, content_type, len(rows)

async def process_product_export(payload: dict) -> dict:
    job_id = payload.get("job_id")
    shop_id = payload.get("shop_id")
    from_record = int(payload.get("from_record", 1))
    to_record = int(payload.get("to_record", 1000))
    user_id = payload.get("user_id")

    redis_client = aioredis.Redis.from_url(REDIS_URL, decode_responses=True)

    if job_id:
        try:
            await redis_client.set(
                f"EXPORT_JOB:{job_id}",
                json.dumps({
                    "job_id": job_id,
                    "entity": "PRODUCT",
                    "status": "IN_PROGRESS",
                    "params": payload,
                    "started_at": datetime.now(timezone.utc).isoformat()
                }),
                ex=86400
            )
        except Exception as e:
            ic(f"Redis set in_progress error: {e}")

    try:
        file_bytes, file_name, content_type, total_count = await generate_product_export_file(payload)

        # Upload file via utility service
        download_url = await upload_export_file(
            file_bytes=file_bytes,
            filename=file_name,
            content_type=content_type
        )

        result_data = {
            "job_id": job_id,
            "entity": "PRODUCT",
            "status": "COMPLETED",
            "download_url": download_url,
            "file_name": file_name,
            "total_records": total_count,
            "completed_at": datetime.now(timezone.utc).isoformat()
        }

        if job_id:
            try:
                await redis_client.set(
                    f"EXPORT_JOB:{job_id}",
                    json.dumps(result_data),
                    ex=86400
                )
            except Exception as e:
                ic(f"Redis set completed error: {e}")

        # Emit notification event
        try:
            await emit_notification(
                title="Product Export Ready",
                message=f"Export of {total_count} product records ({from_record}-{to_record}) is ready for download.",
                type="info",
                user_id=user_id or shop_id,
                additional_metadata={
                    "download_url": download_url,
                    "file_name": file_name,
                    "entity": "PRODUCT",
                    "count": total_count,
                    "job_id": job_id
                }
            )
        except Exception as e:
            ic(f"Emit notification error: {e}")

        await redis_client.aclose()
        return result_data

    except Exception as e:
        ic(f"Error executing product export task: {e}")
        err_data = {
            "job_id": job_id,
            "entity": "PRODUCT",
            "status": "FAILED",
            "error": str(e),
            "completed_at": datetime.now(timezone.utc).isoformat()
        }
        if job_id:
            try:
                await redis_client.set(
                    f"EXPORT_JOB:{job_id}",
                    json.dumps(err_data),
                    ex=86400
                )
            except Exception:
                pass
        await redis_client.aclose()
        return err_data
