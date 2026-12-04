from core.utils.user_context import get_activity_log_user_info
from models.repo_models.base_repo_model import BaseRepoModel
import asyncio
import re
import json
from fastapi import HTTPException
from models.service_models.base_service_model import BaseServiceModel
from ..models.inventory_model import InventoryPricings,InventoryStocks,InventoryStoragelocations,InventoryReorderPoint
from ..models.product_model import ProductBatches,Products,ProductSerialNumbers,ProductVariants
# from ..models.product_model import Products,ProductBatches,ProductSerialNumbers,ProductVariants
# from ..models.inventory_model import InventoryPricings,InventoryStocks,InventoryStoragelocations
from ..repos.inventory_repo import InventoryRepo
from ..repos.product_repo import ProductRepo
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import select,update,delete,func,or_,and_,String,case,cast,Text,literal,literal_column,text,bindparam,null
from sqlalchemy.dialects.postgresql import JSONB,ARRAY
from sqlalchemy.ext.asyncio import AsyncSession
from hyperlocal_platform.core.decorators.db_session_handler_dec import start_db_transaction
from hyperlocal_platform.core.enums.timezone_enum import TimeZoneEnum
from schemas.v1.prod_inv_schemas.request_schemas import CreateProdInvSchema,UpdateProdInvSchema,DeleteProdInvSchema,CreateUpdateInvAll,UpdateAllProdInvSchema,CreateProdInvBatchSerialnoSchema
from schemas.v1.product_schemas.request_schemas import GetAllProductSchema,GetBulkProductsById,GetProductsById,GetProductsByShopId,CreateProductBatchSchema,CreateProductSchema,CreateProductSerialnoSchema,CreateProductVariantSchema
from schemas.v1.product_schemas.db_schemas import CreateProductDbSchema,UpdateProductDbSchema,DeleteProductDbSchema,CreateProductBatchDbSchema,CreateProductSerialnoDbSchema
from schemas.v1.inventory_schemas.db_schemas import UpdateInventoryPricingDbSchema,UpdateInventoryReorderPointDbSchema,UpdateInventoryStockDbSchema,UpdateInventoryStorageLocationDbSchema,CreateInventoryPricingDbSchema,CreateInventoryReorderPointDbSchema,CreateInventoryStockDbSchema,CreateInventoryStorageLocationDbSchema
from typing import Optional,List,Dict,Any
from icecream import ic
from core.data_formats.enums.product_enums import ProductSerialnoStatusEnums
from hyperlocal_platform.core.utils.uuid_generator import generate_uuid
from integrations.utility_service import get_ui_id,get_shop_unit,get_shop_category
from ...read_db.repos.prod_inv_repo import ProdInvReadDbRepo
from helpers.emit_stock_mov_adj import emit_stock_mov_adj
from helpers.sku_generator import (
    generate_product_sku, validate_sku_uniqueness,
    generate_product_barcode, validate_barcode_uniqueness
)
from ..services.customfield_service import CustomFieldsService
from schemas.v1.request_schemas.customfield_schema import CreateCustomFieldSchema,UpdateCustomFieldSchema,UpdateCustomFieldValueSchema,CreateCustomFieldValueSchema,BulkCreateCustomFieldValuesSchema,GetvaluesByProductId
from core.utils.similarity_check import find_similar_name
from core.utils.stock_out_tracker import sync_products_stock_out_state
from datetime import datetime, timezone

def _build_bulk_import_notification_payload(
    results: List[dict],
    errors: List[str],
    shop_id: Optional[str],
    executing_user_id: Optional[str] = None,
) -> Optional[dict]:
    """Build the notification payload for a bulk import operation."""
    if not (results or errors) or not shop_id:
        return None

    from core.configs.settings_config import SETTINGS
    env_val = str(getattr(SETTINGS.ENVIRONMENT, "value", SETTINGS.ENVIRONMENT)).lower()

    summary_errors = "; ".join(errors[:5])
    more = f" (+{len(errors) - 5} more)" if len(errors) > 5 else ""

    if results and errors:
        title = "Bulk Import Completed"
        notif_type = "warning"
        notif_msg = f"Successfully imported {len(results)} products. {len(errors)} failed: {summary_errors}{more}"
    elif not results and errors:
        title = "Bulk Import Failed"
        notif_type = "error"
        notif_msg = f"Failed to import {len(errors)} products: {summary_errors}{more}"
    else:
        title = "Bulk Import Completed"
        notif_type = "success"
        notif_msg = f"Successfully imported {len(results)} products."

    return {
        "title": title,
        "message": notif_msg,
        "type": notif_type,
        "user_id": executing_user_id or shop_id,
        "additional_metadata": {
            "shop_id": shop_id,
            "audience": "merchant",
            "target_shop": True,
            "count": len(results),
            "failed_count": len(errors),
            "errors": errors[:50],
            "module": "inventory",
            "bulk": True,
            "environment": env_val,
        },
    }


async def emit_bulk_import_notification(
    results: List[dict],
    errors: List[str],
    shop_id: Optional[str],
    executing_user_id: Optional[str] = None,
) -> None:
    """Await emission of a single summary notification for a bulk import operation."""
    payload = _build_bulk_import_notification_payload(
        results=results,
        errors=errors,
        shop_id=shop_id,
        executing_user_id=executing_user_id,
    )
    if not payload:
        return
    try:
        from helpers.emit_notification import emit_notification
        await emit_notification(**payload)
    except Exception as notif_err:
        ic(f"Bulk notification error: {notif_err}")


def schedule_bulk_import_notification(
    results: List[dict],
    errors: List[str],
    shop_id: Optional[str],
    executing_user_id: Optional[str] = None,
) -> None:
    """Schedule a single summary notification for a bulk import operation."""
    payload = _build_bulk_import_notification_payload(
        results=results,
        errors=errors,
        shop_id=shop_id,
        executing_user_id=executing_user_id,
    )
    if not payload:
        return
    try:
        from helpers.emit_notification import emit_notification
        asyncio.create_task(emit_notification(**payload))
    except Exception as notif_err:
        ic(f"Bulk notification error: {notif_err}")


def is_same_batch(b1, b2) -> bool:
    if not b1 and not b2:
        return True
    if not b1 or not b2:
        return False

    b1_id = b1.get("id") if isinstance(b1, dict) else getattr(b1, "id", None)
    b2_id = b2.get("id") if isinstance(b2, dict) else getattr(b2, "id", None)

    b1_name = b1.get("name") if isinstance(b1, dict) else getattr(b1, "name", None)
    b2_name = b2.get("name") if isinstance(b2, dict) else getattr(b2, "name", None)

    s_b1_id = str(b1_id).strip() if b1_id and str(b1_id).strip() else None
    s_b2_id = str(b2_id).strip() if b2_id and str(b2_id).strip() else None

    s_b1_name = str(b1_name).strip().lower() if b1_name and str(b1_name).strip() else None
    s_b2_name = str(b2_name).strip().lower() if b2_name and str(b2_name).strip() else None

    if s_b1_id and s_b2_id:
        return s_b1_id == s_b2_id

    if s_b1_name and s_b2_name:
        return s_b1_name == s_b2_name

    if s_b1_id and s_b2_name and s_b1_id.lower() == s_b2_name:
        return True
    if s_b2_id and s_b1_name and s_b2_id.lower() == s_b1_name:
        return True

    if not s_b1_id and not s_b2_id and not s_b1_name and not s_b2_name:
        return True

    return False

def _has_product_image(prod_data: dict, incoming_data: Any) -> bool:
    def _is_valid_image(val) -> bool:
        if not val:
            return False
        if isinstance(val, list):
            return any(_is_valid_image(item) for item in val)
        if not isinstance(val, str):
            return False
        clean = val.strip().lower()
        if not clean or "placehold.co" in clean or "placeholder" in clean:
            return False
        if clean.startswith("[") and clean.endswith("]"):
            try:
                parsed = json.loads(val)
                if isinstance(parsed, list):
                    return any(_is_valid_image(item) for item in parsed)
            except Exception:
                pass
        return True

    # 1. Check incoming data
    incoming_sources = []
    if isinstance(incoming_data, dict):
        incoming_sources.extend([
            incoming_data.get("image_url"),
            incoming_data.get("images"),
            incoming_data.get("image_urls"),
            incoming_data.get("banner_url"),
        ])
        if isinstance(incoming_data.get("custom_fields"), dict):
            cf = incoming_data["custom_fields"]
            incoming_sources.extend([cf.get("images"), cf.get("image_urls"), cf.get("image_url"), cf.get("banner_url"), cf.get("image")])
        if isinstance(incoming_data.get("additional_infos"), dict):
            ai = incoming_data["additional_infos"]
            incoming_sources.extend([ai.get("images"), ai.get("image_urls"), ai.get("image_url"), ai.get("banner_url"), ai.get("image")])
    else:
        if hasattr(incoming_data, "image_url") and getattr(incoming_data, "image_url"):
            incoming_sources.append(getattr(incoming_data, "image_url"))
        if hasattr(incoming_data, "images") and getattr(incoming_data, "images"):
            incoming_sources.append(getattr(incoming_data, "images"))
        if hasattr(incoming_data, "custom_fields") and isinstance(getattr(incoming_data, "custom_fields"), dict):
            cf = getattr(incoming_data, "custom_fields")
            incoming_sources.extend([cf.get("images"), cf.get("image_urls"), cf.get("image_url"), cf.get("banner_url"), cf.get("image")])
        if hasattr(incoming_data, "additional_infos") and isinstance(getattr(incoming_data, "additional_infos"), dict):
            ai = getattr(incoming_data, "additional_infos")
            incoming_sources.extend([ai.get("images"), ai.get("image_urls"), ai.get("image_url"), ai.get("banner_url"), ai.get("image")])

    for src in incoming_sources:
        if _is_valid_image(src):
            return True

    # 2. Check existing product data from DB
    if isinstance(prod_data, dict):
        existing_sources = [
            prod_data.get("image_url"),
            prod_data.get("images"),
            prod_data.get("image_urls"),
            prod_data.get("banner_url"),
        ]
        if isinstance(prod_data.get("additional_infos"), dict):
            ai = prod_data["additional_infos"]
            existing_sources.extend([ai.get("images"), ai.get("image_urls"), ai.get("image_url"), ai.get("banner_url"), ai.get("image")])
        if isinstance(prod_data.get("custom_fields"), dict):
            cf = prod_data["custom_fields"]
            existing_sources.extend([cf.get("images"), cf.get("image_urls"), cf.get("image_url"), cf.get("banner_url"), cf.get("image")])

        for src in existing_sources:
            if _is_valid_image(src):
                return True

    return False

class ProductInventoryService:
    def __init__(self,session:AsyncSession):
        self.session=session

    async def create(self,data:CreateProdInvSchema, executing_user_id: Optional[str] = None, emit_notif: bool = True):
        try:
            # Initial stock validation
            if getattr(data, "is_initial_stock", False):
                has_var = bool(data.type_infos and data.type_infos.has_variant) or bool(data.variant_infos)
                has_batch = bool(data.type_infos and data.type_infos.has_batch) or bool(data.batches)

                if not has_var and not has_batch:
                    if data.buy_price is None or float(data.buy_price) <= 0:
                        raise ValueError("Buy price is mandatory and must be greater than 0 for initial stock.")
                    if data.sell_price is None or float(data.sell_price) <= 0:
                        raise ValueError("Sell price is mandatory and must be greater than 0 for initial stock.")
                    if data.have_tracking:
                        stock_val = data.stocks
                        if (stock_val is None or float(stock_val) <= 0) and isinstance(data.custom_fields, dict):
                            stock_val = data.custom_fields.get("opening_stock")
                        if stock_val is None or float(stock_val) <= 0:
                            raise ValueError("Opening stock is mandatory and must be greater than 0 for tracked initial stock.")

                if has_var and data.variant_infos:
                    for v in data.variant_infos:
                        v_name = v.name or "Variant"
                        v_buy = v.buy_price if (v.buy_price is not None and float(v.buy_price) > 0) else data.buy_price
                        if v_buy is None or float(v_buy) <= 0:
                            raise ValueError(f"Buy price is mandatory and must be greater than 0 for variant '{v_name}'.")
                        v_sell = v.sell_price if (v.sell_price is not None and float(v.sell_price) > 0) else data.sell_price
                        if v_sell is None or float(v_sell) <= 0:
                            raise ValueError(f"Sell price is mandatory and must be greater than 0 for variant '{v_name}'.")
                        if data.have_tracking:
                            v_batches = getattr(v, 'batches', None) or getattr(v, 'batch_infos', None)
                            if v_batches and isinstance(v_batches, dict):
                                v_batches = [v_batches]
                            if v_batches:
                                for vb in v_batches:
                                    vb_dict = vb if isinstance(vb, dict) else (vb.model_dump() if hasattr(vb, 'model_dump') else vb.__dict__)
                                    vb_name = vb_dict.get('name') or vb_dict.get('batch_name') or 'Batch'
                                    vb_buy = vb_dict.get('buy_price') if (vb_dict.get('buy_price') is not None and float(vb_dict.get('buy_price')) > 0) else v_buy
                                    if vb_buy is None or float(vb_buy) <= 0:
                                        raise ValueError(f"Buy price is mandatory and must be greater than 0 for batch '{vb_name}'.")
                                    vb_sell = vb_dict.get('sell_price') if (vb_dict.get('sell_price') is not None and float(vb_dict.get('sell_price')) > 0) else v_sell
                                    if vb_sell is None or float(vb_sell) <= 0:
                                        raise ValueError(f"Sell price is mandatory and must be greater than 0 for batch '{vb_name}'.")
                                    vb_stock = vb_dict.get('stocks') or vb_dict.get('stock')
                                    if vb_stock is None or float(vb_stock) <= 0:
                                        raise ValueError(f"Opening stock is mandatory and must be greater than 0 for tracked initial stock (variant '{v_name}', batch '{vb_name}').")
                            else:
                                v_stock = v.stocks
                                if v_stock is None or float(v_stock) <= 0:
                                    raise ValueError(f"Opening stock is mandatory and must be greater than 0 for tracked initial stock (variant '{v_name}').")

                if has_batch and data.batches:
                    for b in data.batches:
                        b_dict = b if isinstance(b, dict) else (b.model_dump() if hasattr(b, 'model_dump') else b.__dict__)
                        b_name = b_dict.get('name') or 'Batch'
                        b_buy = b_dict.get('buy_price') if (b_dict.get('buy_price') is not None and float(b_dict.get('buy_price')) > 0) else data.buy_price
                        if b_buy is None or float(b_buy) <= 0:
                            raise ValueError(f"Buy price is mandatory and must be greater than 0 for batch '{b_name}'.")
                        b_sell = b_dict.get('sell_price') if (b_dict.get('sell_price') is not None and float(b_dict.get('sell_price')) > 0) else data.sell_price
                        if b_sell is None or float(b_sell) <= 0:
                            raise ValueError(f"Sell price is mandatory and must be greater than 0 for batch '{b_name}'.")
                        if data.have_tracking:
                            b_stock = b_dict.get('stocks') or b_dict.get('stock')
                            if b_stock is None or float(b_stock) <= 0:
                                raise ValueError(f"Opening stock is mandatory and must be greater than 0 for tracked initial stock (batch '{b_name}').")

            variants_toadd=[]
            storage_location_toadd=[]
            pricing_toadd=[]
            rop_toadd=[]

            product_id=generate_uuid()
            
            # Product Name Uniqueness Check
            if data.name:
                name_stmt = select(Products.name).where(Products.shop_id == data.shop_id)
                existing_names = list((await self.session.execute(name_stmt)).scalars().all())
                clean_name = data.name.strip()
                if clean_name.lower() in {n.strip().lower() for n in existing_names if n}:
                    raise ValueError(f"Product '{data.name}' already exists in this shop.")
                similar = find_similar_name(clean_name, existing_names)
                if similar:
                    raise ValueError(f"A product with a similar name '{similar}' already exists.")

            # Product SKU & Barcode Resolution
            if data.sku:
                if not await validate_sku_uniqueness(self.session, data.shop_id, data.sku):
                    raise ValueError(f"Product SKU '{data.sku}' already exists.")
                product_sku = data.sku
            else:
                product_sku = await generate_product_sku(self.session, data.shop_id, data.category_id, data.name)



            if data.barcode:
                if not await validate_barcode_uniqueness(self.session, data.shop_id, data.barcode):
                    raise ValueError(f"Product Barcode '{data.barcode}' already exists.")
                product_barcode = data.barcode
            else:
                product_barcode = await generate_product_barcode(self.session, data.shop_id)

            if data.type_infos.has_variant:
                for variant in data.variant_infos:
                    variant_id=generate_uuid()
                    
                    # Variant SKU & Barcode Resolution
                    if variant.sku:
                        if not await validate_sku_uniqueness(self.session, data.shop_id, variant.sku):
                            raise ValueError(f"Variant SKU '{variant.sku}' already exists.")
                        variant_sku = variant.sku
                    else:
                        variant_sku = await generate_product_sku(self.session, data.shop_id, data.category_id, data.name, variant.name)

                    if variant.barcode:
                        if not await validate_barcode_uniqueness(self.session, data.shop_id, variant.barcode):
                            raise ValueError(f"Variant Barcode '{variant.barcode}' already exists.")
                        variant_barcode = variant.barcode
                    else:
                        variant_barcode = await generate_product_barcode(self.session, data.shop_id)

                    variants_toadd.append(
                        ProductVariants(
                            id=variant_id,
                            sku=variant_sku,
                            barcode=variant_barcode,
                            product_id=product_id,
                            shop_id=data.shop_id,
                            name=variant.name
                        )
                    )

                    buy_price = variant.buy_price if variant.buy_price is not None else (data.buy_price or 0.0)
                    sell_price = variant.sell_price if variant.sell_price is not None else (data.sell_price or 0.0)

                    if variant.buy_price is not None or variant.sell_price is not None or data.sell_price is not None or data.buy_price is not None or variant.mrp is not None or data.mrp is not None:
                        var_pricing_add = {}
                        if variant.mrp is not None:
                            var_pricing_add["mrp"] = variant.mrp
                        elif data.mrp is not None:
                            var_pricing_add["mrp"] = data.mrp

                        if variant.discount_percent is not None:
                            var_pricing_add["discount_percent"] = variant.discount_percent
                        elif data.discount_percent is not None:
                            var_pricing_add["discount_percent"] = data.discount_percent

                        if getattr(variant, "discount_type", None) is not None:
                            var_pricing_add["discount_type"] = variant.discount_type
                        elif getattr(data, "discount_type", None) is not None:
                            var_pricing_add["discount_type"] = data.discount_type

                        if getattr(variant, "discount_amount", None) is not None:
                            var_pricing_add["discount_amount"] = variant.discount_amount
                        elif getattr(data, "discount_amount", None) is not None:
                            var_pricing_add["discount_amount"] = data.discount_amount

                        if variant.offer_valid_until is not None:
                            var_pricing_add["offer_valid_until"] = str(variant.offer_valid_until) if variant.offer_valid_until else None
                        elif data.offer_valid_until is not None:
                            var_pricing_add["offer_valid_until"] = str(data.offer_valid_until) if data.offer_valid_until else None

                        # Tax Inclusive Settings
                        if getattr(variant, "buy_price_tax_inclusive", None) is not None:
                            var_pricing_add["buy_price_tax_inclusive"] = variant.buy_price_tax_inclusive
                        elif getattr(data, "buy_price_tax_inclusive", None) is not None:
                            var_pricing_add["buy_price_tax_inclusive"] = data.buy_price_tax_inclusive
                        elif isinstance(data.custom_fields, dict) and data.custom_fields.get("buy_price_tax_inclusive") is not None:
                            var_pricing_add["buy_price_tax_inclusive"] = data.custom_fields["buy_price_tax_inclusive"]
                        else:
                            var_pricing_add["buy_price_tax_inclusive"] = True

                        if getattr(variant, "cost_price_tax_inclusive", None) is not None:
                            var_pricing_add["cost_price_tax_inclusive"] = variant.cost_price_tax_inclusive
                        elif getattr(data, "cost_price_tax_inclusive", None) is not None:
                            var_pricing_add["cost_price_tax_inclusive"] = data.cost_price_tax_inclusive
                        elif isinstance(data.custom_fields, dict) and data.custom_fields.get("cost_price_tax_inclusive") is not None:
                            var_pricing_add["cost_price_tax_inclusive"] = data.custom_fields["cost_price_tax_inclusive"]
                        else:
                            var_pricing_add["cost_price_tax_inclusive"] = True

                        var_cost_type = getattr(variant, "cost_tax_type", None) or getattr(data, "cost_tax_type", None) or (data.custom_fields.get("cost_tax_type") if isinstance(data.custom_fields, dict) else None) or "inclusive"
                        var_pricing_add["cost_tax_type"] = var_cost_type

                        var_p_type = getattr(variant, "pricing_tax_type", None) or getattr(data, "pricing_tax_type", None) or (data.custom_fields.get("pricing_tax_type") if isinstance(data.custom_fields, dict) else None) or "inclusive"
                        var_pricing_add["pricing_tax_type"] = var_p_type

                        inv_pricing_id = generate_uuid()
                        pricing_toadd.append(
                            InventoryPricings(
                                id=inv_pricing_id,
                                product_id=product_id,
                                shop_id=data.shop_id,
                                variant_id=variant_id,
                                buy_price=buy_price,
                                sell_price=sell_price,
                                online_sell_price=variant.online_sell_price if variant.online_sell_price is not None else (data.online_sell_price or 0.0),
                                additional_infos=var_pricing_add or None
                            )
                        )

                    stl=None

                    if variant.storage_location:
                        stl=variant.storage_location
                    

                    if stl:
                        inv_stl_id=generate_uuid()
                        storage_location_toadd.append(
                            InventoryStoragelocations(
                                id=inv_stl_id,
                                product_id=product_id,
                                shop_id=data.shop_id,
                                variant_id=variant_id,
                                name=stl
                            )
                        )
                    
                    rop=1
                    if variant.reorder_point:
                        rop=variant.reorder_point
                    online_rop=0.0
                    if variant.online_reorder_point:
                        online_rop=variant.online_reorder_point

                    rop_id=generate_uuid()
                    rop_toadd.append(
                        InventoryReorderPoint(
                            id=rop_id,
                            product_id=product_id,
                            shop_id=data.shop_id,
                            variant_id=variant_id,
                            reorder_point=rop,
                            online_reorder_point=online_rop
                        )
                    )

                
            else:
                
                buy_price = data.buy_price or 0.0
                sell_price = data.sell_price or 0.0

                if data.buy_price is not None or data.sell_price is not None or data.mrp is not None or getattr(data, "discount_amount", None) is not None:
                    pricing_additional_infos = {}
                    if data.mrp is not None:
                        pricing_additional_infos["mrp"] = data.mrp
                    if data.discount_percent is not None:
                        pricing_additional_infos["discount_percent"] = data.discount_percent
                    if getattr(data, "discount_type", None) is not None:
                        pricing_additional_infos["discount_type"] = data.discount_type
                    if getattr(data, "discount_amount", None) is not None:
                        pricing_additional_infos["discount_amount"] = data.discount_amount
                    if data.offer_valid_until is not None:
                        pricing_additional_infos["offer_valid_until"] = str(data.offer_valid_until) if data.offer_valid_until else None

                    # Tax Inclusive Settings
                    if getattr(data, "buy_price_tax_inclusive", None) is not None:
                        pricing_additional_infos["buy_price_tax_inclusive"] = data.buy_price_tax_inclusive
                    elif isinstance(data.custom_fields, dict) and data.custom_fields.get("buy_price_tax_inclusive") is not None:
                        pricing_additional_infos["buy_price_tax_inclusive"] = data.custom_fields["buy_price_tax_inclusive"]
                    else:
                        pricing_additional_infos["buy_price_tax_inclusive"] = True

                    if getattr(data, "cost_price_tax_inclusive", None) is not None:
                        pricing_additional_infos["cost_price_tax_inclusive"] = data.cost_price_tax_inclusive
                    elif isinstance(data.custom_fields, dict) and data.custom_fields.get("cost_price_tax_inclusive") is not None:
                        pricing_additional_infos["cost_price_tax_inclusive"] = data.custom_fields["cost_price_tax_inclusive"]
                    else:
                        pricing_additional_infos["cost_price_tax_inclusive"] = True

                    cost_type_val = getattr(data, "cost_tax_type", None) or (data.custom_fields.get("cost_tax_type") if isinstance(data.custom_fields, dict) else None) or "inclusive"
                    pricing_additional_infos["cost_tax_type"] = cost_type_val

                    pricing_type_val = getattr(data, "pricing_tax_type", None) or (data.custom_fields.get("pricing_tax_type") if isinstance(data.custom_fields, dict) else None) or "inclusive"
                    pricing_additional_infos["pricing_tax_type"] = pricing_type_val

                    inv_pricing_id = generate_uuid()
                    pricing_toadd.append(
                        InventoryPricings(
                            id=inv_pricing_id,
                            product_id=product_id,
                            shop_id=data.shop_id,
                            buy_price=buy_price,
                            sell_price=sell_price,
                            online_sell_price=data.online_sell_price or 0.0,
                            additional_infos=pricing_additional_infos or None
                        )
                    )


                stl=data.storage_location or None
                if stl:
                    inv_stl_id=generate_uuid()
                    storage_location_toadd.append(
                        InventoryStoragelocations(
                            id=inv_stl_id,
                            product_id=product_id,
                            shop_id=data.shop_id,
                            name=stl
                        )
                    )
                
                rop=data.reorder_point or 1
                online_rop=data.online_reorder_point or 0.0
                rop_id=generate_uuid()
                rop_toadd.append(
                    InventoryReorderPoint(
                        id=rop_id,
                        product_id=product_id,
                        shop_id=data.shop_id,
                        variant_id=None,
                        reorder_point=rop,
                        online_reorder_point=online_rop
                    )
                )

            ui_id_res = await get_ui_id(shop_id=data.shop_id)
            ic(ui_id_res)
            if isinstance(ui_id_res, dict) and ui_id_res.get("prefix") and ui_id_res.get("current_number") is not None:
                ui_id = f"{ui_id_res.get('prefix')}-{ui_id_res.get('current_number')}"
            else:
                prod_count_stmt = select(func.count(Products.id)).where(Products.shop_id == data.shop_id)
                count = (await self.session.execute(prod_count_stmt)).scalar() or 0
                ui_id = f"PRD-{count + 1:05d}"
            ic(ui_id)
            cf_data = data.custom_fields or {}
            if not isinstance(cf_data, dict):
                cf_data = {}
            else:
                cf_data = dict(cf_data)
            if data.additional_infos and isinstance(data.additional_infos, dict):
                cf_data.update(data.additional_infos)
            add_details = getattr(data, "additional_details", None)
            if add_details is None and data.additional_infos and isinstance(data.additional_infos, dict):
                add_details = data.additional_infos.get("additional_details")
            if add_details is not None:
                cf_data["additional_details"] = add_details
            if data.mrp is not None:
                cf_data["mrp"] = data.mrp
            if data.discount_percent is not None:
                cf_data["discount_percent"] = data.discount_percent
            if getattr(data, "discount_type", None) is not None:
                cf_data["discount_type"] = data.discount_type
            if getattr(data, "discount_amount", None) is not None:
                cf_data["discount_amount"] = data.discount_amount
            if data.offer_valid_until is not None:
                cf_data["offer_valid_until"] = str(data.offer_valid_until) if data.offer_valid_until else None

            # Tax inclusive fields
            for k in ["buy_price_tax_inclusive", "cost_price_tax_inclusive", "cost_tax_type", "pricing_tax_type"]:
                val = getattr(data, k, None)
                if val is not None:
                    cf_data[k] = val
                elif isinstance(data.custom_fields, dict) and data.custom_fields.get(k) is not None:
                    cf_data[k] = data.custom_fields[k]
                elif k in ["buy_price_tax_inclusive", "cost_price_tax_inclusive"]:
                    cf_data.setdefault(k, True)
                elif k in ["cost_tax_type", "pricing_tax_type"]:
                    cf_data.setdefault(k, "inclusive")

            v_types = data.variant_types or (cf_data.get("variant_types") if isinstance(cf_data, dict) else None)
            if v_types:
                cf_data["variant_types"] = [vt.model_dump() if hasattr(vt, 'model_dump') else vt for vt in v_types]
            ret_pol = getattr(data, "return_policy", None) or (cf_data.get("return_policy") if isinstance(cf_data, dict) else None)
            if ret_pol is not None:
                cf_data["return_policy"] = ret_pol
                cf_data.pop("refund_policy", None)

            have_tracking = getattr(data, 'have_tracking', True) if getattr(data, 'have_tracking', None) is not None else True
            has_stock = False
            if getattr(data, 'stocks', None) and float(data.stocks) > 0:
                has_stock = True
            elif isinstance(data.custom_fields, dict) and data.custom_fields.get("opening_stock") and float(data.custom_fields.get("opening_stock")) > 0:
                has_stock = True
            elif getattr(data, 'serial_numbers', None) or getattr(data, 'serialno_infos', None):
                has_stock = True
            elif getattr(data, 'batches', None) or getattr(data, 'batch_infos', None):
                b_list = getattr(data, 'batches', None) or getattr(data, 'batch_infos', None)
                if isinstance(b_list, dict):
                    b_list = [b_list]
                for b in (b_list or []):
                    b_dict = b if isinstance(b, dict) else (b.model_dump() if hasattr(b, 'model_dump') else getattr(b, '__dict__', {}))
                    if float(b_dict.get('stocks') or b_dict.get('stock') or 0) > 0:
                        has_stock = True
                        break
            if not has_stock and getattr(data, 'type_infos', None) and getattr(data.type_infos, 'has_variant', False) and getattr(data, 'variant_infos', None):
                for v in data.variant_infos:
                    v_stock = getattr(v, 'stocks', None)
                    if v_stock and float(v_stock) > 0:
                        has_stock = True
                        break
                    v_serials = getattr(v, 'serial_numbers', None) or getattr(v, 'serialno_infos', None)
                    if v_serials:
                        has_stock = True
                        break
                    v_batches = getattr(v, 'batches', None) or getattr(v, 'batch_infos', None)
                    if isinstance(v_batches, dict):
                        v_batches = [v_batches]
                    for b in (v_batches or []):
                        b_dict = b if isinstance(b, dict) else (b.model_dump() if hasattr(b, 'model_dump') else getattr(b, '__dict__', {}))
                        if float(b_dict.get('stocks') or b_dict.get('stock') or 0) > 0:
                            has_stock = True
                            break
                    if has_stock:
                        break

            if getattr(data, "is_initial_stock", False):
                is_active = True
                if isinstance(cf_data, dict):
                    cf_data["is_active"] = True
            else:
                is_active = data.is_active if getattr(data, 'is_active', None) is not None else (True if (has_stock or not have_tracking) else False)

            product_toadd=CreateProductDbSchema(
                id=product_id,
                ui_id=ui_id,
                is_active=is_active,
                sku=product_sku,
                barcode=product_barcode,
                brand=data.brand or None,
                additional_infos=cf_data,
                out_of_stock_since=datetime.now(timezone.utc) if (have_tracking and is_active and not has_stock) else None,
                **data.model_dump(exclude=["is_initial_stock","stocks","variant_types","variant_infos","storage_location","buy_price","sell_price","sku","barcode","online_sell_price","online_reorder_point","brand","custom_fields","additional_infos","is_active","return_policy","mrp","discount_percent","discount_type","discount_amount","offer_valid_until","batches","batch_infos","serial_numbers","serialno_infos"])
            )

            product_repo_obj=ProductRepo(session=self.session)
            product_add_res=await product_repo_obj.create_product(data=product_toadd)
            variant_res=None
            if product_add_res and data.type_infos.has_variant and variants_toadd:
                variant_res=await product_repo_obj.create_bulk_variant(data=variants_toadd)
                ic(variant_res)
            
            if product_add_res:
                inv_repo_obj=InventoryRepo(session=self.session)

                await inv_repo_obj.create_bulk_pricing(data=pricing_toadd)
                await inv_repo_obj.create_bulk_storage_location(data=storage_location_toadd)
                await inv_repo_obj.create_bulk_reorder_point(data=rop_toadd)
                await self.session.flush()

                if data.custom_fields and isinstance(data.custom_fields, dict):
                    reserved_keys = {"return_policy", "refund_policy", "variant_types", "is_active", "visible_online"}
                    cf_entries = [
                        {'field_id': k, "value": str(v) if not isinstance(v, str) else v}
                        for k, v in data.custom_fields.items()
                        if k not in reserved_keys and isinstance(v, (str, int, float, bool))
                    ]
                    if cf_entries:
                        try:
                            cust_obj = await CustomFieldsService(session=self.session).upsert_values(
                                data=CreateCustomFieldValueSchema(
                                    shop_id=data.shop_id,
                                    product_id=product_id,
                                    value_infos=cf_entries
                                )
                            )
                            ic(cust_obj)
                        except Exception as cf_err:
                            ic(f"Warning: Failed to upsert custom fields: {cf_err}")
                
                # Handle initial opening stock update if provided (> 0)
                stock_update_payloads = []
                has_batch = bool(data.type_infos and data.type_infos.has_batch)
                has_variant = bool(data.type_infos and data.type_infos.has_variant)

                if has_variant and data.variant_infos and variants_toadd:
                    for v_item, v_obj in zip(data.variant_infos, variants_toadd):
                        # Check variant-level batches
                        v_batches = getattr(v_item, 'batches', None) or getattr(v_item, 'batch_infos', None)
                        if v_batches and isinstance(v_batches, dict):
                            v_batches = [v_batches]

                        if has_batch and v_batches:
                            for b in v_batches:
                                b_dict = b if isinstance(b, dict) else (b.model_dump() if hasattr(b, 'model_dump') else b.__dict__)
                                b_name = b_dict.get('name') or b_dict.get('batch_name')
                                b_exp = b_dict.get('expiry_date') or b_dict.get('exp_date')
                                b_mfg = b_dict.get('manufacturing_date') or b_dict.get('mfg_date')
                                raw_serials = b_dict.get('serial_numbers') or b_dict.get('serialno_infos') or []
                                if isinstance(raw_serials, (str, int, dict)):
                                    raw_serials = [raw_serials]
                                serialno_infos = [{'name': str(s).strip()} if isinstance(s, (str, int)) else s for s in raw_serials]
                                b_stock = float(b_dict.get('stocks') or b_dict.get('stock') or (len(serialno_infos) if serialno_infos else 0.0))
                                if b_name and b_stock > 0:
                                    stock_update_payloads.append({
                                        'shop_id': data.shop_id,
                                        'product_id': product_id,
                                        'variant_id': v_obj.id,
                                        'batch_infos': {
                                            'name': str(b_name),
                                            'expiry_date': str(b_exp) if b_exp else str(date.today()),
                                            'manufacturing_date': str(b_mfg) if b_mfg else str(date.today()),
                                        },
                                        'serialno_infos': serialno_infos,
                                        'stocks': b_stock,
                                        'storage_location': b_dict.get('storage_location') or v_item.storage_location or None,
                                        'reorder_point': v_item.reorder_point or 1,
                                        'online_reorder_point': v_item.online_reorder_point or 0.0,
                                        'name': data.name,
                                        'gst': data.gst or "0%",
                                        'description': data.description,
                                        'buy_price': float(b_dict.get('buy_price') or v_item.buy_price or 0.0),
                                        'buy_price_tax_inclusive': True,
                                        'cost_price_tax_inclusive': True,
                                        'cost_tax_type': 'inclusive',
                                        'pricing_tax_type': 'inclusive',
                                        'sell_price': float(b_dict.get('sell_price') or v_item.sell_price or 0.0),
                                        'online_sell_price': float(v_item.online_sell_price or 0.0),
                                        'mrp': float(b_dict.get('mrp') or getattr(v_item, 'mrp', None) or data.mrp or 0.0) if (b_dict.get('mrp') or getattr(v_item, 'mrp', None) or data.mrp) else None,
                                        'type': 'INCREMENT',
                                        'entity_name': 'OPENING_STOCK',
                                        'entity_id': ui_id,
                                        'ui_id': ui_id,
                                        'create_stock_mov_adj': True
                                    })
                        else:
                            raw_serials = getattr(v_item, 'serial_numbers', None) or (v_item.get('serial_numbers') if isinstance(v_item, dict) else None) or getattr(v_item, 'serialno_infos', None) or (v_item.get('serialno_infos') if isinstance(v_item, dict) else None) or []
                            if isinstance(raw_serials, (str, int, dict)):
                                raw_serials = [raw_serials]
                            serialno_infos = [{'name': str(s).strip()} if isinstance(s, (str, int)) else s for s in raw_serials]
                            stock_val = getattr(v_item, 'stocks', None)
                            if (stock_val is None or float(stock_val) == 0) and serialno_infos:
                                stock_val = len(serialno_infos)
                            have_tracking = getattr(data, 'have_tracking', True)
                            if have_tracking and stock_val is not None and float(stock_val) > 0:
                                stock_update_payloads.append({
                                    'shop_id': data.shop_id,
                                    'product_id': product_id,
                                    'variant_id': v_obj.id,
                                    'batch_infos': None,
                                    'serialno_infos': serialno_infos,
                                    'stocks': float(stock_val),
                                    'storage_location': v_item.storage_location or None,
                                    'reorder_point': v_item.reorder_point or 1,
                                    'online_reorder_point': v_item.online_reorder_point or 0.0,
                                    'name': data.name,
                                    'gst': data.gst or "0%",
                                    'description': data.description,
                                    'buy_price': v_item.buy_price or 0.0,
                                    'buy_price_tax_inclusive': True,
                                    'cost_price_tax_inclusive': True,
                                    'cost_tax_type': 'inclusive',
                                    'pricing_tax_type': 'inclusive',
                                    'sell_price': v_item.sell_price or 0.0,
                                    'online_sell_price': v_item.online_sell_price or 0.0,
                                    'mrp': getattr(v_item, 'mrp', None) or data.mrp,
                                    'type': 'INCREMENT',
                                    'entity_name': 'OPENING_STOCK',
                                    'entity_id': ui_id,
                                    'ui_id': ui_id,
                                    'create_stock_mov_adj': True
                                })
                else:
                    p_batches = getattr(data, 'batches', None) or getattr(data, 'batch_infos', None)
                    if not p_batches and isinstance(data.custom_fields, dict):
                        if data.custom_fields.get("batch_info"):
                            p_batches = [data.custom_fields["batch_info"]]
                        elif data.custom_fields.get("batches"):
                            p_batches = data.custom_fields["batches"]

                    if p_batches and isinstance(p_batches, dict):
                        p_batches = [p_batches]

                    if has_batch and p_batches:
                        for b in p_batches:
                            b_dict = b if isinstance(b, dict) else (b.model_dump() if hasattr(b, 'model_dump') else b.__dict__)
                            b_name = b_dict.get('name') or b_dict.get('batch_name')
                            b_exp = b_dict.get('expiry_date') or b_dict.get('exp_date')
                            b_mfg = b_dict.get('manufacturing_date') or b_dict.get('mfg_date')
                            raw_serials = b_dict.get('serial_numbers') or b_dict.get('serialno_infos') or []
                            if isinstance(raw_serials, (str, int, dict)):
                                raw_serials = [raw_serials]
                            serialno_infos = [{'name': str(s).strip()} if isinstance(s, (str, int)) else s for s in raw_serials]
                            b_stock = float(b_dict.get('stocks') or b_dict.get('stock') or data.stocks or (len(serialno_infos) if serialno_infos else 0.0))
                            if b_name and b_stock > 0:
                                stock_update_payloads.append({
                                    'shop_id': data.shop_id,
                                    'product_id': product_id,
                                    'variant_id': None,
                                    'batch_infos': {
                                        'name': str(b_name),
                                        'expiry_date': str(b_exp) if b_exp else str(date.today()),
                                        'manufacturing_date': str(b_mfg) if b_mfg else str(date.today()),
                                    },
                                    'serialno_infos': serialno_infos,
                                    'stocks': b_stock,
                                    'storage_location': b_dict.get('storage_location') or data.storage_location or None,
                                    'reorder_point': data.reorder_point or 1,
                                    'online_reorder_point': data.online_reorder_point or 0.0,
                                    'name': data.name,
                                    'gst': data.gst or "0%",
                                    'description': data.description,
                                    'buy_price': float(b_dict.get('buy_price') or data.buy_price or 0.0),
                                    'buy_price_tax_inclusive': True,
                                    'cost_price_tax_inclusive': True,
                                    'cost_tax_type': 'inclusive',
                                    'pricing_tax_type': 'inclusive',
                                    'sell_price': float(b_dict.get('sell_price') or data.sell_price or 0.0),
                                    'online_sell_price': float(data.online_sell_price or 0.0),
                                    'mrp': float(b_dict.get('mrp') or data.mrp or 0.0) if (b_dict.get('mrp') or data.mrp) else None,
                                    'type': 'INCREMENT',
                                    'entity_name': 'OPENING_STOCK',
                                    'entity_id': ui_id,
                                    'ui_id': ui_id,
                                    'create_stock_mov_adj': True
                                })
                    else:
                        raw_serials = getattr(data, 'serial_numbers', None) or getattr(data, 'serialno_infos', None) or (data.custom_fields.get("serial_numbers") if isinstance(data.custom_fields, dict) else None) or (data.custom_fields.get("serialno_infos") if isinstance(data.custom_fields, dict) else None) or []
                        if isinstance(raw_serials, (str, int, dict)):
                            raw_serials = [raw_serials]
                        serialno_infos = [{'name': str(s).strip()} if isinstance(s, (str, int)) else s for s in raw_serials]

                        stock_val = getattr(data, 'stocks', None)
                        if (stock_val is None or float(stock_val) == 0) and isinstance(data.custom_fields, dict):
                            cf_stock = data.custom_fields.get("opening_stock")
                            if cf_stock is not None and float(cf_stock) > 0:
                                stock_val = cf_stock

                        if (stock_val is None or float(stock_val) == 0) and serialno_infos:
                            stock_val = len(serialno_infos)

                        have_tracking = getattr(data, 'have_tracking', True)
                        if have_tracking and stock_val is not None and float(stock_val) > 0:
                            stock_update_payloads.append({
                                'shop_id': data.shop_id,
                                'product_id': product_id,
                                'variant_id': None,
                                'batch_infos': None,
                                'serialno_infos': serialno_infos,
                                'stocks': float(stock_val),
                                'storage_location': data.storage_location or None,
                                'reorder_point': data.reorder_point or 1,
                                'online_reorder_point': data.online_reorder_point or 0.0,
                                'name': data.name,
                                'gst': data.gst or "0%",
                                'description': data.description,
                                'buy_price': data.buy_price or 0.0,
                                'buy_price_tax_inclusive': True,
                                'cost_price_tax_inclusive': True,
                                'cost_tax_type': 'inclusive',
                                'pricing_tax_type': 'inclusive',
                                'sell_price': data.sell_price or 0.0,
                                'online_sell_price': data.online_sell_price or 0.0,
                                'mrp': data.mrp,
                                'type': 'INCREMENT',
                                'entity_name': 'OPENING_STOCK',
                                'entity_id': ui_id,
                                'ui_id': ui_id,
                                'create_stock_mov_adj': True
                            })

                if stock_update_payloads:
                    try:
                        await self.session.flush()
                        for p in stock_update_payloads:
                            p['is_active'] = is_active
                        update_payload = [UpdateAllProdInvSchema(**payload) for payload in stock_update_payloads]
                        await self.update_all(data=update_payload, executing_user_id=executing_user_id)
                        if not is_active:
                            await product_repo_obj.update_bulk_product(data=[UpdateProductDbSchema(id=product_id, shop_id=data.shop_id, is_active=False)])
                            await self.session.flush()
                    except Exception as e:
                        ic(f"Error applying opening stock during product creation: {e}")

                try:
                    prod_name = getattr(data, 'name', None) or "Product"
                    from messaging.main import RabbitMQMessagingConfig
                    rabbitmq_msg_obj = RabbitMQMessagingConfig()
                    await rabbitmq_msg_obj.publish_event(
                        routing_key="activity_logs.routing.key",
                        exchange_name="activity_logs.exchange",
                        payload={
                            "shop_id": data.shop_id,
                            **get_activity_log_user_info(),
                            "service": "Inventory",
                            "action": "CREATED",
                            "entity_type": "PRODUCTS",
                            "entity_id": str(ui_id),
                            "entity_name": str(prod_name),
                            "description": f"Created Product {prod_name} ({ui_id})",
                            "changes": []
                        },
                        headers={}
                    )
                except Exception as e:
                    ic(f"Failed to publish activity log: {e}")



                    
                # Sync to Read DB
                try:
                    read_db_res=await ProdInvReadDbRepo.add_updatereaddb(
                        shop_id=data.shop_id,
                        product_ids=[product_id],
                        session=self.session
                    )
                    ic(read_db_res)
                except Exception as e:
                    ic(f"Error syncing to read DB on create: {e}")
                    
                try:
                    from messaging.main import RabbitMQMessagingConfig
                    rabbitmq_msg_obj = RabbitMQMessagingConfig()
                    
                    analytics_payload = {
                        "shop_id": data.shop_id,
                        "entity_name": "PRODUCT",
                        "entity_id": str(product_id),
                        "action": "CREATE"
                    }

                    await rabbitmq_msg_obj.publish_event(
                        routing_key="analytics.service.routing.key",
                        exchange_name="analytics.service.exchange",
                        payload=analytics_payload,
                        headers={
                            "entity_name": "prodinv_event",
                            "service_name": "ANALYTICS",
                            "saga_id": "none",
                            "reply_key": "none",
                            "reply_exchange": "none",
                            "reply_entity_name": "none",
                            "body": analytics_payload
                        }
                    )
                except Exception as e:
                    ic(f"Failed to publish analytics event: {e}")
            
            # Emit Success Notification (suppressed during bulk import)
            if emit_notif:
                try:
                    from helpers.emit_notification import emit_notification
                    asyncio.create_task(emit_notification(
                        title="Product Created",
                        message=f"Product '{data.name}' has been successfully created.",
                        type="info",
                        user_id=executing_user_id or data.shop_id,
                        additional_metadata={
                            "product_id": product_id,
                            "shop_id": data.shop_id,
                            "audience": "merchant",
                            "target_shop": True,
                        }
                    ))
                except Exception as notification_error:
                    ic(f"Notification error: {notification_error}")
            
            return product_add_res

        except Exception as e:
            # Emit Error Notification (suppressed during bulk import)
            if emit_notif:
                try:
                    from helpers.emit_notification import emit_notification
                    asyncio.create_task(emit_notification(
                        title="Product Creation Failed",
                        message=f"Failed to create product '{data.name}': {str(e)}",
                        type="error",
                        user_id=executing_user_id or data.shop_id,
                        additional_metadata={
                            "shop_id": data.shop_id,
                            "audience": "merchant",
                            "target_shop": True,
                        }
                    ))
                except Exception as notification_error:
                    ic(f"Notification error: {notification_error}")
            raise e

    async def create_bulk_prodinv_items(
        self,
        data: List[CreateProdInvSchema],
        executing_user_id: Optional[str] = None,
        pre_errors: Optional[List[str]] = None,
    ):
        if not data:
            return [], []

        shop_id = data[0].shop_id
        results = []
        errors = []

        try:
            # 1. Pre-fetch Barcode baseline in 1 query
            bc_stmt = select(Products.barcode).where(
                Products.shop_id == shop_id,
                Products.barcode.like("BAR%")
            ).order_by(Products.barcode.desc()).limit(1)
            max_bc = (await self.session.execute(bc_stmt)).scalars().first()
            current_bc_num = 0
            if max_bc and max_bc.startswith("BAR") and max_bc[3:].isdigit():
                current_bc_num = int(max_bc[3:])

            # 2. Pre-fetch existing Barcodes & SKUs for this shop in 2 fast queries
            existing_bc_stmt = select(Products.barcode).where(Products.shop_id == shop_id)
            existing_barcodes = set((await self.session.execute(existing_bc_stmt)).scalars().all())

            existing_skus_stmt = select(Products.sku).where(Products.shop_id == shop_id)
            existing_skus = set((await self.session.execute(existing_skus_stmt)).scalars().all())

            var_bc_stmt = select(ProductVariants.barcode).where(ProductVariants.shop_id == shop_id)
            existing_barcodes.update((await self.session.execute(var_bc_stmt)).scalars().all())

            var_skus_stmt = select(ProductVariants.sku).where(ProductVariants.shop_id == shop_id)
            existing_skus.update((await self.session.execute(var_skus_stmt)).scalars().all())

            existing_names_stmt = select(Products.name).where(Products.shop_id == shop_id)
            existing_names_list = list((await self.session.execute(existing_names_stmt)).scalars().all())
            existing_names_set = {n.strip().lower() for n in existing_names_list if n}
            seen_batch_names = set()

            # 3. Pre-fetch UI ID baseline in 1 query
            ui_stmt = select(Products.ui_id).where(
                Products.shop_id == shop_id,
                Products.ui_id.like("PRD-%")
            ).order_by(Products.ui_id.desc()).limit(1)
            last_ui = (await self.session.execute(ui_stmt)).scalars().first()
            current_ui_num = 0
            if last_ui and "-" in last_ui:
                try:
                    current_ui_num = int(last_ui.split("-")[-1])
                except Exception:
                    current_ui_num = 0
            if current_ui_num == 0:
                cnt_stmt = select(func.count(Products.id)).where(Products.shop_id == shop_id)
                current_ui_num = (await self.session.execute(cnt_stmt)).scalar() or 0

            # 4. Pre-fetch category names in memory
            distinct_cat_ids = {item.category_id for item in data if item.category_id}
            cat_name_map = {}
            for cid in distinct_cat_ids:
                try:
                    cdata = await get_shop_category(shop_id, cid)
                    if cdata and isinstance(cdata, dict):
                        cat_name_map[cid] = cdata.get("name", "GEN")
                except Exception:
                    cat_name_map[cid] = "GEN"

            # 5. Build models in memory
            products_to_add = []
            variants_to_add = []
            pricing_to_add = []
            storage_location_to_add = []
            rop_to_add = []
            stocks_to_add = []
            stock_movement_payloads = []
            all_product_ids = []

            for item in data:
                try:
                    raw_name = (item.name or "").strip()
                    if not raw_name:
                        raise ValueError("Product name is required.")

                    lower_name = raw_name.lower()
                    if lower_name in existing_names_set:
                        raise ValueError(f"Product '{raw_name}' already exists in this shop.")

                    similar = find_similar_name(raw_name, existing_names_list)
                    if similar:
                        raise ValueError(f"Product '{raw_name}' already exists in this shop (matches existing '{similar}').")

                    if lower_name in seen_batch_names:
                        raise ValueError(f"Duplicate product name '{raw_name}' found in the import file.")

                    seen_batch_names.add(lower_name)
                    existing_names_set.add(lower_name)
                    existing_names_list.append(raw_name)

                    product_id = generate_uuid()
                    current_ui_num += 1
                    ui_id = f"PRD-{current_ui_num:05d}"

                    # Barcode resolution
                    if item.barcode and item.barcode not in existing_barcodes:
                        product_barcode = item.barcode
                        existing_barcodes.add(product_barcode)
                    else:
                        while True:
                            current_bc_num += 1
                            cand_bc = f"BAR{current_bc_num:06d}"
                            if cand_bc not in existing_barcodes:
                                product_barcode = cand_bc
                                existing_barcodes.add(product_barcode)
                                break

                    # SKU resolution
                    if item.sku and item.sku not in existing_skus:
                        product_sku = item.sku
                        existing_skus.add(product_sku)
                    else:
                        cat_name = cat_name_map.get(item.category_id, "GEN")
                        cat_clean = re.sub(r'[^A-Z]', '', cat_name.upper())
                        cat_code = (cat_clean[:3] if len(cat_clean) >= 3 else (cat_clean + "XXX")[:3])
                        name_words = [w for w in item.name.split() if w]
                        main_word = name_words[0] if name_words else "PROD"
                        name_clean = re.sub(r'[^A-Z]', '', main_word.upper())
                        name_code = (name_clean[:4] if len(name_clean) >= 3 else (name_clean + "XXX")[:3])
                        base_sku = f"{cat_code}-{name_code}"
                        counter = 1
                        while f"{base_sku}-{counter:04d}" in existing_skus:
                            counter += 1
                        product_sku = f"{base_sku}-{counter:04d}"
                        existing_skus.add(product_sku)

                    # Custom fields
                    cf_data = item.custom_fields or {}
                    if item.mrp is not None:
                        cf_data["mrp"] = item.mrp
                    if item.discount_percent is not None:
                        cf_data["discount_percent"] = item.discount_percent
                    if getattr(item, "discount_type", None) is not None:
                        cf_data["discount_type"] = item.discount_type
                    if getattr(item, "discount_amount", None) is not None:
                        cf_data["discount_amount"] = item.discount_amount
                    if item.offer_valid_until is not None:
                        cf_data["offer_valid_until"] = str(item.offer_valid_until) if item.offer_valid_until else None

                    for k in ["buy_price_tax_inclusive", "cost_price_tax_inclusive", "cost_tax_type", "pricing_tax_type"]:
                        val = getattr(item, k, None)
                        if val is not None:
                            cf_data[k] = val
                        elif isinstance(item.custom_fields, dict) and item.custom_fields.get(k) is not None:
                            cf_data[k] = item.custom_fields[k]
                        elif k in ["buy_price_tax_inclusive", "cost_price_tax_inclusive"]:
                            cf_data.setdefault(k, True)
                        elif k in ["cost_tax_type", "pricing_tax_type"]:
                            cf_data.setdefault(k, "inclusive")

                    # Check opening stock
                    raw_serials = getattr(item, 'serial_numbers', None) or getattr(item, 'serialno_infos', None) or (item.custom_fields.get("serial_numbers") if isinstance(item.custom_fields, dict) else None) or (item.custom_fields.get("serialno_infos") if isinstance(item.custom_fields, dict) else None) or []
                    if isinstance(raw_serials, (str, int, dict)):
                        raw_serials = [raw_serials]
                    serialno_infos = [{'name': str(s).strip()} if isinstance(s, (str, int)) else s for s in raw_serials]

                    stock_val = getattr(item, 'stocks', None)
                    if (stock_val is None or float(stock_val) == 0) and isinstance(item.custom_fields, dict):
                        cf_stock = item.custom_fields.get("opening_stock")
                        if cf_stock is not None and float(cf_stock) > 0:
                            stock_val = cf_stock
                    if (stock_val is None or float(stock_val) == 0) and serialno_infos:
                        stock_val = len(serialno_infos)

                    try:
                        stock_qty = float(stock_val) if (stock_val is not None and str(stock_val).strip() != "") else 0.0
                    except (ValueError, TypeError):
                        stock_qty = 0.0

                    have_tracking = item.have_tracking if getattr(item, 'have_tracking', None) is not None else True
                    if not have_tracking:
                        stock_qty = 0.0
                        has_stock = False
                        default_active = True
                    else:
                        has_stock = (stock_qty > 0)

                    if getattr(item, "is_initial_stock", False):
                        is_active = True
                        if isinstance(cf_data, dict):
                            cf_data["is_active"] = True
                    else:
                        is_active = item.is_active if getattr(item, 'is_active', None) is not None else (True if has_stock else False)

                    prod_dict = {
                        "id": product_id,
                        "ui_id": ui_id,
                        "shop_id": item.shop_id,
                        "barcode": product_barcode,
                        "sku": product_sku,
                        "category_id": item.category_id,
                        "unit_id": item.unit_id,
                        "name": item.name,
                        "brand": item.brand or None,
                        "description": item.description,
                        "type_infos": item.type_infos.model_dump() if hasattr(item.type_infos, 'model_dump') else item.type_infos,
                        "is_active": is_active,
                        "have_tracking": have_tracking,
                        "additional_infos": cf_data,
                        "gst": item.gst or "0%",
                        "image_url": getattr(item, 'image_url', None) or [],
                        "visible_online": getattr(item, 'visible_online', False) or False,
                        "out_of_stock_since": datetime.now(timezone.utc) if (have_tracking and is_active and not has_stock) else None,
                    }
                    products_to_add.append(Products(**prod_dict))

                    # Pricing
                    buy_price = item.buy_price or 0.0
                    sell_price = item.sell_price or 0.0
                    pricing_additional = {}
                    if item.mrp is not None:
                        pricing_additional["mrp"] = item.mrp
                    if item.discount_percent is not None:
                        pricing_additional["discount_percent"] = item.discount_percent
                    if getattr(item, "discount_type", None) is not None:
                        pricing_additional["discount_type"] = item.discount_type
                    if getattr(item, "discount_amount", None) is not None:
                        pricing_additional["discount_amount"] = item.discount_amount
                    if item.offer_valid_until is not None:
                        pricing_additional["offer_valid_until"] = str(item.offer_valid_until) if item.offer_valid_until else None

                    pricing_additional["buy_price_tax_inclusive"] = getattr(item, "buy_price_tax_inclusive", None) if getattr(item, "buy_price_tax_inclusive", None) is not None else (item.custom_fields.get("buy_price_tax_inclusive", True) if isinstance(item.custom_fields, dict) else True)
                    pricing_additional["cost_price_tax_inclusive"] = getattr(item, "cost_price_tax_inclusive", None) if getattr(item, "cost_price_tax_inclusive", None) is not None else (item.custom_fields.get("cost_price_tax_inclusive", True) if isinstance(item.custom_fields, dict) else True)
                    pricing_additional["cost_tax_type"] = getattr(item, "cost_tax_type", None) or (item.custom_fields.get("cost_tax_type", "inclusive") if isinstance(item.custom_fields, dict) else "inclusive")
                    pricing_additional["pricing_tax_type"] = getattr(item, "pricing_tax_type", None) or (item.custom_fields.get("pricing_tax_type", "inclusive") if isinstance(item.custom_fields, dict) else "inclusive")

                    pricing_to_add.append(InventoryPricings(
                        id=generate_uuid(),
                        product_id=product_id,
                        shop_id=item.shop_id,
                        buy_price=buy_price,
                        sell_price=sell_price,
                        online_sell_price=item.online_sell_price or 0.0,
                        additional_infos=pricing_additional or None
                    ))

                    # Storage location
                    if item.storage_location:
                        storage_location_to_add.append(InventoryStoragelocations(
                            id=generate_uuid(),
                            product_id=product_id,
                            shop_id=item.shop_id,
                            name=item.storage_location
                        ))

                    # Reorder point
                    rop_to_add.append(InventoryReorderPoint(
                        id=generate_uuid(),
                        product_id=product_id,
                        shop_id=item.shop_id,
                        reorder_point=item.reorder_point or 1,
                        online_reorder_point=item.online_reorder_point or 0.0
                    ))

                    # Handle opening stocks directly via bulk insert
                    if has_stock:
                        stocks_to_add.append(InventoryStocks(
                            id=generate_uuid(),
                            shop_id=item.shop_id,
                            product_id=product_id,
                            variant_id=None,
                            batch_id=None,
                            physical_stocks=stock_qty,
                            available_stocks=stock_qty,
                            reserved_stocks=0.0
                        ))
                        stock_movement_payloads.append({
                            'shop_id': item.shop_id,
                            'product_id': product_id,
                            'variant_id': None,
                            'batch_infos': None,
                            'serialno_infos': serialno_infos,
                            'stocks': stock_qty,
                            'stocks_before': 0.0,
                            'stocks_after': stock_qty,
                            'storage_location': item.storage_location or None,
                            'reorder_point': item.reorder_point or 1,
                            'online_reorder_point': item.online_reorder_point or 0.0,
                            'name': item.name,
                            'gst': item.gst or "0%",
                            'description': item.description,
                            'buy_price': buy_price,
                            'buy_price_tax_inclusive': True,
                            'cost_price_tax_inclusive': True,
                            'cost_tax_type': 'inclusive',
                            'pricing_tax_type': 'inclusive',
                            'sell_price': sell_price,
                            'online_sell_price': item.online_sell_price or 0.0,
                            'mrp': item.mrp,
                            'type': 'INCREMENT',
                            'entity_name': 'OPENING_STOCK',
                            'entity_id': ui_id,
                            'ui_id': ui_id,
                            'create_stock_mov_adj': True
                        })

                    all_product_ids.append(product_id)
                    results.append({"id": product_id, "ui_id": ui_id, "name": item.name, "sku": product_sku, "barcode": product_barcode})

                except Exception as item_err:
                    err_msg = f"'{item.name}': {str(item_err)}"
                    ic(f"Error processing bulk item '{item.name}': {item_err}")
                    errors.append(err_msg)

            # 6. Database Execution: Bulk add all entities in 1 flush
            if products_to_add:
                self.session.add_all(products_to_add)
            if variants_to_add:
                self.session.add_all(variants_to_add)
            if pricing_to_add:
                self.session.add_all(pricing_to_add)
            if storage_location_to_add:
                self.session.add_all(storage_location_to_add)
            if rop_to_add:
                self.session.add_all(rop_to_add)
            if stocks_to_add:
                self.session.add_all(stocks_to_add)

            await self.session.flush()

            # 7. For products with stock, emit stock movements via emit_stock_mov_adj in ONE single batch call
            if stock_movement_payloads:
                try:
                    await emit_stock_mov_adj(session=self.session, data=stock_movement_payloads)
                except Exception as stock_err:
                    ic(f"Error emitting stock movements in bulk: {stock_err}")

            # 8. Sync ALL products in the batch to the Read DB in ONE single call to ProdInvReadDbRepo.add_updatereaddb
            if all_product_ids:
                try:
                    await ProdInvReadDbRepo.add_updatereaddb(
                        shop_id=shop_id,
                        product_ids=all_product_ids,
                        session=self.session
                    )
                except Exception as read_err:
                    ic(f"Error syncing products to Read DB: {read_err}")
                except Exception as read_err:
                    ic(f"Error syncing zero-stock products to Read DB: {read_err}")

            # 9. Emit Exactly ONE Batch Summary Activity Log
            try:
                from messaging.main import RabbitMQMessagingConfig
                rabbitmq_msg_obj = RabbitMQMessagingConfig()
                await rabbitmq_msg_obj.publish_event(
                    routing_key="activity_logs.routing.key",
                    exchange_name="activity_logs.exchange",
                    payload={
                        "shop_id": shop_id,
                        **get_activity_log_user_info(),
                        "service": "Inventory",
                        "action": "CREATED",
                        "entity_type": "PRODUCTS",
                        "entity_id": "BULK_IMPORT",
                        "entity_name": f"{len(results)} Products",
                        "description": f"Bulk imported {len(results)} products",
                        "changes": []
                    },
                    headers={}
                )
            except Exception as act_err:
                ic(f"Bulk activity log error: {act_err}")

            return results, errors

        except Exception as e:
            ic(f"Critical error in create_bulk_prodinv_items: {e}")
            raise e
    async def update(self, data: UpdateProdInvSchema, executing_user_id: Optional[str] = None):
        try:
            product_repo_obj = ProductRepo(session=self.session)
            prod_get_res = await product_repo_obj.get_products_by_id(data=GetProductsById(shop_id=data.shop_id, id=data.id))
            if not prod_get_res:
                ic("The given product doesn't exist")
                return False
                
            if isinstance(prod_get_res, list):
                prod_get_res = prod_get_res[0] if prod_get_res else {}

            update_fields = {}
            sent_fields = data.model_dump(exclude_unset=True)

            if sent_fields.get("visible_online") is True or data.visible_online is True:
                if not _has_product_image(prod_get_res, data):
                    raise HTTPException(
                        status_code=400,
                        detail="Product must have at least 1 image to be enabled for online store"
                    )
            
            if "images" in sent_fields and sent_fields["images"] is not None and "image_url" not in sent_fields:
                sent_fields["image_url"] = sent_fields["images"]

            if "image_url" in sent_fields and sent_fields["image_url"] is not None:
                img_val = sent_fields["image_url"]
                if isinstance(img_val, str):
                    try:
                        parsed = json.loads(img_val)
                        img_val = parsed if isinstance(parsed, list) else [img_val]
                    except Exception:
                        img_val = [img_val]
                elif not isinstance(img_val, list):
                    img_val = [str(img_val)]
                sent_fields["image_url"] = img_val

            for field in ["name", "description", "category_id", "unit_id", "gst", "sku", "barcode", "brand", "visible_online", "have_tracking", "type_infos", "is_active", "image_url"]:
                if field in sent_fields and sent_fields[field] is not None:
                    if field == "name" and sent_fields["name"]:
                        name_stmt = select(Products.name).where(Products.shop_id == data.shop_id, Products.id != data.id)
                        existing_names = list((await self.session.execute(name_stmt)).scalars().all())
                        clean_name = sent_fields["name"].strip()
                        if clean_name.lower() in {n.strip().lower() for n in existing_names if n}:
                            raise ValueError(f"Product '{clean_name}' already exists in this shop.")
                        similar = find_similar_name(clean_name, existing_names)
                        if similar:
                            raise ValueError(f"A product with a similar name '{similar}' already exists.")
                    if field == "sku":
                        if not await validate_sku_uniqueness(self.session, data.shop_id, sent_fields["sku"], exclude_product_id=data.id):
                            raise ValueError(f"Product SKU '{sent_fields['sku']}' already exists.")
                    if field == "barcode":
                        if not await validate_barcode_uniqueness(self.session, data.shop_id, sent_fields["barcode"], exclude_product_id=data.id):
                            raise ValueError(f"Product Barcode '{sent_fields['barcode']}' already exists.")
                    if field == "type_infos":
                        update_fields[field] = sent_fields[field].model_dump() if hasattr(sent_fields[field], 'model_dump') else sent_fields[field]
                    else:
                        update_fields[field] = sent_fields[field]

            # Process variants logic
            variants_toadd = []
            variants_toupdate = []
            pricing_toupdate = []
            rop_toupdate = []
            stl_toupdate = []
            
            has_variant = prod_get_res.get("type_infos", {}).get("has_variant")
            if has_variant and data.variant_infos:
                from schemas.v1.product_schemas.db_schemas import UpdateProductVariantDbSchema
                existing_variants = prod_get_res.get("variants") or {}

                # Validate that no omitted variant has active stock
                sent_variant_ids = set()
                for v in data.variant_infos:
                    if v.id:
                        sent_variant_ids.add(v.id)
                    elif isinstance(existing_variants, dict):
                        for ev_id, ev_data in existing_variants.items():
                            ev_name = ev_data.get("name") if isinstance(ev_data, dict) else getattr(ev_data, "name", None)
                            ev_barcode = ev_data.get("barcode") if isinstance(ev_data, dict) else getattr(ev_data, "barcode", None)
                            if (ev_name and v.name and ev_name.strip().lower() == v.name.strip().lower()) or (ev_barcode and v.barcode and ev_barcode == v.barcode):
                                sent_variant_ids.add(ev_id)
                                break

                if isinstance(existing_variants, dict):
                    omitted_var_ids = [vid for vid in existing_variants.keys() if vid not in sent_variant_ids]
                    if omitted_var_ids:
                        stmt_stock = select(InventoryStocks).where(
                            InventoryStocks.product_id == data.id,
                            InventoryStocks.shop_id == data.shop_id,
                            InventoryStocks.variant_id.in_(omitted_var_ids),
                            InventoryStocks.available_stocks > 0
                        )
                        stock_res = (await self.session.execute(stmt_stock)).scalars().all()
                        if stock_res:
                            var_names = []
                            for s in stock_res:
                                v_data = existing_variants.get(s.variant_id, {})
                                v_n = v_data.get("name") if isinstance(v_data, dict) else s.variant_id
                                var_names.append(f"'{v_n}' ({s.available_stocks} in stock)")
                            raise ValueError(f"Cannot disable variant: {', '.join(var_names)} has active stock.")
                
                for variant in data.variant_infos:
                    existing_var_id = None
                    if variant.id:
                        existing_var_id = variant.id
                    elif isinstance(existing_variants, dict):
                        for ev_id, ev_data in existing_variants.items():
                            ev_name = ev_data.get("name") if isinstance(ev_data, dict) else getattr(ev_data, "name", None)
                            ev_barcode = ev_data.get("barcode") if isinstance(ev_data, dict) else getattr(ev_data, "barcode", None)
                            if ev_name and variant.name and ev_name.strip().lower() == variant.name.strip().lower():
                                existing_var_id = ev_id
                                break
                            if ev_barcode and variant.barcode and ev_barcode == variant.barcode:
                                existing_var_id = ev_id
                                break

                    if existing_var_id:
                        var_id = existing_var_id
                        if variant.barcode:
                            if not await validate_barcode_uniqueness(self.session, data.shop_id, variant.barcode, exclude_product_id=data.id, exclude_variant_id=var_id):
                                raise ValueError(f"Product Barcode '{variant.barcode}' already exists.")
                        variants_toupdate.append(
                            UpdateProductVariantDbSchema(
                                id=var_id,
                                name=variant.name,
                                shop_id=data.shop_id,
                                barcode=variant.barcode
                            )
                        )
                    else:
                        var_id = generate_uuid()
                        
                        # Variant SKU & Barcode Resolution for newly added variant
                        variant_sku = await generate_product_sku(self.session, data.shop_id, data.category_id or prod_get_res.get("category_id"), data.name or prod_get_res.get("name"), variant.name)
                        if variant.barcode:
                            if not await validate_barcode_uniqueness(self.session, data.shop_id, variant.barcode, exclude_product_id=data.id):
                                raise ValueError(f"Product Barcode '{variant.barcode}' already exists.")
                            variant_barcode = variant.barcode
                        else:
                            variant_barcode = await generate_product_barcode(self.session, data.shop_id)

                        variants_toadd.append(
                            ProductVariants(
                                id=var_id,
                                sku=variant_sku,
                                barcode=variant_barcode,
                                product_id=data.id,
                                shop_id=data.shop_id,
                                name=variant.name
                            )
                        )
                        
                    if variant.buy_price is not None or variant.sell_price is not None or variant.online_sell_price is not None or variant.mrp is not None or data.mrp is not None:
                        var_pricing_add = {}
                        if variant.mrp is not None:
                            var_pricing_add["mrp"] = variant.mrp
                        elif data.mrp is not None:
                            var_pricing_add["mrp"] = data.mrp
                        if variant.discount_percent is not None:
                            var_pricing_add["discount_percent"] = variant.discount_percent
                        elif data.discount_percent is not None:
                            var_pricing_add["discount_percent"] = data.discount_percent

                        if getattr(variant, "discount_type", None) is not None:
                            var_pricing_add["discount_type"] = variant.discount_type
                        elif getattr(data, "discount_type", None) is not None:
                            var_pricing_add["discount_type"] = data.discount_type

                        if getattr(variant, "discount_amount", None) is not None:
                            var_pricing_add["discount_amount"] = variant.discount_amount
                        elif getattr(data, "discount_amount", None) is not None:
                            var_pricing_add["discount_amount"] = data.discount_amount
                        if variant.offer_valid_until is not None:
                            var_pricing_add["offer_valid_until"] = str(variant.offer_valid_until) if variant.offer_valid_until else None
                        elif data.offer_valid_until is not None:
                            var_pricing_add["offer_valid_until"] = str(data.offer_valid_until) if data.offer_valid_until else None

                        # Tax Inclusive Settings
                        if getattr(variant, "buy_price_tax_inclusive", None) is not None:
                            var_pricing_add["buy_price_tax_inclusive"] = variant.buy_price_tax_inclusive
                        elif getattr(data, "buy_price_tax_inclusive", None) is not None:
                            var_pricing_add["buy_price_tax_inclusive"] = data.buy_price_tax_inclusive
                        elif isinstance(data.custom_fields, dict) and data.custom_fields.get("buy_price_tax_inclusive") is not None:
                            var_pricing_add["buy_price_tax_inclusive"] = data.custom_fields["buy_price_tax_inclusive"]
                        else:
                            var_pricing_add["buy_price_tax_inclusive"] = True

                        if getattr(variant, "cost_price_tax_inclusive", None) is not None:
                            var_pricing_add["cost_price_tax_inclusive"] = variant.cost_price_tax_inclusive
                        elif getattr(data, "cost_price_tax_inclusive", None) is not None:
                            var_pricing_add["cost_price_tax_inclusive"] = data.cost_price_tax_inclusive
                        elif isinstance(data.custom_fields, dict) and data.custom_fields.get("cost_price_tax_inclusive") is not None:
                            var_pricing_add["cost_price_tax_inclusive"] = data.custom_fields["cost_price_tax_inclusive"]
                        else:
                            var_pricing_add["cost_price_tax_inclusive"] = True

                        var_cost_type = getattr(variant, "cost_tax_type", None) or getattr(data, "cost_tax_type", None) or (data.custom_fields.get("cost_tax_type") if isinstance(data.custom_fields, dict) else None) or "inclusive"
                        var_pricing_add["cost_tax_type"] = var_cost_type

                        var_p_type = getattr(variant, "pricing_tax_type", None) or getattr(data, "pricing_tax_type", None) or (data.custom_fields.get("pricing_tax_type") if isinstance(data.custom_fields, dict) else None) or "inclusive"
                        var_pricing_add["pricing_tax_type"] = var_p_type

                        pricing_toupdate.append(UpdateInventoryPricingDbSchema(
                            shop_id=data.shop_id,
                            product_id=data.id,
                            variant_id=var_id,
                            buy_price=variant.buy_price,
                            sell_price=variant.sell_price,
                            online_sell_price=variant.online_sell_price,
                            additional_infos=var_pricing_add or None,
                            mrp=var_pricing_add.get("mrp"),
                            discount_percent=var_pricing_add.get("discount_percent"),
                            discount_type=var_pricing_add.get("discount_type"),
                            discount_amount=var_pricing_add.get("discount_amount"),
                            offer_valid_until=var_pricing_add.get("offer_valid_until"),
                            batch_id=None
                        ))
                    
                    if variant.reorder_point is not None or variant.online_reorder_point is not None:
                        rop_toupdate.append(UpdateInventoryReorderPointDbSchema(
                            shop_id=data.shop_id,
                            product_id=data.id,
                            variant_id=var_id,
                            reorder_point=variant.reorder_point,
                            online_reorder_point=variant.online_reorder_point,
                            batch_id=None
                        ))

                    if variant.storage_location is not None:
                        stl_toupdate.append(UpdateInventoryStorageLocationDbSchema(
                            shop_id=data.shop_id,
                            product_id=data.id,
                            variant_id=var_id,
                            name=variant.storage_location,
                            batch_id=None
                        ))

            # Base product level pricing, ROP, and storage location (for non-variant products or base product fallback)
            base_pricing_add = {}
            if data.mrp is not None:
                base_pricing_add["mrp"] = data.mrp
            if data.discount_percent is not None:
                base_pricing_add["discount_percent"] = data.discount_percent
            if getattr(data, "discount_type", None) is not None:
                base_pricing_add["discount_type"] = data.discount_type
            if getattr(data, "discount_amount", None) is not None:
                base_pricing_add["discount_amount"] = data.discount_amount
            if data.offer_valid_until is not None:
                base_pricing_add["offer_valid_until"] = str(data.offer_valid_until) if data.offer_valid_until else None

            if data.buy_price is not None or data.sell_price is not None or data.online_sell_price is not None or base_pricing_add:
                pricing_toupdate.append(UpdateInventoryPricingDbSchema(
                    shop_id=data.shop_id,
                    product_id=data.id,
                    variant_id=None,
                    batch_id=None,
                    buy_price=data.buy_price,
                    sell_price=data.sell_price,
                    online_sell_price=data.online_sell_price,
                    additional_infos=base_pricing_add or None,
                    mrp=base_pricing_add.get("mrp"),
                    discount_percent=base_pricing_add.get("discount_percent"),
                    discount_type=base_pricing_add.get("discount_type"),
                    discount_amount=base_pricing_add.get("discount_amount"),
                    offer_valid_until=base_pricing_add.get("offer_valid_until")
                ))
            
            if data.reorder_point is not None or data.online_reorder_point is not None:
                rop_toupdate.append(UpdateInventoryReorderPointDbSchema(
                    shop_id=data.shop_id,
                    product_id=data.id,
                    variant_id=None,
                    batch_id=None,
                    reorder_point=data.reorder_point,
                    online_reorder_point=data.online_reorder_point
                ))
            
            if data.storage_location is not None:
                stl_toupdate.append(UpdateInventoryStorageLocationDbSchema(
                    shop_id=data.shop_id,
                    product_id=data.id,
                    variant_id=None,
                    batch_id=None,
                    name=data.storage_location
                ))

            # Rest of the updates and syncing
            existing_cf = prod_get_res.get("additional_infos") or prod_get_res.get("custom_fields") or {}
            if not isinstance(existing_cf, dict):
                existing_cf = {}
            else:
                existing_cf = dict(existing_cf)
            if data.custom_fields and isinstance(data.custom_fields, dict):
                existing_cf.update(data.custom_fields)
            if data.additional_infos and isinstance(data.additional_infos, dict):
                existing_cf.update(data.additional_infos)

            add_details = getattr(data, "additional_details", None)
            if add_details is None and data.additional_infos and isinstance(data.additional_infos, dict):
                add_details = data.additional_infos.get("additional_details")
            if add_details is not None:
                existing_cf["additional_details"] = add_details

            if data.sell_price is not None:
                existing_cf["sell_price"] = data.sell_price
            if data.buy_price is not None:
                existing_cf["buy_price"] = data.buy_price
            if data.online_sell_price is not None:
                existing_cf["online_sell_price"] = data.online_sell_price
            elif prod_get_res.get("online_sell_price") is not None:
                existing_cf["online_sell_price"] = prod_get_res.get("online_sell_price")
            elif prod_get_res.get("pricing_infos", {}).get("online_sell_price") is not None:
                existing_cf["online_sell_price"] = prod_get_res.get("pricing_infos", {}).get("online_sell_price")
            if data.mrp is not None:
                existing_cf["mrp"] = data.mrp
            if data.discount_percent is not None:
                existing_cf["discount_percent"] = data.discount_percent
            if getattr(data, "discount_type", None) is not None:
                existing_cf["discount_type"] = data.discount_type
            if getattr(data, "discount_amount", None) is not None:
                existing_cf["discount_amount"] = data.discount_amount
            if data.offer_valid_until is not None:
                existing_cf["offer_valid_until"] = str(data.offer_valid_until) if data.offer_valid_until else None

            v_types = data.variant_types or (data.custom_fields.get("variant_types") if isinstance(data.custom_fields, dict) else None)
            if v_types:
                existing_cf["variant_types"] = [vt.model_dump() if hasattr(vt, 'model_dump') else vt for vt in v_types]

            ret_pol = getattr(data, "return_policy", None) or (data.custom_fields.get("return_policy") if isinstance(data.custom_fields, dict) else None)
            if ret_pol is not None:
                existing_cf["return_policy"] = ret_pol
                existing_cf.pop("refund_policy", None)
            elif prod_get_res.get("additional_infos", {}).get("return_policy"):
                existing_cf["return_policy"] = prod_get_res.get("additional_infos", {}).get("return_policy")

            if v_types or (data.custom_fields and isinstance(data.custom_fields, dict)) or (data.additional_infos and isinstance(data.additional_infos, dict)) or getattr(data, "additional_details", None) is not None or ret_pol is not None or data.mrp is not None or data.discount_percent is not None or getattr(data, "discount_type", None) is not None or getattr(data, "discount_amount", None) is not None or data.offer_valid_until is not None or data.sell_price is not None or data.buy_price is not None:
                update_fields["additional_infos"] = existing_cf

            if "is_active" in update_fields:
                if update_fields["is_active"] is True:
                    # Manual reactivation starts a fresh 90-day grace window if tracked & out of stock
                    avail_stmt = select(func.coalesce(func.sum(InventoryStocks.available_stocks), 0.0)).where(
                        InventoryStocks.product_id == data.id
                    )
                    total_avail = float((await self.session.execute(avail_stmt)).scalar() or 0.0)
                    eff_tracking = update_fields.get("have_tracking", prod_get_res.get("have_tracking", True))
                    update_fields["auto_inactivated_at"] = None
                    update_fields["inactivated_reason"] = None
                    update_fields["out_of_stock_since"] = (
                        datetime.now(timezone.utc) if (eff_tracking and total_avail <= 0) else None
                    )
                else:
                    update_fields["out_of_stock_since"] = None
                    update_fields["auto_inactivated_at"] = None
                    update_fields["inactivated_reason"] = "MANUAL"

            if update_fields:
                product_toadd = UpdateProductDbSchema(
                    id=data.id,
                    **update_fields
                )
                product_add_res = await product_repo_obj.update_bulk_product(data=[product_toadd])
                if not product_add_res:
                    return False
                    
            if variants_toadd:
                await product_repo_obj.create_bulk_variant(data=variants_toadd)
            if variants_toupdate:
                await product_repo_obj.update_bulk_variant(data=variants_toupdate)
                
            from infras.primary_db.repos.inventory_repo import InventoryRepo
            inventory_repo_obj = InventoryRepo(session=self.session)

            if pricing_toupdate:
                await inventory_repo_obj.update_bulk_pricing(data=pricing_toupdate)
            if rop_toupdate:
                await inventory_repo_obj.update_bulk_reorder_point(data=rop_toupdate)
            if stl_toupdate:
                await inventory_repo_obj.update_bulk_storage_location(data=stl_toupdate)

            if data.custom_fields and (data.custom_fields.get("values") or data.custom_fields.get("value_infos")):
                cust_field_obj = CustomFieldsService(session=self.session)
                vals_to_upsert = data.custom_fields.get("values") or data.custom_fields.get("value_infos")
                await cust_field_obj.bulk_upsert_values(
                    data=BulkCreateCustomFieldValuesSchema(
                        shop_id=data.shop_id,
                        product_id=data.id,
                        values=vals_to_upsert
                    )
                )

            # Sync to Read DB Pipeline
            await self.session.flush()
            self.session.expire_all()
            try:
                read_db_res = await ProdInvReadDbRepo.add_updatereaddb(
                    shop_id=data.shop_id,
                    product_ids=[data.id],
                    session=self.session
                )
                ic(read_db_res)
            except Exception as e:
                ic(f"Error syncing to read DB on update: {e}")


            try:
                prod_name = update_fields.get("name") or prod_get_res.get("name") or "Product"
                from messaging.main import RabbitMQMessagingConfig
                rabbitmq_msg_obj = RabbitMQMessagingConfig()
                
                def _is_empty_or_none(val):
                    if val is None: return True
                    if isinstance(val, (dict, list, set, str, tuple)) and len(val) == 0: return True
                    return str(val).strip() in ("None", "{}", "[]", "", "null", "NoneType")

                def _get_product_prev_val(res, k):
                    if not isinstance(res, dict):
                        return None
                    if k in res and res[k] is not None:
                        return res[k]
                    p_info = res.get("pricing_infos") or {}
                    if isinstance(p_info, dict) and k in p_info and p_info[k] is not None:
                        return p_info[k]
                    rop_info = res.get("reorder_point_infos") or {}
                    if isinstance(rop_info, dict) and k in rop_info and rop_info[k] is not None:
                        return rop_info[k]
                    stl_info = res.get("storage_location_infos") or {}
                    if isinstance(stl_info, dict):
                        if k in stl_info and stl_info[k] is not None:
                            return stl_info[k]
                        if k == "storage_location" and stl_info.get("storage_location") is not None:
                            return stl_info.get("storage_location")
                    add_info = res.get("additional_infos") or {}
                    if isinstance(add_info, dict) and k in add_info and add_info[k] is not None:
                        return add_info[k]
                    return None

                def _are_values_equal(v1, v2):
                    if _is_empty_or_none(v1) and _is_empty_or_none(v2):
                        return True
                    if v1 == v2:
                        return True
                    str1 = str(v1).strip().lower()
                    str2 = str(v2).strip().lower()
                    bool_map = {"true": True, "yes": True, "1": True, "false": False, "no": False, "0": False}
                    if str1 in bool_map and str2 in bool_map:
                        return bool_map[str1] == bool_map[str2]
                    try:
                        if v1 is not None and v2 is not None and not isinstance(v1, bool) and not isinstance(v2, bool):
                            if float(v1) == float(v2):
                                return True
                    except (ValueError, TypeError):
                        pass
                    if isinstance(v1, (int, float)) and isinstance(v2, (int, float)):
                        return abs(float(v1) - float(v2)) < 0.0001
                    if isinstance(v1, str) and isinstance(v2, str):
                        return str1 == str2
                    if isinstance(v1, dict) and isinstance(v2, dict):
                        c1 = {k: v for k, v in v1.items() if not _is_empty_or_none(v)}
                        c2 = {k: v for k, v in v2.items() if not _is_empty_or_none(v)}
                        if set(c1.keys()) != set(c2.keys()):
                            return False
                        return all(_are_values_equal(c1[k], c2[k]) for k in c1)
                    if isinstance(v1, list) and isinstance(v2, list):
                        if len(v1) != len(v2):
                            return False
                        return all(_are_values_equal(a, b) for a, b in zip(v1, v2))
                    return str1 == str2

                dumped_updates = data.model_dump(exclude_unset=True, exclude_none=True)
                changes = []
                system_cf_keys = {
                    "mrp", "discount_percent", "offer_valid_until", "buy_price", "sell_price",
                    "online_sell_price", "reorder_point", "online_reorder_point", "storage_location",
                    "return_policy", "refund_policy", "variant_types", "variant_type_name", "brand",
                    "name", "description", "category_id", "unit_id", "barcode", "sku", "is_active",
                    "opening_stock", "images", "supplier", "hsn", "low_stock_alert",
                    "variant_attribute_map", "serial_numbers", "batch_info", "values", "gst",
                    "have_tracking", "type_infos", "visible_online", "stocks", "cost_to_make",
                    "discount_amount", "discount_type"
                }

                # Load defined custom fields for name resolution
                id_to_name = {}
                name_to_label = {}
                try:
                    from infras.primary_db.repos.customfield_repo import CustomFieldsRepo
                    from schemas.v1.db_schemas.customfield_schema import GetFieldByShopIdSchema
                    defined_fields = await CustomFieldsRepo(session=self.session).get_fields_by_shop_id(
                        data=GetFieldByShopIdSchema(shop_id=data.shop_id)
                    )
                    for f in (defined_fields or []):
                        if isinstance(f, dict):
                            f_id = f.get("id")
                            f_lbl = f.get("label_name") or f.get("field_name")
                            f_name = f.get("field_name")
                            if f_id and f_lbl:
                                id_to_name[str(f_id)] = str(f_lbl)
                            if f_name and f_lbl:
                                name_to_label[str(f_name)] = str(f_lbl)
                except Exception as cf_err:
                    ic(f"Error fetching defined custom fields for product: {cf_err}")

                def _normalize_custom_fields(cf_dict):
                    norm = {}
                    if not isinstance(cf_dict, dict):
                        return norm
                    for k, v in cf_dict.items():
                        k_str = str(k).strip()
                        k_lower = k_str.lower().replace(" ", "_")
                        if k_lower in system_cf_keys or str(k).strip().lower() in system_cf_keys:
                            continue
                        label = id_to_name.get(k_str) or name_to_label.get(k_str) or k_str
                        if isinstance(v, bool):
                            val = "Yes" if v else "No"
                        elif str(v).lower() in ("true", "false"):
                            val = "Yes" if str(v).lower() == "true" else "No"
                        else:
                            val = v
                        norm[label] = val
                    return norm

                for key, new_val in dumped_updates.items():
                    if key in ["id", "shop_id", "user_id", "cur_user_id"]:
                        continue

                    if key in ["custom_fields", "additional_infos"]:
                        prev_dict = _get_product_prev_val(prod_get_res, key) or {}
                        norm_prev = _normalize_custom_fields(prev_dict)
                        norm_new = _normalize_custom_fields(new_val)
                        all_cf_keys = set(norm_prev.keys()) | set(norm_new.keys())
                        for cf_label in all_cf_keys:
                            cf_prev = norm_prev.get(cf_label)
                            cf_new = norm_new.get(cf_label)
                            if not _are_values_equal(cf_prev, cf_new):
                                changes.append({
                                    "field": cf_label,
                                    "before": str(cf_prev) if not _is_empty_or_none(cf_prev) else "None",
                                    "after": str(cf_new) if not _is_empty_or_none(cf_new) else "None"
                                })
                        continue

                    if key == "unit_id":
                        prev_val = _get_product_prev_val(prod_get_res, key)
                        if _are_values_equal(prev_val, new_val):
                            continue
                        from integrations.utility_service import get_shop_unit
                        prev_u = await get_shop_unit(data.shop_id, prev_val) if prev_val else {}
                        new_u = await get_shop_unit(data.shop_id, new_val) if new_val else {}
                        def _format_unit(u_data, fallback):
                            if not u_data: return str(fallback) if fallback else "None"
                            name = u_data.get("name") or u_data.get("value")
                            short = u_data.get("short_name")
                            if name and short and name.lower() != short.lower():
                                return f"{name} ({short})"
                            return name or short or str(fallback)
                        prev_label = _format_unit(prev_u, prev_val)
                        new_label = _format_unit(new_u, new_val)
                        changes.append({
                            "field": "unit",
                            "before": str(prev_label) if prev_label is not None else "None",
                            "after": str(new_label) if new_label is not None else "None"
                        })
                        continue

                    if key == "category_id":
                        prev_val = _get_product_prev_val(prod_get_res, key)
                        if _are_values_equal(prev_val, new_val):
                            continue
                        from integrations.utility_service import get_shop_category
                        prev_c = await get_shop_category(data.shop_id, prev_val) if prev_val else {}
                        new_c = await get_shop_category(data.shop_id, new_val) if new_val else {}
                        prev_label = prev_c.get("name") or str(prev_val) if prev_val else "None"
                        new_label = new_c.get("name") or str(new_val) if new_val else "None"
                        changes.append({
                            "field": "category",
                            "before": str(prev_label) if prev_label is not None else "None",
                            "after": str(new_label) if new_label is not None else "None"
                        })
                        continue

                    prev_val = _get_product_prev_val(prod_get_res, key)
                    if _are_values_equal(prev_val, new_val):
                        continue
                    field_name = key[:-3] if key.endswith("_id") else key
                    changes.append({
                        "field": field_name,
                        "before": str(prev_val) if prev_val is not None else "None",
                        "after": str(new_val) if new_val is not None else "None"
                    })

                effective_ui_id = prod_get_res.get("ui_id") or getattr(data, "ui_id", None) or str(data.id)
                if changes:
                    fields_list = ", ".join(c["field"].replace("_", " ") for c in changes)
                    desc = f"Updated {fields_list}"
                else:
                    desc = f"Updated Product {prod_name} ({effective_ui_id})"

                await rabbitmq_msg_obj.publish_event(
                    routing_key="activity_logs.routing.key",
                    exchange_name="activity_logs.exchange",
                    payload={
                        "shop_id": data.shop_id,
                        **get_activity_log_user_info(),
                        "service": "Inventory",
                        "action": "UPDATED",
                        "entity_type": "PRODUCTS",
                        "entity_id": str(effective_ui_id),
                        "entity_name": str(prod_name),
                        "description": desc,
                        "changes": changes
                    },
                    headers={}
                )
            except Exception as e:
                ic(f"Failed to publish activity log: {e}")

            # Emit Success Notification
            try:
                from helpers.emit_notification import emit_notification
                prod_name = update_fields.get("name") or prod_get_res.get("name") or "Product"
                asyncio.create_task(emit_notification(
                    title="Product Updated",
                    message=f"Product '{prod_name}' has been successfully updated.",
                    user_id=executing_user_id or data.shop_id,
                ))
            except Exception as notification_error:
                ic(f"Notification error: {notification_error}")
            try:
                from messaging.main import RabbitMQMessagingConfig
                rabbitmq_msg_obj = RabbitMQMessagingConfig()
                analytics_payload = {
                    "shop_id": data.shop_id,
                    "entity_name": "PRODUCT",
                    "entity_id": str(data.id),
                    "action": "UPDATE"
                }
                await rabbitmq_msg_obj.publish_event(
                    routing_key="analytics.service.routing.key",
                    exchange_name="analytics.service.exchange",
                    payload=analytics_payload,
                    headers={
                        "entity_name": "prodinv_event",
                        "service_name": "ANALYTICS",
                        "saga_id": "none",
                        "reply_key": "none",
                        "reply_exchange": "none",
                        "reply_entity_name": "none",
                        "body": analytics_payload
                    }
                )
            except Exception as analytics_err:
                ic(f"Failed to publish analytics event on product update: {analytics_err}")

            return True

        except Exception as e:
            # Emit Error Notification
            try:
                from helpers.emit_notification import emit_notification
                asyncio.create_task(emit_notification(
                    title="Product Update Failed",
                    message=f"Failed to update product '{data.id}': {str(e)}",
                    type="error",
                    user_id=executing_user_id or data.shop_id
                ))
            except Exception as notification_error:
                ic(f"Notification error: {notification_error}")
            raise e
        

    async def create_bulk_batch(self,data:List[CreateProductBatchSchema]):
        batch_toadd=[]
        for batch in data:
            batch_id:str=generate_uuid()
            batch_toadd.append(
                CreateProductBatchDbSchema(
                    id=batch_id,
                    **batch.model_dump(mode="json")
                )
            )
        res=await ProductRepo(session=self.session).create_bulk_batch(data=batch_toadd)
        ic(res)
        return res
    

    async def create_bulk_serialno(self,data:List[CreateProductSerialnoSchema]):
        serialno_toadd=[]
        for serialno in data:
            serialno_id:str=generate_uuid()
            serialno_toadd.append(
                CreateProductSerialnoDbSchema(
                    id=serialno_id,
                    **serialno.model_dump(mode="json")
                )
            )
        res=await ProductRepo(session=self.session).create_bulk_selialno(data=serialno_toadd)
        ic(res)
        return res
    

    async def delete(self,data:DeleteProdInvSchema, executing_user_id: Optional[str] = None):
        # 1. Check if product exists
        prod_get = await ProductRepo(session=self.session).get_products_by_id(GetProductsById(shop_id=data.shop_id, id=data.id))
        if not prod_get:
            ic("Product not found")
            return False

        # 2. Check stock: product can only be deleted if total stock is 0
        stock_stmt = select(
            func.coalesce(func.sum(InventoryStocks.physical_stocks), 0.0).label("total_physical"),
            func.coalesce(func.sum(InventoryStocks.available_stocks), 0.0).label("total_available"),
            func.coalesce(func.sum(InventoryStocks.reserved_stocks), 0.0).label("total_reserved")
        ).where(
            InventoryStocks.product_id == data.id,
            InventoryStocks.shop_id == data.shop_id
        )
        stock_res = (await self.session.execute(stock_stmt)).one_or_none()
        if stock_res:
            total_physical = float(stock_res.total_physical or 0.0)
            total_available = float(stock_res.total_available or 0.0)
            total_reserved = float(stock_res.total_reserved or 0.0)
            if total_physical > 0 or total_available > 0 or total_reserved > 0:
                raise ValueError(f"Cannot delete product '{prod_get.get('name', data.id)}' because it has existing stock (Physical: {total_physical}, Available: {total_available}, Reserved: {total_reserved}). Stock must be 0 before deletion.")

        # 3. Clean up associated inventory records
        await self.session.execute(delete(InventoryStocks).where(InventoryStocks.product_id == data.id, InventoryStocks.shop_id == data.shop_id))
        await self.session.execute(delete(InventoryPricings).where(InventoryPricings.product_id == data.id, InventoryPricings.shop_id == data.shop_id))
        await self.session.execute(delete(InventoryStoragelocations).where(InventoryStoragelocations.product_id == data.id, InventoryStoragelocations.shop_id == data.shop_id))
        await self.session.execute(delete(InventoryReorderPoint).where(InventoryReorderPoint.product_id == data.id, InventoryReorderPoint.shop_id == data.shop_id))
        
        try:
            from ..models.customfield_model import ProductCustomFieldsValues
            await self.session.execute(delete(ProductCustomFieldsValues).where(ProductCustomFieldsValues.product_id == data.id, ProductCustomFieldsValues.shop_id == data.shop_id))
        except Exception as e:
            ic(f"Error cleaning up custom fields values on product delete: {e}")

        product_del_data=DeleteProductDbSchema(id=data.id,shop_id=data.shop_id)
        res=await ProductRepo(session=self.session).delete_product(data=product_del_data)
        ic(res)

        # repo returns None if product not found
        if not res:
            ic("Product deletion returned None")
            return False

        # --- 4. Delete images from object storage via Utility Service ---
        try:
            image_urls = res.image_url or []
            if image_urls:
                from integrations.utility_service import delete_assets
                ic(f"Deleting {len(image_urls)} image(s) for product {data.id}")
                deleted = await delete_assets(urls=image_urls)
                ic(f"Image deletion result: {deleted}")
            else:
                ic("No images to delete for this product")
        except Exception as e:
            ic(f"Failed to delete product images: {e}")

        # --- 5. Sync deletion to Read DB ---
        try:
            from infras.read_db.repos.inventory_repo import InventoryReadDbRepo
            from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo
            await InventoryReadDbRepo.delete_inventory(inventory_id=data.id, shop_id=data.shop_id)
            await ProdInvReadDbRepo.delete_product(product_id=data.id, shop_id=data.shop_id)
            ic(f"Read DB sync: product {data.id} deleted from read DB")
        except Exception as e:
            ic(f"Error syncing to read DB on delete: {e}")

        # --- 6. Publish activity log ---
        try:
            prod_name = prod_get.get("name") if isinstance(prod_get, dict) else getattr(res, "name", "Product")
            effective_ui_id = prod_get.get("ui_id") if isinstance(prod_get, dict) else getattr(res, "ui_id", str(data.id))
            from messaging.main import RabbitMQMessagingConfig
            rabbitmq_msg_obj = RabbitMQMessagingConfig()
            await rabbitmq_msg_obj.publish_event(
                routing_key="activity_logs.routing.key",
                exchange_name="activity_logs.exchange",
                payload={
                    "shop_id": data.shop_id,
                    **get_activity_log_user_info(),
                    "service": "Inventory",
                    "action": "DELETED",
                    "entity_type": "ProductInventory",
                    "entity_id": str(effective_ui_id),
                    "entity_name": str(prod_name),
                    "description": f"Deleted product {prod_name} ({effective_ui_id})",
                    "changes": [{"field": "id", "before": str(data.id), "after": "DELETED"}]
                },
                headers={}
            )
        except Exception as e:
            ic(f"Failed to publish activity log: {e}")

        # --- 7. Publish analytics delete event ---
        try:
            from messaging.main import RabbitMQMessagingConfig
            rabbitmq_msg_obj = RabbitMQMessagingConfig()
            analytics_payload = {
                "shop_id": data.shop_id,
                "entity_name": "PRODUCT",
                "entity_id": str(data.id),
                "action": "DELETE"
            }
            await rabbitmq_msg_obj.publish_event(
                routing_key="analytics.service.routing.key",
                exchange_name="analytics.service.exchange",
                payload=analytics_payload,
                headers={
                    "entity_name": "prodinv_event",
                    "service_name": "ANALYTICS",
                    "saga_id": "none",
                    "reply_key": "none",
                    "reply_exchange": "none",
                    "reply_entity_name": "none",
                    "body": analytics_payload
                }
            )
        except Exception as e:
            ic(f"Failed to publish analytics delete event: {e}")

        # --- 8. Emit notification ---
        try:
            from helpers.emit_notification import emit_notification
            prod_name = prod_get.get("name") if isinstance(prod_get, dict) else getattr(res, "name", "Product")
            asyncio.create_task(emit_notification(
                title="Product Deleted",
                message=f"Product '{prod_name}' has been successfully deleted.",
                type="info",
                user_id=executing_user_id or data.shop_id
            ))
        except Exception as notification_error:
            ic(f"Notification error: {notification_error}")

        return res

    async def bulk_delete(self, shop_id: str, ids: List[str], executing_user_id: Optional[str] = None):
        from ..models.inventory_model import InventoryReservation
        from ..models.customfield_model import ProductCustomFieldsValues

        deleted_ids = []
        actual_deleted_pg_ids = []
        failed_items = []
        all_image_urls = []

        for pid in ids:
            try:
                prod_stmt = select(Products.id, Products.name, Products.image_url).where(
                    Products.shop_id == shop_id,
                    or_(Products.id == pid, Products.ui_id == pid),
                )
                prod_row = (await self.session.execute(prod_stmt)).mappings().one_or_none()
                if not prod_row:
                    failed_items.append({
                        "id": pid,
                        "name": pid,
                        "reason": "Product not found"
                    })
                    continue

                actual_pid = prod_row["id"]
                prod_name = prod_row.get("name") or pid
                prod_images = prod_row.get("image_url") or []

                # Delete all dependent records in Postgres before deleting the parent Product
                await self.session.execute(delete(InventoryStocks).where(InventoryStocks.product_id == actual_pid, InventoryStocks.shop_id == shop_id))
                await self.session.execute(delete(InventoryPricings).where(InventoryPricings.product_id == actual_pid, InventoryPricings.shop_id == shop_id))
                await self.session.execute(delete(InventoryStoragelocations).where(InventoryStoragelocations.product_id == actual_pid, InventoryStoragelocations.shop_id == shop_id))
                await self.session.execute(delete(InventoryReorderPoint).where(InventoryReorderPoint.product_id == actual_pid, InventoryReorderPoint.shop_id == shop_id))
                await self.session.execute(delete(InventoryReservation).where(InventoryReservation.product_id == actual_pid, InventoryReservation.shop_id == shop_id))
                await self.session.execute(delete(ProductCustomFieldsValues).where(ProductCustomFieldsValues.product_id == actual_pid, ProductCustomFieldsValues.shop_id == shop_id))
                await self.session.execute(delete(ProductSerialNumbers).where(ProductSerialNumbers.product_id == actual_pid, ProductSerialNumbers.shop_id == shop_id))
                await self.session.execute(delete(ProductBatches).where(ProductBatches.product_id == actual_pid, ProductBatches.shop_id == shop_id))
                await self.session.execute(delete(ProductVariants).where(ProductVariants.product_id == actual_pid, ProductVariants.shop_id == shop_id))

                del_res = (
                    await self.session.execute(
                        delete(Products)
                        .where(Products.id == actual_pid, Products.shop_id == shop_id)
                        .returning(Products.id, Products.image_url)
                    )
                ).mappings().one_or_none()

                if not del_res:
                    failed_items.append({
                        "id": pid,
                        "name": prod_name,
                        "reason": "Failed to delete product record"
                    })
                    continue

                img_urls = del_res.get("image_url") or prod_images
                if img_urls:
                    all_image_urls.extend(img_urls)

                actual_deleted_pg_ids.append(actual_pid)
                deleted_ids.append(pid)

            except Exception as e:
                failed_items.append({
                    "id": pid,
                    "name": pid,
                    "reason": str(e)
                })

        try:
            await self.session.commit()
        except Exception as e:
            ic(f"Error committing bulk delete session: {e}")
            raise

        deleted_count = len(deleted_ids)

        if actual_deleted_pg_ids:
            try:
                from infras.read_db.repos.inventory_repo import InventoryReadDbRepo
                from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo
                await InventoryReadDbRepo.delete_inventory_bulk(inventory_ids=actual_deleted_pg_ids, shop_id=shop_id)
                await ProdInvReadDbRepo.delete_product_bulk(product_ids=actual_deleted_pg_ids, shop_id=shop_id)
                ic(f"Bulk Read DB sync: {len(actual_deleted_pg_ids)} products deleted from read DB")
            except Exception as e:
                ic(f"Error syncing bulk delete to read DB: {e}")

        if all_image_urls:
            try:
                from integrations.utility_service import delete_assets
                asyncio.create_task(delete_assets(urls=all_image_urls))
            except Exception as e:
                ic(f"Failed to delete assets in bulk delete: {e}")

        if deleted_count > 0:
            try:
                from messaging.main import RabbitMQMessagingConfig
                rabbitmq_msg_obj = RabbitMQMessagingConfig()
                await rabbitmq_msg_obj.publish_event(
                    routing_key="activity_logs.routing.key",
                    exchange_name="activity_logs.exchange",
                    payload={
                        "shop_id": shop_id,
                        **get_activity_log_user_info(),
                        "service": "Inventory",
                        "action": "DELETED",
                        "entity_type": "PRODUCTS",
                        "entity_id": "BULK_DELETE",
                        "entity_name": f"{deleted_count} Products",
                        "description": f"{deleted_count} Products deleted",
                        "changes": []
                    },
                    headers={}
                )
            except Exception as e:
                ic(f"Failed to publish bulk delete activity log: {e}")

        if deleted_ids or failed_items:
            try:
                from helpers.emit_notification import emit_notification
                if not failed_items:
                    msg = f"Successfully deleted {len(deleted_ids)} product(s)."
                    ntype = "info"
                else:
                    msg = f"Deleted {len(deleted_ids)} product(s). {len(failed_items)} product(s) could not be deleted."
                    ntype = "warning"

                asyncio.create_task(emit_notification(
                    title="Bulk Product Deletion",
                    message=msg,
                    type=ntype,
                    user_id=executing_user_id or shop_id,
                    additional_metadata={
                        "shop_id": shop_id,
                        "audience": "merchant",
                        "target_shop": True,
                        "module": "inventory",
                        "bulk": True,
                    },
                ))
            except Exception as notification_error:
                ic(f"Notification error in bulk delete: {notification_error}")

        return {
            "total": len(ids),
            "deleted_count": deleted_count,
            "failed_count": len(failed_items),
            "deleted_ids": deleted_ids,
            "failed_items": failed_items,
        }

    

    async def create_batch_serialno(self,data:List[CreateProdInvBatchSerialnoSchema]):
        batch_toadd=[]
        serialno_toadd=[]

        batch_res=[]
        serialno_res=[]

        for batch_serial in data:
            batch_id=generate_uuid()
            batch=CreateProductBatchDbSchema(
                id=batch_id,
                shop_id=batch_serial.shop_id,
                variant_id=batch_serial.variant_id,
                product_id=batch_serial.product_id,
                name=batch_serial.batch_infos.name,
                expiration_infos=batch_serial.batch_infos.expiration_infos.model_dump(mode="json"),
            )
            batch_toadd.append(ProductBatches(**batch.model_dump(mode="json")))
            batch_res.append(batch.model_dump(mode="json"))

            for serialno in batch_serial.serial_numbers:
                serialno=CreateProductSerialnoDbSchema(
                    id=generate_uuid(),
                    shop_id=batch_serial.shop_id,
                    variant_id=batch_serial.variant_id,
                    product_id=batch_serial.product_id,
                    batch_id=batch_id,
                    name=serialno,
                    status=ProductSerialnoStatusEnums.AVAILABLE.value
                )
                serialno_toadd.append(ProductSerialNumbers(**serialno.model_dump(mode="json")))
                serialno_res.append(serialno.model_dump(mode="json"))
        
        await ProductRepo(session=self.session).create_bulk_batch(data=batch_toadd)
        await ProductRepo(session=self.session).create_bulk_selialno(data=serialno_toadd)


        return {
            "batches":batch_res,
            "serialnos":serialno_res
        }


    async def create_update_inventory_all(self,data:CreateUpdateInvAll):
        gst_toupdate=[]
        gst_added_prod_id=[]
        stock_toadd=[]
        stock_toupdate=[]

        stl_toadd=[]
        stl_toupdate=[]

        rop_toadd=[]
        rop_toupdate=[]

        pricing_toadd=[]
        pricing_toupdate=[]

        for create_data in data.create:
            if create_data.gst and create_data.gst not in gst_added_prod_id:
                gst_toupdate.append(
                    UpdateProductDbSchema(
                        id=create_data.product_id,
                        shop_id=create_data.shop_id,
                        gst=create_data.gst
                    )
                )
            if create_data.stocks_infos:
                stock_toadd.append(
                    InventoryStocks(
                        id=generate_uuid(),
                        shop_id=create_data.shop_id,
                        product_id=create_data.product_id,
                        variant_id=create_data.variant_id,
                        batch_id=create_data.batch_id,
                        physical_stocks=create_data.stocks_infos.physical_stocks,
                        reserved_stocks=create_data.stocks_infos.reserved_stocks or 0,
                        available_stocks=create_data.stocks_infos.physical_stocks
                    )
                )

            if create_data.pricing_infos:
                pricing_toadd.append(
                    InventoryPricings(
                        id=generate_uuid(),
                        shop_id=create_data.shop_id,
                        product_id=create_data.product_id,
                        variant_id=create_data.variant_id,
                        batch_id=create_data.batch_id,
                        buy_price=create_data.pricing_infos.buy_price,
                        sell_price=create_data.pricing_infos.sell_price,
                        online_sell_price=create_data.pricing_infos.online_sell_price or 0.0

                    )
                )
            
            if create_data.storage_location_infos:
                stl_toadd.append(
                    InventoryStoragelocations(
                        id=generate_uuid(),
                        shop_id=create_data.shop_id,
                        product_id=create_data.product_id,
                        variant_id=create_data.variant_id,
                        batch_id=create_data.batch_id,
                        name=create_data.storage_location_infos.name
                    )
                )

            if create_data.reorder_point_infos:
                rop_toadd.append(
                    InventoryReorderPoint(
                        id=generate_uuid(),
                        shop_id=create_data.shop_id,
                        product_id=create_data.product_id,
                        variant_id=create_data.variant_id,
                        batch_id=create_data.batch_id,
                        reorder_point=create_data.reorder_point_infos.reorder_point,
                        online_reorder_point=create_data.reorder_point_infos.online_reorder_point or 0.0
                    )
                )

        for update_data in data.update:
            if create_data.gst and create_data.gst not in gst_added_prod_id:
                gst_toupdate.append(
                    UpdateProductDbSchema(
                        id=create_data.product_id,
                        shop_id=create_data.shop_id,
                        gst=create_data.gst
                    )
                )
            if update_data.stocks_infos:
                stock_toupdate.append(
                    UpdateInventoryStockDbSchema(
                        id=update_data.stocks_infos.id,
                        shop_id=update_data.shop_id,
                        product_id=update_data.product_id,
                        variant_id=update_data.variant_id,
                        batch_id=update_data.batch_id,
                        type=getattr(update_data.stocks_infos, 'type', 'DIRECT'),
                        physical_stocks=update_data.stocks_infos.physical_stocks,
                        reserved_stocks=update_data.stocks_infos.reserved_stocks or 0,
                    )
                )

            if update_data.pricing_infos:
                pricing_toupdate.append(
                    UpdateInventoryPricingDbSchema(
                        id=update_data.pricing_infos.id,
                        shop_id=update_data.shop_id,
                        product_id=update_data.product_id,
                        variant_id=update_data.variant_id,
                        batch_id=update_data.batch_id,
                        buy_price=update_data.pricing_infos.buy_price,
                        sell_price=update_data.pricing_infos.sell_price,
                        online_sell_price=update_data.pricing_infos.online_sell_price

                    )
                )
            
            if update_data.storage_location_infos:
                stl_toupdate.append(
                    UpdateInventoryStorageLocationDbSchema(
                        id=update_data.storage_location_infos.id,
                        shop_id=update_data.shop_id,
                        product_id=update_data.product_id,
                        variant_id=update_data.variant_id,
                        batch_id=update_data.batch_id,
                        name=update_data.storage_location_infos.name
                    )
                )

            if update_data.reorder_point_infos:
                rop_toupdate.append(
                    UpdateInventoryReorderPointDbSchema(
                        id=update_data.reorder_point_infos.id,
                        shop_id=update_data.shop_id,
                        product_id=update_data.product_id,
                        variant_id=update_data.variant_id,
                        batch_id=update_data.batch_id,
                        reorder_point=update_data.reorder_point_infos.reorder_point,
                        online_reorder_point=update_data.reorder_point_infos.online_reorder_point
                    )
                )

        inv_repo_obj=InventoryRepo(session=self.session)
        prod_repo_obj=ProductRepo(session=self.session)
        await inv_repo_obj.create_bulk_stocks(data=stock_toadd)
        await inv_repo_obj.create_bulk_pricing(data=pricing_toadd)
        await inv_repo_obj.create_bulk_reorder_point(data=rop_toadd)
        await inv_repo_obj.create_bulk_storage_location(data=stl_toadd)

        await inv_repo_obj.update_bulk_stocks(data=stock_toupdate)
        await inv_repo_obj.update_bulk_pricing(data=pricing_toupdate)
        await inv_repo_obj.update_bulk_reorder_point(data=rop_toupdate)
        await inv_repo_obj.update_bulk_storage_location(data=stl_toupdate)

        await prod_repo_obj.update_bulk_product(data=gst_toupdate)

        touched_inv_product_ids = set()
        if data.create:
            for item in data.create:
                if getattr(item, "product_id", None):
                    touched_inv_product_ids.add(item.product_id)
        if data.update:
            for item in data.update:
                if getattr(item, "product_id", None):
                    touched_inv_product_ids.add(item.product_id)
        if touched_inv_product_ids:
            await sync_products_stock_out_state(session=self.session, product_ids=list(touched_inv_product_ids))
        
        shop_id = None
        if data.create:
            shop_id = data.create[0].shop_id
        elif data.update:
            shop_id = data.update[0].shop_id
            
        if shop_id:
            try:
                from messaging.main import RabbitMQMessagingConfig
                rabbitmq_msg_obj = RabbitMQMessagingConfig()
                await rabbitmq_msg_obj.publish_event(
                    routing_key="activity_logs.routing.key",
                    exchange_name="activity_logs.exchange",
                    payload={
                        "shop_id": shop_id,
                        **get_activity_log_user_info(),
                        "service": "Inventory",
                        "action": "UPDATE",
                        "entity_type": "InventoryBulk",
                        "entity_id": "bulk",
                        "description": f"Bulk created/updated inventory items",
                        "changes": [{"field": "bulk_operation", "before": "N/A", "after": "COMPLETED"}]
                    },
                    headers={}
                )
            except Exception as e:
                ic(f"Failed to publish activity log: {e}")
                
            # Sync to Read DB
            try:
                product_ids = set()
                if data.create:
                    for item in data.create: product_ids.add(item.product_id)
                if data.update:
                    for item in data.update: product_ids.add(item.product_id)
                    
                if product_ids:
                    from schemas.v1.product_schemas.request_schemas import GetBulkProductsById
                    bulk_get = await ProductRepo(session=self.session).get_bulk_products_by_id(
                        data=GetBulkProductsById(id=list(product_ids), shop_id=shop_id, include_serialno=True)
                    )
                    from core.utils.read_db_mapper import map_to_inventory_read_model
                    from infras.read_db.repos.inventory_repo import InventoryReadDbRepo
                    from integrations.utility_service import get_shop_category, get_shop_unit
                    
                    # Cache to avoid repetitive HTTP calls for same category/unit
                    category_cache = {}
                    unit_cache = {}

                    for prod_res in bulk_get:
                        prod_dict = prod_res
                        
                        # Fetch Category
                        cat_id = prod_dict.get("category_id")
                        if cat_id:
                            if cat_id not in category_cache:
                                category_cache[cat_id] = await get_shop_category(shop_id=shop_id, category_id=cat_id)
                            if category_cache[cat_id]:
                                prod_dict["category_infos"] = category_cache[cat_id]
                                
                        # Fetch Unit
                        unit_id = prod_dict.get("unit_id")
                        if unit_id:
                            if unit_id not in unit_cache:
                                unit_cache[unit_id] = await get_shop_unit(shop_id=shop_id, unit_id=unit_id)
                            if unit_cache[unit_id]:
                                prod_dict["unit_infos"] = unit_cache[unit_id]

                        read_model = map_to_inventory_read_model(prod_dict)
                        await InventoryReadDbRepo.replace_inventory(read_model)
            except Exception as e:
                ic(f"Error syncing bulk inventory to read DB: {e}")

        return True
        

    async def update_all(self, data: List[UpdateAllProdInvSchema], executing_user_id: Optional[str] = None) -> bool:
        try:
            inv_repo_obj = InventoryRepo(session=self.session)
            prod_repo_obj = ProductRepo(session=self.session)
            
            validated_data: Dict[str, List[Dict[str, Any]]] = {}
            product_serial_numbers: Dict[str, set] = {}
            
            product_tocheck = []
            variant_tocheck = []
            batch_tocheck = []
            serialno_tocheck = []
            
            create_stock_mov_adj = False
            shop_id = None

            # STEP-1: DUP VALIDATION & INCOMING DATA PARSING
            for prod in data:
                product_id = prod.product_id
                create_stock_mov_adj = prod.create_stock_mov_adj
                shop_id = prod.shop_id
                
                # Initialize containers if not present
                if product_id not in validated_data:
                    validated_data[product_id] = []
                if product_id not in product_serial_numbers:
                    product_serial_numbers[product_id] = set()

                # Check for identical product + variant + batch in the payload
                inc_variant_id = prod.variant_id
                inc_batch_id = prod.batch_infos.id if prod.batch_infos else None
                
                existing_entry = None
                for inside_data in validated_data[product_id]:
                    v_variant_id = inside_data.get("variant_id")
                    v_batch_infos = inside_data.get("batch_infos")
                    v_batch_id = v_batch_infos.get("id") if v_batch_infos else None
                    v_type = inside_data.get("type")

                    if v_variant_id == inc_variant_id and v_type == prod.type and is_same_batch(v_batch_infos, prod.batch_infos):
                        existing_entry = inside_data
                        break
                        
                product_variant_key = f"{product_id}_{prod.variant_id}"
                if product_variant_key not in product_serial_numbers:
                    product_serial_numbers[product_variant_key] = set()

                # Validate duplicate serial numbers inside the payload for this product
                if prod.serialno_infos:
                    for sn_info in prod.serialno_infos:
                        if sn_info.name:
                            if sn_info.name in product_serial_numbers[product_variant_key]:
                                ic(f"Duplicate serial number '{sn_info.name}' for the same product variant found.")
                                raise ValueError(f"Duplicate serial number '{sn_info.name}' for the same product variant found.")

                            product_serial_numbers[product_variant_key].add(sn_info.name)
                            if sn_info.id:
                                serialno_tocheck.append(sn_info.id)

                if existing_entry:
                    # Merge stocks and serial numbers
                    existing_entry["stocks"] = float(existing_entry.get("stocks") or 0.0) + float(prod.stocks or 0.0)
                    if prod.serialno_infos:
                        existing_sns = existing_entry.setdefault("serialno_infos", [])
                        for sn in prod.serialno_infos:
                            existing_sns.append(sn.model_dump(mode="json") if hasattr(sn, "model_dump") else sn)
                else:
                    # Append data and track uniquely required database entities
                    validated_data[product_id].append(prod.model_dump(mode="json"))
                
                if product_id and product_id not in product_tocheck:
                    product_tocheck.append(product_id)
                if prod.variant_id and prod.variant_id not in variant_tocheck:
                    variant_tocheck.append(prod.variant_id)
                if prod.batch_infos and prod.batch_infos.id and (prod.batch_infos.id not in batch_tocheck):
                    batch_tocheck.append(prod.batch_infos.id)

            ic(product_tocheck, variant_tocheck, batch_tocheck, serialno_tocheck)

            # STEP-2: DATABASE VERIFICATION
            prod_checked_results = await prod_repo_obj.get_bulk_products_by_id(
                data=GetBulkProductsById(id=product_tocheck, shop_id=shop_id, include_serialno=True)
            )
            prod_checked_results = prod_checked_results or []
            ic(prod_checked_results)
            ic(product_tocheck)

            found_product_ids = {p['id'] for p in prod_checked_results}
            missing_ids = [pid for pid in product_tocheck if pid not in found_product_ids]

            if missing_ids:
                # Check if any missing IDs are variant IDs passed as product_id
                stmt_var = select(ProductVariants.id, ProductVariants.product_id).where(ProductVariants.id.in_(missing_ids))
                var_rows = (await self.session.execute(stmt_var)).all()
                if var_rows:
                    var_to_parent = {r[0]: r[1] for r in var_rows}
                    new_parent_ids = []
                    for v_id, p_id in var_to_parent.items():
                        if v_id in validated_data:
                            items_to_move = validated_data.pop(v_id)
                            for itm in items_to_move:
                                itm['product_id'] = p_id
                                if not itm.get('variant_id'):
                                    itm['variant_id'] = v_id
                            validated_data.setdefault(p_id, []).extend(items_to_move)
                        if v_id in product_tocheck:
                            product_tocheck.remove(v_id)
                        if p_id not in product_tocheck and p_id not in found_product_ids:
                            product_tocheck.append(p_id)
                            new_parent_ids.append(p_id)

                    if new_parent_ids:
                        extra_prods = await prod_repo_obj.get_bulk_products_by_id(
                            data=GetBulkProductsById(id=new_parent_ids, shop_id=shop_id, include_serialno=True)
                        )
                        if extra_prods:
                            prod_checked_results.extend(extra_prods)

            found_product_ids = {p['id'] for p in prod_checked_results}
            still_missing = [pid for pid in product_tocheck if pid not in found_product_ids]

            if len(product_tocheck) != len(prod_checked_results) or still_missing:
                ic("Mismatched product count from DB verification.", still_missing, product_tocheck)
                raise ValueError(f"Mismatched product count from DB verification. Missing IDs: {still_missing}")

            # State tracking arrays for database operations
            batch_toadd = []
            serialno_toadd = []
            serialno_todelete = []
            stock_toadd = []
            stock_toupdate = []
            stl_toadd = []
            stl_toupdate = []
            rop_toadd = []
            rop_toupdate = []
            pricing_toadd = []
            pricing_toupdate = []
            
            validate_seriano_name = []
            stock_mov_adj_data = []
            product_toupdate: List[UpdateProductDbSchema] = []

            # STEP-3: PROCESSING DB ENTITIES AGAINST INCOMING PAYLOADS
            for prod_db in prod_checked_results:
                has_variant = prod_db['type_infos']['has_variant']
                has_batch = prod_db['type_infos']['has_batch']
                has_serialno = prod_db['type_infos']['has_serialno']
                existing_product_id = prod_db['id']
                existing_variants = prod_db.get('variants', {}) or {}
                have_tracking=prod_db['have_tracking']

                validated_items = validated_data.get(existing_product_id)
                if not validated_items:
                    ic("No configuration found for existing product ID.")
                    raise ValueError("No configuration found for existing product ID.")

                if have_tracking==False:
                    ic("This product tracking was not enabled skipping ...")
                    continue
                # Loop through each payload targeting this specific product
                for inc_item in validated_items:
                    inc_shop_id = inc_item['shop_id']
                    inc_serialnos = inc_item.get('serialno_infos') or []
                    inc_batch_infos = inc_item.get('batch_infos') or {}
                    inc_batch_id = (inc_batch_infos.get("id") or inc_batch_infos.get("batch_id")) if isinstance(inc_batch_infos, dict) else (inc_batch_infos if isinstance(inc_batch_infos, str) else None)
                    inc_batch_name = inc_batch_infos.get("name") if isinstance(inc_batch_infos, dict) else (inc_batch_infos if isinstance(inc_batch_infos, str) else None)
                    inc_variant_id = inc_item.get('variant_id')
                    inc_stocks = inc_item.get('stocks') or 0
                    inc_update_type = inc_item['type']
                    inc_sell_price = inc_item.get('sell_price') or 0
                    inc_buy_price = inc_item.get('buy_price') or 0
                    inc_stl = inc_item.get('storage_location')
                    inc_rop = inc_item.get('reorder_point')
                    inc_entity_name = inc_item.get('entity_name')
                    inc_gst = inc_item.get('gst')

                    if not has_batch:
                        inc_batch_infos = None
                        inc_batch_id = None


                    if has_variant and not inc_variant_id:
                        ic("Product requires a variant target but none was provided.")
                        raise ValueError("Product requires a variant target but none was provided.")

                    # Extract fallback reference datasets based on product structure
                    existing_stock_infos = {}
                    existing_pricing_infos = {}
                    existing_stl_info = {}
                    existing_rop_info = {}
                    existing_batch_list = []

                    if has_variant:
                        variant_db_info = existing_variants.get(inc_variant_id)
                        if not variant_db_info:
                            ic("Target variant mismatch for the product.")
                            raise ValueError("Target variant mismatch for the product.")
                        
                        existing_stock_infos = variant_db_info.get('stock_infos') or {}
                        existing_pricing_infos = variant_db_info.get('pricing_infos') or {}
                        existing_stl_info = variant_db_info.get('storage_location_infos') or {}
                        existing_rop_info = variant_db_info.get('reorder_point_infos') or {}
                        existing_batch_list = variant_db_info.get('batch_infos') or []
                    else:
                        existing_stock_infos = prod_db.get('stock_infos') or {}
                        existing_pricing_infos = prod_db.get('pricing_infos') or {}
                        existing_stl_info = prod_db.get('storage_location_infos') or {}
                        existing_rop_info = prod_db.get('reorder_point_infos') or {}
                        existing_batch_list = prod_db.get('batch_infos') or []

                    # Process Batches if required
                    is_batch_exists = False
                    batch_names = [b['name'] for b in existing_batch_list if 'name' in b]

                    if has_batch:
                        if not inc_batch_infos:
                            ic("Product configuration requires batch info details.")
                            raise ValueError("Product configuration requires batch info details.")
                        
                        if not inc_batch_infos.get('id') and (
                            not inc_batch_infos.get('name') or 
                            not inc_batch_infos.get('expiry_date') or 
                            not inc_batch_infos.get('manufacturing_date')
                        ):
                            ic("Batch information schema criteria failed.")
                            raise ValueError("Batch information schema criteria failed.")

                        if inc_batch_infos.get('name') in batch_names and not inc_batch_infos.get('id'):
                            ic("Duplicate batch name detected for this product stack.")
                            raise ValueError("Duplicate batch name detected for this product stack.")

                        # Scan structural batch details if an ID is present
                        if inc_batch_infos.get('id'):
                            for exc_batch in existing_batch_list:
                                if inc_batch_infos['id'] == exc_batch['id']:
                                    is_batch_exists = True
                                    inc_batch_id = exc_batch['id']
                                    inc_item['batch_id'] = inc_batch_id
                                    if 'batch_infos' in inc_item and isinstance(inc_item['batch_infos'], dict):
                                        inc_item['batch_infos']['id'] = inc_batch_id
                                    existing_stock_infos = exc_batch.get('stock_infos') or {}
                                    existing_pricing_infos = exc_batch.get('pricing_infos') or {}
                                    existing_stl_info = exc_batch.get('storage_location_infos') or {}
                                    existing_rop_info = exc_batch.get('reorder_point_infos') or {}
                                    break
                            if not is_batch_exists:
                                ic("Target batch ID not found in database records.")
                                raise ValueError("Target batch ID not found in database records.")
                        else:
                            # Clean assignment tracking for dynamically declared new batches
                            existing_stock_infos = {}
                            existing_pricing_infos = {}
                            existing_stl_info = {}
                            existing_rop_info = {}

                        if not is_batch_exists:
                            inc_batch_id = generate_uuid()
                            if isinstance(inc_batch_infos, dict):
                                inc_batch_infos['id'] = inc_batch_id
                            inc_item['batch_id'] = inc_batch_id
                            if 'batch_infos' in inc_item and isinstance(inc_item['batch_infos'], dict):
                                inc_item['batch_infos']['id'] = inc_batch_id
                            batch_toadd.append(
                                ProductBatches(
                                    id=inc_batch_id,
                                    shop_id=shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    name=inc_batch_infos['name'],
                                    expiration_infos={
                                        "expiry_date": str(inc_batch_infos['expiry_date']),
                                        "manufacturing_date": str(inc_batch_infos['manufacturing_date'])
                                    }
                                )
                            )

                    # Process Serial Numbers validations
                    serialno_names = []
                    if has_serialno:
                        if not inc_serialnos:
                            ic("Serial number configurations absent.")
                            raise ValueError("Serial number configurations absent.")
                        if inc_stocks > 0 and len(inc_serialnos) != inc_stocks:
                            ic("Mismatch between physical inventory counts and serial units allocated.")
                            raise ValueError("Mismatch between physical inventory counts and serial units allocated.")
                        
                        for serialno in inc_serialnos:
                            serialno_names.append(serialno['name'])

                    # Determine Upsert Matrices (Add vs Update)
                    is_stock_exists = bool(existing_stock_infos)
                    is_pricing_exists = bool(existing_pricing_infos)
                    is_stl_exists = bool(existing_stl_info)
                    is_rop_exists = bool(existing_rop_info)

                    # Calculate exact stocks_before and stocks_after
                    old_physical = float(existing_stock_infos.get('physical_stocks', 0)) if is_stock_exists else 0.0
                    stk_count = float(inc_stocks or 0)
                    if inc_item.get("entity_name") == "OPENING_STOCK":
                        inc_item["stocks_before"] = 0.0
                        inc_item["stocks_after"] = stk_count
                    elif not is_stock_exists:
                        inc_item["stocks_before"] = 0.0
                        inc_item["stocks_after"] = stk_count
                    else:
                        if inc_update_type == "INCREMENT":
                            inc_item["stocks_before"] = old_physical
                            inc_item["stocks_after"] = old_physical + stk_count
                        elif inc_update_type == "DECREMENT":
                            inc_item["stocks_before"] = old_physical
                            inc_item["stocks_after"] = max(0.0, old_physical - stk_count)
                        else:
                            inc_item["stocks_before"] = old_physical
                            inc_item["stocks_after"] = stk_count

                    # Stock Append Management
                    if inc_stocks:
                        if is_stock_exists:
                            stock_toupdate.append(
                                UpdateInventoryStockDbSchema(
                                    shop_id=inc_shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id,
                                    type=inc_update_type,
                                    physical_stocks=inc_stocks,
                                    reserved_stocks=0
                                )
                            )
                        else:
                            stock_toadd.append(
                                InventoryStocks(
                                    id=generate_uuid(),
                                    shop_id=inc_shop_id,
                                    physical_stocks=inc_stocks,
                                    reserved_stocks=0,
                                    available_stocks=inc_stocks,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id
                                )
                            )

                    # Financial Pricing Setup
                    if inc_buy_price and inc_sell_price:
                        inc_online_sell_price = inc_item.get('online_sell_price')
                        p_inclusive = inc_item.get('buy_price_tax_inclusive') if inc_item.get('buy_price_tax_inclusive') is not None else True
                        p_cost_inclusive = inc_item.get('cost_price_tax_inclusive') if inc_item.get('cost_price_tax_inclusive') is not None else True
                        p_cost_type = inc_item.get('cost_tax_type') or 'inclusive'
                        p_pricing_type = inc_item.get('pricing_tax_type') or 'inclusive'
                        p_additional = {
                            "buy_price_tax_inclusive": p_inclusive,
                            "cost_price_tax_inclusive": p_cost_inclusive,
                            "cost_tax_type": p_cost_type,
                            "pricing_tax_type": p_pricing_type,
                        }
                        if is_pricing_exists:
                            pricing_toupdate.append(
                                UpdateInventoryPricingDbSchema(
                                    shop_id=inc_shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id,
                                    buy_price=inc_buy_price,
                                    sell_price=inc_sell_price,
                                    online_sell_price=inc_online_sell_price,
                                    buy_price_tax_inclusive=p_inclusive,
                                    cost_price_tax_inclusive=p_cost_inclusive,
                                    cost_tax_type=p_cost_type,
                                    pricing_tax_type=p_pricing_type,
                                    additional_infos=p_additional
                                )
                            )
                        else:
                            pricing_toadd.append(
                                InventoryPricings(
                                    id=generate_uuid(),
                                    shop_id=inc_shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id,
                                    buy_price=inc_buy_price,
                                    sell_price=inc_sell_price,
                                    online_sell_price=inc_online_sell_price if inc_online_sell_price is not None else inc_sell_price,
                                    additional_infos=p_additional
                                )
                            )

                    # Storage Area Configurations
                    if inc_stl:
                        if is_stl_exists:
                            stl_toupdate.append(
                                UpdateInventoryStorageLocationDbSchema(
                                    shop_id=inc_shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id,
                                    name=inc_stl
                                )
                            )
                        else:
                            stl_toadd.append(
                                InventoryStoragelocations(
                                    id=generate_uuid(),
                                    shop_id=inc_shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id,
                                    name=inc_stl
                                )
                            )

                    # Reorder Metric Point Triggers
                    if is_rop_exists:
                        if inc_rop is not None and inc_rop != "":
                            rop_toupdate.append(
                                UpdateInventoryReorderPointDbSchema(
                                    shop_id=inc_shop_id,
                                    product_id=existing_product_id,
                                    variant_id=inc_variant_id,
                                    batch_id=inc_batch_id,
                                    reorder_point=inc_rop,
                                    online_reorder_point=0.0
                                )
                            )
                    else:
                        rop_val = inc_rop if (inc_rop is not None and inc_rop != "") else 1
                        rop_id = generate_uuid()
                        rop_toadd.append(
                            InventoryReorderPoint(
                                id=rop_id,
                                shop_id=inc_shop_id,
                                product_id=existing_product_id,
                                variant_id=inc_variant_id,
                                batch_id=inc_batch_id,
                                reorder_point=rop_val,
                                online_reorder_point=0.0
                            )
                        )
                        existing_rop_info['id'] = rop_id

                    # Serial Handling Lifecycle
                    if inc_serialnos:
                        if inc_update_type == "INCREMENT":
                            for serialno in inc_serialnos:
                                serialno_toadd.append(
                                    ProductSerialNumbers(
                                        id=generate_uuid(),
                                        shop_id=inc_shop_id,
                                        product_id=existing_product_id,
                                        variant_id=inc_variant_id,
                                        batch_id=inc_batch_id,
                                        name=serialno['name'],
                                        status="AVAILABLE"
                                    )
                                )
                            validate_seriano_name.append({
                                'shop_id': inc_shop_id,
                                'product_id': existing_product_id,
                                'variant_id': inc_variant_id,
                                'batch_id': inc_batch_id,
                                'names': serialno_names
                            })
                            
                        elif inc_update_type == "DECREMENT":
                            # Build name->id and id set maps from PostgreSQL data in prod_db
                            def _find_b(b_list, target_id, target_name):
                                for b in (b_list or []):
                                    if not isinstance(b, dict): continue
                                    c_id, c_name = b.get("id"), b.get("name")
                                    if (target_id and (c_id == target_id or c_name == target_id)) or (target_name and (c_name == target_name or c_id == target_name)):
                                        return b
                                return {}

                            db_serialno_infos = []
                            if has_variant and inc_variant_id:
                                variant_data = prod_db.get("variants", {}).get(inc_variant_id) or {}
                                if has_batch and (inc_batch_id or inc_batch_name):
                                    batches_list = variant_data.get("batch_infos") or []
                                    batch_data = _find_b(batches_list, inc_batch_id, inc_batch_name)
                                    db_serialno_infos = batch_data.get("serialno_infos") or []
                                    if not db_serialno_infos:
                                        db_serialno_infos = variant_data.get("serialno_infos") or []
                                        if not db_serialno_infos:
                                            for b in batches_list:
                                                if isinstance(b, dict) and b.get("serialno_infos"):
                                                    db_serialno_infos.extend(b["serialno_infos"])
                                else:
                                    db_serialno_infos = variant_data.get("serialno_infos") or []
                                    if not db_serialno_infos and has_batch:
                                        for b in (variant_data.get("batch_infos") or []):
                                            if isinstance(b, dict) and b.get("serialno_infos"):
                                                db_serialno_infos.extend(b["serialno_infos"])

                            elif has_batch and (inc_batch_id or inc_batch_name):
                                batches_list = prod_db.get("batch_infos") or []
                                batch_data = _find_b(batches_list, inc_batch_id, inc_batch_name)
                                db_serialno_infos = batch_data.get("serialno_infos") or []
                                if not db_serialno_infos:
                                    db_serialno_infos = prod_db.get("serialno_infos") or []
                                    if not db_serialno_infos:
                                        for b in batches_list:
                                            if isinstance(b, dict) and b.get("serialno_infos"):
                                                db_serialno_infos.extend(b["serialno_infos"])
                            else:
                                db_serialno_infos = prod_db.get("serialno_infos") or []

                            # Global fallback if still empty
                            if not db_serialno_infos:
                                if prod_db.get("serialno_infos"):
                                    db_serialno_infos.extend(prod_db["serialno_infos"])
                                for v in (prod_db.get("variants") or {}).values():
                                    if isinstance(v, dict):
                                        if v.get("serialno_infos"):
                                            db_serialno_infos.extend(v["serialno_infos"])
                                        for b in (v.get("batch_infos") or []):
                                            if isinstance(b, dict) and b.get("serialno_infos"):
                                                db_serialno_infos.extend(b["serialno_infos"])
                                for b in (prod_db.get("batch_infos") or []):
                                    if isinstance(b, dict) and b.get("serialno_infos"):
                                        db_serialno_infos.extend(b["serialno_infos"])

                            db_sn_id_by_name = {}
                            db_sn_ids_set = set()
                            for sn in db_serialno_infos:
                                if isinstance(sn, dict):
                                    s_id = sn.get("id") or sn.get("serialno_id")
                                    s_name = sn.get("name") or sn.get("serialno_name") or sn.get("serial_no")
                                    if s_id:
                                        db_sn_ids_set.add(str(s_id))
                                    if s_name and s_id:
                                        db_sn_id_by_name[str(s_name).strip()] = str(s_id)

                            for serialno in inc_serialnos:
                                sn_id = None
                                sn_name = None
                                if isinstance(serialno, dict):
                                    sn_id = serialno.get("id") or serialno.get("serialno_id") or serialno.get("serial_no_id")
                                    sn_name = serialno.get("name") or serialno.get("serialno_name") or serialno.get("serial_no_name") or serialno.get("serial_no") or serialno.get("serialno")
                                elif isinstance(serialno, str):
                                    if len(serialno) > 20 or "-" in serialno:
                                        sn_id = serialno
                                    else:
                                        sn_name = serialno
                                elif hasattr(serialno, "id") or hasattr(serialno, "name"):
                                    sn_id = getattr(serialno, "id", None)
                                    sn_name = getattr(serialno, "name", None)

                                if sn_id:
                                    serialno_todelete.append(str(sn_id).strip())
                                if sn_name:
                                    serialno_todelete.append(str(sn_name).strip())
                                if not sn_id and not sn_name:
                                    ic(f"Serial number '{serialno}' missing id and name, skipping.")



                    stock_mov_adj_data.append({
                        'product_id': existing_product_id,
                        'variant_id': inc_variant_id,
                        'batch_id': inc_batch_id,
                        'serial_numbers': inc_serialnos,
                        'type': inc_update_type,
                        'stocks': inc_stocks,
                        'shop_id': inc_shop_id,
                        'entity_name': inc_entity_name,
                        'entity_id': inc_item.get('entity_id') if isinstance(inc_item, dict) else getattr(inc_item, 'entity_id', None),
                        'ui_id': inc_item.get('ui_id') if isinstance(inc_item, dict) else getattr(inc_item, 'ui_id', None),
                        'purchase_id': inc_item.get('purchase_id') if isinstance(inc_item, dict) else getattr(inc_item, 'purchase_id', None),
                        'order_id': inc_item.get('order_id') if isinstance(inc_item, dict) else getattr(inc_item, 'order_id', None),
                        'added_by': inc_item.get('added_by') if isinstance(inc_item, dict) else getattr(inc_item, 'added_by', None),
                        'user_id': inc_item.get('user_id') if isinstance(inc_item, dict) else getattr(inc_item, 'user_id', None),
                        'user_name': inc_item.get('user_name') if isinstance(inc_item, dict) else getattr(inc_item, 'user_name', None),
                        'user_email': inc_item.get('user_email') if isinstance(inc_item, dict) else getattr(inc_item, 'user_email', None),
                        'user_role': inc_item.get('user_role') if isinstance(inc_item, dict) else getattr(inc_item, 'user_role', None),
                        'user_info': inc_item.get('user_info') if isinstance(inc_item, dict) else getattr(inc_item, 'user_info', None),
                        'user_infos': inc_item.get('user_infos') if isinstance(inc_item, dict) else getattr(inc_item, 'user_infos', None),
                        'description': inc_item.get('description') if isinstance(inc_item, dict) else getattr(inc_item, 'description', None),
                    })

                    explicit_active = inc_item.get('is_active') if isinstance(inc_item, dict) else getattr(inc_item, 'is_active', None)
                    product_toupdate.append(
                        UpdateProductDbSchema(
                            id=existing_product_id,
                            shop_id=inc_shop_id,
                            gst=inc_gst,
                            is_active=explicit_active if explicit_active is not None else True
                        )
                    )

            # STEP-4: DATABASE EXECUTION
            if batch_toadd:
                await prod_repo_obj.create_bulk_batch(data=batch_toadd)
            
            if serialno_toadd:
                res_serialno_names = await prod_repo_obj.verify_bulk_serialno_name(data=validate_seriano_name)
                if res_serialno_names:
                    ic("Unique serial criteria breached. System match collision detected.")
                    raise ValueError("Unique serial criteria breached. System match collision detected.")
                await prod_repo_obj.create_bulk_selialno(data=serialno_toadd)

            if serialno_todelete:
                ic("Deleting serial UUIDs from PostgreSQL:", serialno_todelete)
                res_del = await prod_repo_obj.delete_bulk_serialno(data=serialno_todelete)
                ic("delete_bulk_serialno RETURNING result:", res_del)
            else:
                ic("serialno_todelete is EMPTY — no serials will be deleted")

            if stock_toadd:
                await inv_repo_obj.create_bulk_stocks(data=stock_toadd)

            if stock_toupdate:
                await inv_repo_obj.update_bulk_stocks(data=stock_toupdate)

            if stl_toadd:
                await inv_repo_obj.create_bulk_storage_location(data=stl_toadd)
            if stl_toupdate:
                await inv_repo_obj.update_bulk_storage_location(data=stl_toupdate)
                
            if rop_toadd:
                await inv_repo_obj.create_bulk_reorder_point(data=rop_toadd)
            if rop_toupdate:
                await inv_repo_obj.update_bulk_reorder_point(data=rop_toupdate)

            if pricing_toadd:
                await inv_repo_obj.create_bulk_pricing(data=pricing_toadd)
            if pricing_toupdate:
                await inv_repo_obj.update_bulk_pricing(data=pricing_toupdate)

            if product_toupdate:
                await prod_repo_obj.update_bulk_product(data=product_toupdate)

            # Never deactivate immediately when stock hits 0; track out_of_stock_since (90-day policy)
            # and reactivate + clear timer if stock increased above 0.
            await sync_products_stock_out_state(session=self.session, product_ids=product_tocheck)

            # FINAL COMPILATION & VIEW WRITE SYNCS
            # Flush all pending changes (including deletions) to the DB first so
            # that the subsequent get_bulk_products_by_id re-query sees the correct state.
            await self.session.flush()
            self.session.expire_all()
            await ProdInvReadDbRepo.add_updatereaddb(
                shop_id=shop_id,
                product_ids=product_tocheck,
                session=self.session
            )

            if create_stock_mov_adj:
                # Build the flat list from all validated inventory items across all products with explicit stocks_before/after
                stock_mov_adj_data = []
                for items_list in validated_data.values():
                    for item in items_list:
                        item_copy = dict(item)
                        # Ensure stocks_before and stocks_after are explicitly passed
                        stk_qty = float(item_copy.get("stocks") or 0)
                        if item_copy.get("stocks_before") is None:
                            if item_copy.get("entity_name") == "OPENING_STOCK":
                                item_copy["stocks_before"] = 0.0
                                item_copy["stocks_after"] = stk_qty
                        stock_mov_adj_data.append(item_copy)

                await emit_stock_mov_adj(session=self.session, data=stock_mov_adj_data)


            # Emit Success Notification
            try:
                from helpers.emit_notification import emit_notification
                import asyncio
                asyncio.create_task(emit_notification(
                    title="Bulk Inventory Updated",
                    message=f"Successfully processed bulk inventory update for {len(product_tocheck)} products.",
                    type="info",
                    user_id=executing_user_id or shop_id,
                    additional_metadata={
                        "shop_id": shop_id,
                        "audience": "merchant",
                        "target_shop": True,
                        "module": "inventory",
                        "bulk": True,
                    },
                ))
            except Exception as notification_error:
                ic(f"Notification error: {notification_error}")
            try:
                from messaging.main import RabbitMQMessagingConfig
                rabbitmq_msg_obj = RabbitMQMessagingConfig()
                for p_id in product_tocheck:
                    analytics_payload = {
                        "shop_id": shop_id,
                        "entity_name": "PRODUCT",
                        "entity_id": str(p_id),
                        "action": "UPDATE"
                    }
                    await rabbitmq_msg_obj.publish_event(
                        routing_key="analytics.service.routing.key",
                        exchange_name="analytics.service.exchange",
                        payload=analytics_payload,
                        headers={
                            "entity_name": "prodinv_event",
                            "service_name": "ANALYTICS",
                            "saga_id": "none",
                            "reply_key": "none",
                            "reply_exchange": "none",
                            "reply_entity_name": "none",
                            "body": analytics_payload
                        }
                    )
            except Exception as analytics_err:
                ic(f"Failed to publish analytics events on bulk product update: {analytics_err}")

            return True
    
        except Exception as e:
            # Emit Error Notification
            try:
                from helpers.emit_notification import emit_notification
                import asyncio
                first_shop_id = data[0].shop_id if data else None
                asyncio.create_task(emit_notification(
                    title="Bulk Inventory Update Failed",
                    message=f"Failed to process bulk inventory update: {str(e)}",
                    type="error",
                    user_id=executing_user_id or first_shop_id,
                    additional_metadata={
                        **({"shop_id": first_shop_id} if first_shop_id else {}),
                        "audience": "merchant",
                        "target_shop": True,
                        "module": "inventory",
                        "bulk": True,
                    },
                ))
            except Exception as notification_error:
                ic(f"Notification error: {notification_error}")
            raise e
