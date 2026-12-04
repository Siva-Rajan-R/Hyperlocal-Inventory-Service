from models.repo_models.base_repo_model import BaseRepoModel
from models.service_models.base_service_model import BaseServiceModel
from ..models.product_model import Products,ProductBatches,ProductSerialNumbers,ProductVariants
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import select,update,delete,func,or_,and_,String,case,cast,Text,literal,literal_column,text,bindparam,null
from sqlalchemy.dialects.postgresql import JSONB,ARRAY
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from schemas.v1.product_schemas.db_schemas import CreateProductBatchDbSchema,CreateProductDbSchema,CreateProductSerialnoDbSchema,CreateProductVariantDbSchema,UpdateProductBatchDbSchema,UpdateProductDbSchema,UpdateProductSerialnoDbSchema,UpdateProductVariantDbSchema,DeleteProductDbSchema
from schemas.v1.product_schemas.request_schemas import GetAllProductSchema,GetProductsById,GetProductsByShopId,VerifyCombinedSchema,GetBulkProductsById
from hyperlocal_platform.core.decorators.db_session_handler_dec import start_db_transaction
from hyperlocal_platform.core.enums.timezone_enum import TimeZoneEnum
from typing import Optional,List
from icecream import ic
from core.data_formats.enums.stock_adj_enums import StockAdjustmentTypesEnum
from core.utils.prod_inv_unit_builder import build_inventory_units
from core.utils.product_stock_filter import compute_overall_stock_stats, filter_product_item, has_stock_filter
from ..models.inventory_model import InventoryPricings,InventoryStocks,InventoryStoragelocations,InventoryReorderPoint
from collections import defaultdict






class ProductRepo:
    def __init__(self,session: AsyncSession):
        self.session=session
        self.product_cols=(
            Products.id,Products.name,Products.category_id,Products.ui_id,Products.shop_id,
            Products.unit_id,Products.description,Products.type_infos,Products.is_active,Products.gst,
            Products.have_tracking,Products.created_at,Products.updated_at,Products.additional_infos,
            Products.visible_online,Products.image_url,Products.brand,Products.sku,Products.barcode,
            Products.out_of_stock_since,Products.auto_inactivated_at,Products.inactivated_reason
        )
        self.variant_cols = (
            ProductVariants.id,
            ProductVariants.product_id,
            ProductVariants.name,
            ProductVariants.sku,
            ProductVariants.barcode,
            ProductVariants.additional_infos,
            ProductVariants.created_at,
            ProductVariants.updated_at,
            ProductVariants.visible_online
        )
        self.batch_cols = (
            ProductBatches.id,
            ProductBatches.product_id,
            ProductBatches.variant_id,
            ProductBatches.name,
            ProductBatches.expiration_infos,
            ProductBatches.additional_infos,
            ProductBatches.created_at,
            ProductBatches.updated_at,
            ProductBatches.visible_online
        )
        self.serialno_cols = (
            ProductSerialNumbers.id,
            ProductSerialNumbers.product_id,
            ProductSerialNumbers.variant_id,
            ProductSerialNumbers.batch_id,
            ProductSerialNumbers.name,
            ProductSerialNumbers.status,
            ProductSerialNumbers.additional_infos,
            ProductSerialNumbers.created_at,
            ProductSerialNumbers.updated_at,
            ProductSerialNumbers.visible_online
        )

        self.invetory_pricing_cols = (
            InventoryPricings.id,
            InventoryPricings.product_id,
            InventoryPricings.variant_id,
            InventoryPricings.batch_id,
            InventoryPricings.buy_price,
            InventoryPricings.sell_price,
            InventoryPricings.online_sell_price,
            InventoryPricings.additional_infos,
            InventoryPricings.created_at,
            InventoryPricings.updated_at,
        )
        self.inventory_stl_cols = (
            InventoryStoragelocations.id,
            InventoryStoragelocations.product_id,
            InventoryStoragelocations.variant_id,
            InventoryStoragelocations.batch_id,
            InventoryStoragelocations.name,
            InventoryStoragelocations.additional_infos,
            InventoryStoragelocations.created_at,
            InventoryStoragelocations.updated_at,
        )
        self.inventory_stocks_cols = (
            InventoryStocks.id,
            InventoryStocks.product_id,
            InventoryStocks.variant_id,
            InventoryStocks.batch_id,
            InventoryStocks.physical_stocks,
            InventoryStocks.reserved_stocks,
            InventoryStocks.available_stocks,
            InventoryStocks.additional_infos,
            InventoryStocks.created_at,
            InventoryStocks.updated_at,
        )
        self.inventory_rop_cols = (
            InventoryReorderPoint.id,
            InventoryReorderPoint.product_id,
            InventoryReorderPoint.variant_id,
            InventoryReorderPoint.batch_id,
            InventoryReorderPoint.reorder_point,
            InventoryReorderPoint.online_reorder_point,
            InventoryReorderPoint.additional_infos,
            InventoryReorderPoint.created_at,
            InventoryReorderPoint.updated_at,
        )

    @start_db_transaction
    async def create_product(self,data:CreateProductDbSchema):
        stmt=(
            insert(
                Products
            )
            .values(
                **data.model_dump()
            )
            .returning(*self.product_cols)
        )

        res=(await self.session.execute(stmt)).mappings().one_or_none()
        ic(res)
        return res
    
    
    @start_db_transaction
    async def create_bulk_products(self, data: List[Products]):
        if data:
            self.session.add_all(data)
        return True

    @start_db_transaction
    async def create_bulk_variant(self,data: List[ProductVariants]):
        if data:
            self.session.add_all(data)
        return True
    
    @start_db_transaction
    async def create_bulk_batch(self,data: List[ProductBatches]):
        if data:
            self.session.add_all(data)
        return True
    
    @start_db_transaction
    async def create_bulk_selialno(self,data: List[ProductSerialNumbers]):
        if data:
            self.session.add_all(data)
        return True

    @start_db_transaction
    async def update_bulk_product(self,data:List[UpdateProductDbSchema]):
        if not data:
            return True
        final_data = []
        for d in data:
            row = d.model_dump(exclude_none=True, exclude_unset=True)
            for nullable_field in ("out_of_stock_since", "auto_inactivated_at", "inactivated_reason"):
                if nullable_field in d.model_fields_set and getattr(d, nullable_field) is None:
                    row[nullable_field] = None
            final_data.append(row)
        res=(
            await self.session.run_sync(
                lambda session:session.bulk_update_mappings(
                    Products,
                    final_data
                )
            )
        )

        ic(res)
        return True
    

    @start_db_transaction
    async def update_bulk_variant(self,data:List[UpdateProductVariantDbSchema]):
        if not data:
            return True
        final_data=[d.model_dump(mode="json",exclude_none=True,exclude_unset=True) for d in data]
        res=(
            await self.session.run_sync(
                lambda session:session.bulk_update_mappings(
                    ProductVariants,
                    final_data
                )
            )
        )

        ic(res)
        return True
    

    @start_db_transaction
    async def update_bulk_batch(self,data:List[UpdateProductBatchDbSchema]):
        if not data:
            return True
        final_data=[d.model_dump(mode="json",exclude_none=True,exclude_unset=True) for d in data]
        res=(
            await self.session.run_sync(
                lambda session:session.bulk_update_mappings(
                    ProductBatches,
                    final_data
                )
            )
        )

        ic(res)
        return True
    

    # @start_db_transaction
    async def update_bulk_serialno(self,data:List[UpdateProductSerialnoDbSchema]):
        if not data:
            return True
        final_data=[d.model_dump(mode="json",exclude_none=True,exclude_unset=True) for d in data]
        res=(
            await self.session.run_sync(
                lambda session:session.bulk_update_mappings(
                    ProductSerialNumbers,
                    final_data
                )
            )
        )

        ic(res)
        return True

    
    @start_db_transaction
    async def delete_product(self,data:DeleteProductDbSchema):
        stmt=(
            delete(
                Products
            )
            .where(
                Products.id==data.id,
                Products.shop_id==data.shop_id
            )
            .returning(*self.product_cols)
        )

        res=(await self.session.execute(stmt)).one_or_none()
        ic(res)
        return res
    

    # @start_db_transaction
    async def delete_bulk_serialno(self, data: List[str]):
        if not data:
            return []
        from sqlalchemy import or_
        import uuid
        
        uuids_list = []
        names_list = []
        for d in data:
            if not d or not str(d).strip():
                continue
            val = str(d).strip()
            try:
                uuid.UUID(val)
                uuids_list.append(val)
            except ValueError:
                names_list.append(val)
                
        if not uuids_list and not names_list:
            return []
            
        conditions = []
        if uuids_list:
            conditions.append(ProductSerialNumbers.id.in_(uuids_list))
        if names_list:
            conditions.append(ProductSerialNumbers.name.in_(names_list))
            
        stmt = (
            delete(ProductSerialNumbers)
            .where(or_(*conditions))
            .returning(*self.serialno_cols)
        )

        res = (await self.session.execute(stmt)).scalars().all()
        ic("delete_bulk_serialno RETURNING result:", res)
        return res
    

    def _map_product(self, product, include_serialno: bool) -> dict:
        add_infos = dict(product.additional_infos or {}) if isinstance(product.additional_infos, dict) else {}
        ret_policy = add_infos.get("return_policy") or add_infos.pop("refund_policy", None)
        if ret_policy:
            add_infos["return_policy"] = ret_policy
        add_infos.pop("refund_policy", None)
        res_toadd = {
            "id": product.id,
            "shop_id": product.shop_id,
            "ui_id": product.ui_id,
            "name": product.name,
            "brand": product.brand,
            "sku": product.sku,
            "barcode": product.barcode,
            "description": product.description,
            "category_id": product.category_id,
            "unit_id": product.unit_id,
            "is_active": product.is_active,
            "have_tracking": product.have_tracking,
            "created_at": product.created_at,
            "updated_at": product.updated_at,
            "out_of_stock_since": (
                product.out_of_stock_since.isoformat()
                if hasattr(product.out_of_stock_since, "isoformat")
                else product.out_of_stock_since
            ) if getattr(product, "out_of_stock_since", None) else None,
            "auto_inactivated_at": (
                product.auto_inactivated_at.isoformat()
                if hasattr(product.auto_inactivated_at, "isoformat")
                else product.auto_inactivated_at
            ) if getattr(product, "auto_inactivated_at", None) else None,
            "inactivated_reason": getattr(product, "inactivated_reason", None),
            "type_infos": product.type_infos,
            "gst": product.gst,
            "visible_online": product.visible_online,
            "image_url": product.image_url,
            "additional_infos": add_infos,
            "custom_fields": add_infos,
            "return_policy": ret_policy,
            "buy_price_tax_inclusive": add_infos.get("buy_price_tax_inclusive") if add_infos.get("buy_price_tax_inclusive") is not None else True,
            "cost_price_tax_inclusive": add_infos.get("cost_price_tax_inclusive") if add_infos.get("cost_price_tax_inclusive") is not None else True,
            "cost_tax_type": add_infos.get("cost_tax_type") or "inclusive",
            "pricing_tax_type": add_infos.get("pricing_tax_type") or "inclusive",
        }

        # Build Lookups
        variant = {var.id: var for var in product.variants}

        # Multi-batch grouped by combined product_id + variant_id
        batches = defaultdict(list)
        for bat in product.batches:
            p_id = bat.product_id
            v_id = bat.variant_id or ""
            batches[p_id + v_id].append(bat)

        serialnos = defaultdict(list)
        if include_serialno:
            for serialno in product.serialnos:
                p_id = serialno.product_id
                v_id = serialno.variant_id or ""
                b_id = serialno.batch_id or ""
                serialnos[p_id + v_id + b_id].append(serialno)

        stocks = {}
        for stock in product.stocks:
            stocks[
                (stock.product_id)
                + (stock.variant_id or "")
                + (stock.batch_id or "")
            ] = stock

        pricings = {}
        for price in product.pricings:
            pricings[
                (price.product_id)
                + (price.variant_id or "")
                + (price.batch_id or "")
            ] = price

        rops = {}
        for rop in product.reorder_points:
            rops[
                (rop.product_id)
                + (rop.variant_id or "")
                + (rop.batch_id or "")
            ] = rop

        stls = {}
        for stl in product.storage_locations:
            stls[
                (stl.product_id)
                + (stl.variant_id or "")
                + (stl.batch_id or "")
            ] = stl

        # Flags for clean condition evaluations
        has_variant = product.type_infos.get("has_variant", False)
        has_batch = product.type_infos.get("has_batch", False)
        has_serialno = product.type_infos.get("has_serialno", False)

        # SITUATION A: Product Has Variants
        if has_variant:
            variant_infos = {}

            for key, val in variant.items():
                variant_id = key
                product_id = val.product_id
                combined_id = product_id + variant_id

                variant_infos[variant_id] = {
                    "id": variant_id,
                    "name": val.name,
                    "visible_online": val.visible_online,
                    "sku": val.sku,
                    "barcode": val.barcode,
                    "batch_infos": [],
                    "serialno_infos": [],
                    "stock_infos": {},
                    "pricing_infos": {},
                    "reorder_point_infos": {},
                    "storage_location_infos": {},
                }

                # Resolve Batches if tracking exists
                if has_batch:
                    product_batches = batches.get(combined_id, [])
                    for batch in product_batches:
                        final_key = combined_id + batch.id
                        
                        stock = stocks.get(final_key)
                        pricing = pricings.get(final_key) or pricings.get(combined_id + "")
                        rop = rops.get(final_key) or rops.get(combined_id + "")
                        stl = stls.get(final_key) or stls.get(combined_id + "")
                        sn_list = [
                            {"id": sn.id, "name": sn.name, "status": sn.status, "visible_online": sn.visible_online}
                            for sn in serialnos.get(final_key, [])
                        ]

                        p_add = pricing.additional_infos if (pricing and isinstance(pricing.additional_infos, dict)) else {}
                        b_info = {
                            "id": batch.id,
                            "name": batch.name,
                            "visible_online": batch.visible_online,
                            "expiry_date": batch.expiration_infos.get("expiry_date") if batch.expiration_infos else None,
                            "manufacturing_date": batch.expiration_infos.get("manufacturing_date") if batch.expiration_infos else None,
                            "stock_infos": {
                                "id": stock.id,
                                "physical_stocks": stock.physical_stocks,
                                "available_stocks": stock.available_stocks,
                                "reserved_stocks": stock.reserved_stocks,
                            } if stock else {},
                            "storage_location_infos": {"id": stl.id, "storage_location": stl.name} if stl else {},
                            "reorder_point_infos": {"id": rop.id, "reorder_point": rop.reorder_point, "online_reorder_point": rop.online_reorder_point} if rop else {},
                            "pricing_infos": {
                                "id": pricing.id,
                                "sell_price": pricing.sell_price,
                                "buy_price": pricing.buy_price,
                                "online_sell_price": pricing.online_sell_price,
                                "mrp": p_add.get("mrp") if p_add.get("mrp") is not None else add_infos.get("mrp"),
                                "discount_percent": p_add.get("discount_percent") if p_add.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0),
                                "discount_type": p_add.get("discount_type") if p_add.get("discount_type") is not None else add_infos.get("discount_type"),
                                "discount_amount": p_add.get("discount_amount") if p_add.get("discount_amount") is not None else add_infos.get("discount_amount"),
                                "offer_valid_until": p_add.get("offer_valid_until") if p_add.get("offer_valid_until") is not None else add_infos.get("offer_valid_until"),
                                "buy_price_tax_inclusive": p_add.get("buy_price_tax_inclusive") if p_add.get("buy_price_tax_inclusive") is not None else add_infos.get("buy_price_tax_inclusive", True),
                                "cost_price_tax_inclusive": p_add.get("cost_price_tax_inclusive") if p_add.get("cost_price_tax_inclusive") is not None else add_infos.get("cost_price_tax_inclusive", True),
                                "cost_tax_type": p_add.get("cost_tax_type") or add_infos.get("cost_tax_type") or "inclusive",
                                "pricing_tax_type": p_add.get("pricing_tax_type") or add_infos.get("pricing_tax_type") or "inclusive",
                            } if pricing else {},
                            "serialno_infos": sn_list
                        }
                        variant_infos[variant_id]["batch_infos"].append(b_info)
                    
                    base_pricing = pricings.get(combined_id + "")
                    if base_pricing:
                        bp_add = base_pricing.additional_infos if isinstance(base_pricing.additional_infos, dict) else {}
                        variant_infos[variant_id]["pricing_infos"] = {
                            "id": base_pricing.id,
                            "sell_price": base_pricing.sell_price,
                            "buy_price": base_pricing.buy_price,
                            "online_sell_price": base_pricing.online_sell_price,
                            "mrp": bp_add.get("mrp") if bp_add.get("mrp") is not None else add_infos.get("mrp"),
                            "discount_percent": bp_add.get("discount_percent") if bp_add.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0),
                            "discount_type": bp_add.get("discount_type") if bp_add.get("discount_type") is not None else add_infos.get("discount_type"),
                            "discount_amount": bp_add.get("discount_amount") if bp_add.get("discount_amount") is not None else add_infos.get("discount_amount"),
                            "offer_valid_until": bp_add.get("offer_valid_until") if bp_add.get("offer_valid_until") is not None else add_infos.get("offer_valid_until"),
                            "buy_price_tax_inclusive": bp_add.get("buy_price_tax_inclusive") if bp_add.get("buy_price_tax_inclusive") is not None else add_infos.get("buy_price_tax_inclusive", True),
                            "cost_price_tax_inclusive": bp_add.get("cost_price_tax_inclusive") if bp_add.get("cost_price_tax_inclusive") is not None else add_infos.get("cost_price_tax_inclusive", True),
                            "cost_tax_type": bp_add.get("cost_tax_type") or add_infos.get("cost_tax_type") or "inclusive",
                            "pricing_tax_type": bp_add.get("pricing_tax_type") or add_infos.get("pricing_tax_type") or "inclusive",
                        }
                    elif variant_infos[variant_id]["batch_infos"]:
                        variant_infos[variant_id]["pricing_infos"] = variant_infos[variant_id]["batch_infos"][0].get("pricing_infos", {})
                
                # Resolve No-Batch Variant Metrics
                else:
                    final_key = combined_id + ""
                    stock = stocks.get(final_key)
                    pricing = pricings.get(final_key)
                    rop = rops.get(final_key)
                    stl = stls.get(final_key)
                    sn_list = [
                        {"id": sn.id, "name": sn.name, "status": sn.status, "visible_online": sn.visible_online}
                        for sn in serialnos.get(final_key, [])
                    ]

                    if has_serialno:
                        variant_infos[variant_id]["serialno_infos"] = sn_list
                    if stock:
                        variant_infos[variant_id]["stock_infos"] = {
                            "id": stock.id,
                            "physical_stocks": stock.physical_stocks,
                            "available_stocks": stock.available_stocks,
                            "reserved_stocks": stock.reserved_stocks
                        }
                    if pricing:
                        p_add = pricing.additional_infos if isinstance(pricing.additional_infos, dict) else {}
                        v_add = val.additional_infos if (val and isinstance(val.additional_infos, dict)) else {}
                        variant_infos[variant_id]["pricing_infos"] = {
                            "id": pricing.id,
                            "sell_price": pricing.sell_price,
                            "buy_price": pricing.buy_price,
                            "online_sell_price": pricing.online_sell_price,
                            "mrp": p_add.get("mrp") if p_add.get("mrp") is not None else (v_add.get("mrp") if v_add.get("mrp") is not None else add_infos.get("mrp")),
                            "discount_percent": p_add.get("discount_percent") if p_add.get("discount_percent") is not None else (v_add.get("discount_percent") if v_add.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0)),
                            "discount_type": p_add.get("discount_type") if p_add.get("discount_type") is not None else (v_add.get("discount_type") if v_add.get("discount_type") is not None else add_infos.get("discount_type")),
                            "discount_amount": p_add.get("discount_amount") if p_add.get("discount_amount") is not None else (v_add.get("discount_amount") if v_add.get("discount_amount") is not None else add_infos.get("discount_amount")),
                            "offer_valid_until": p_add.get("offer_valid_until") if p_add.get("offer_valid_until") is not None else (v_add.get("offer_valid_until") if v_add.get("offer_valid_until") is not None else add_infos.get("offer_valid_until")),
                            "buy_price_tax_inclusive": p_add.get("buy_price_tax_inclusive") if p_add.get("buy_price_tax_inclusive") is not None else add_infos.get("buy_price_tax_inclusive", True),
                            "cost_price_tax_inclusive": p_add.get("cost_price_tax_inclusive") if p_add.get("cost_price_tax_inclusive") is not None else add_infos.get("cost_price_tax_inclusive", True),
                            "cost_tax_type": p_add.get("cost_tax_type") or add_infos.get("cost_tax_type") or "inclusive",
                            "pricing_tax_type": p_add.get("pricing_tax_type") or add_infos.get("pricing_tax_type") or "inclusive",
                        }
                    if rop:
                        variant_infos[variant_id]["reorder_point_infos"] = {
                            "id": rop.id,
                            "reorder_point": rop.reorder_point,
                            "online_reorder_point": rop.online_reorder_point,
                        }
                    if stl:
                        variant_infos[variant_id]["storage_location_infos"] = {
                            "id": stl.id,
                            "storage_location": stl.name,
                        }

            # Resolve variant_types (e.g. [{"name": "Color", "values": ["red", "blue", "green"]}])
            cf_dict = getattr(product, 'custom_fields', None) or getattr(product, 'additional_infos', None) or {}
            variant_types = cf_dict.get("variant_types") if isinstance(cf_dict, dict) else None
            if not variant_types:
                extracted_values = [val.name for val in variant.values() if val and val.name]
                if extracted_values:
                    var_type_name = cf_dict.get("variant_type_name") or cf_dict.get("variant_name") or cf_dict.get("type_name") or "Option"
                    variant_types = [{
                        "name": str(var_type_name),
                        "values": extracted_values
                    }]
            res_toadd["variant_types"] = variant_types or []
            res_toadd["variants"] = variant_infos

        # SITUATION B: Standard Product (No Variants)
        else:
            batch_infos = []
            serialno_infos = []
            stock_infos = {}
            pricing_infos = {}
            reorder_point_infos = {}
            storage_location_infos = {}

            variant_id = ""
            product_id = product.id
            combined_id = product_id + variant_id

            if has_batch:
                product_batches = batches.get(combined_id, [])
                for batch in product_batches:
                    final_key = combined_id + batch.id
                    
                    stock = stocks.get(final_key)
                    pricing = pricings.get(final_key) or pricings.get(combined_id + "")
                    rop = rops.get(final_key) or rops.get(combined_id + "")
                    stl = stls.get(final_key) or stls.get(combined_id + "")
                    sn_list = [
                        {"id": sn.id, "name": sn.name, "status": sn.status, "visible_online": sn.visible_online}
                        for sn in serialnos.get(final_key, [])
                    ]

                    p_add = pricing.additional_infos if (pricing and isinstance(pricing.additional_infos, dict)) else {}
                    b_info = {
                        "id": batch.id,
                        "name": batch.name,
                        "visible_online": batch.visible_online,
                        "expiry_date": batch.expiration_infos.get("expiry_date") if batch.expiration_infos else None,
                        "manufacturing_date": batch.expiration_infos.get("manufacturing_date") if batch.expiration_infos else None,
                        "stock_infos": {
                            "id": stock.id,
                            "physical_stocks": stock.physical_stocks,
                            "available_stocks": stock.available_stocks,
                            "reserved_stocks": stock.reserved_stocks,
                        } if stock else {},
                        "storage_location_infos": {"id": stl.id, "storage_location": stl.name} if stl else {},
                        "reorder_point_infos": {"id": rop.id, "reorder_point": rop.reorder_point, "online_reorder_point": rop.online_reorder_point} if rop else {},
                        "pricing_infos": {
                            "id": pricing.id,
                            "sell_price": pricing.sell_price,
                            "buy_price": pricing.buy_price,
                            "online_sell_price": pricing.online_sell_price,
                            "mrp": p_add.get("mrp") if p_add.get("mrp") is not None else add_infos.get("mrp"),
                            "discount_percent": p_add.get("discount_percent") if p_add.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0),
                            "discount_type": p_add.get("discount_type") if p_add.get("discount_type") is not None else add_infos.get("discount_type"),
                            "discount_amount": p_add.get("discount_amount") if p_add.get("discount_amount") is not None else add_infos.get("discount_amount"),
                            "offer_valid_until": p_add.get("offer_valid_until") if p_add.get("offer_valid_until") is not None else add_infos.get("offer_valid_until"),
                            "buy_price_tax_inclusive": p_add.get("buy_price_tax_inclusive") if p_add.get("buy_price_tax_inclusive") is not None else add_infos.get("buy_price_tax_inclusive", True),
                            "cost_price_tax_inclusive": p_add.get("cost_price_tax_inclusive") if p_add.get("cost_price_tax_inclusive") is not None else add_infos.get("cost_price_tax_inclusive", True),
                            "cost_tax_type": p_add.get("cost_tax_type") or add_infos.get("cost_tax_type") or "inclusive",
                            "pricing_tax_type": p_add.get("pricing_tax_type") or add_infos.get("pricing_tax_type") or "inclusive",
                        } if pricing else {},
                        "serialno_infos": sn_list
                    }
                    batch_infos.append(b_info)
                
                base_pricing = pricings.get(combined_id + "")
                if base_pricing:
                    bp_add = base_pricing.additional_infos if isinstance(base_pricing.additional_infos, dict) else {}
                    pricing_infos = {
                        "id": base_pricing.id,
                        "sell_price": base_pricing.sell_price,
                        "buy_price": base_pricing.buy_price,
                        "online_sell_price": base_pricing.online_sell_price,
                        "mrp": bp_add.get("mrp") if bp_add.get("mrp") is not None else add_infos.get("mrp"),
                        "discount_percent": bp_add.get("discount_percent") if bp_add.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0),
                        "discount_type": bp_add.get("discount_type") if bp_add.get("discount_type") is not None else add_infos.get("discount_type"),
                        "discount_amount": bp_add.get("discount_amount") if bp_add.get("discount_amount") is not None else add_infos.get("discount_amount"),
                        "offer_valid_until": bp_add.get("offer_valid_until") if bp_add.get("offer_valid_until") is not None else add_infos.get("offer_valid_until"),
                        "buy_price_tax_inclusive": bp_add.get("buy_price_tax_inclusive") if bp_add.get("buy_price_tax_inclusive") is not None else add_infos.get("buy_price_tax_inclusive", True),
                        "cost_price_tax_inclusive": bp_add.get("cost_price_tax_inclusive") if bp_add.get("cost_price_tax_inclusive") is not None else add_infos.get("cost_price_tax_inclusive", True),
                        "cost_tax_type": bp_add.get("cost_tax_type") or add_infos.get("cost_tax_type") or "inclusive",
                        "pricing_tax_type": bp_add.get("pricing_tax_type") or add_infos.get("pricing_tax_type") or "inclusive",
                    }
                elif batch_infos:
                    pricing_infos = batch_infos[0].get("pricing_infos", {})
            else:
                final_key = combined_id + ""
                stock = stocks.get(final_key)
                pricing = pricings.get(final_key)
                rop = rops.get(final_key)
                stl = stls.get(final_key)
                sn_list = [
                    {"id": sn.id, "name": sn.name, "status": sn.status, "visible_online": sn.visible_online}
                    for sn in serialnos.get(final_key, [])
                ]

                if has_serialno:
                    serialno_infos = sn_list
                if stock:
                    stock_infos = {
                        "id": stock.id,
                        "physical_stocks": stock.physical_stocks,
                        "available_stocks": stock.available_stocks,
                        "reserved_stocks": stock.reserved_stocks
                    }
                if pricing:
                    p_add = pricing.additional_infos if isinstance(pricing.additional_infos, dict) else {}
                    pricing_infos = {
                        "id": pricing.id,
                        "sell_price": pricing.sell_price,
                        "buy_price": pricing.buy_price,
                        "online_sell_price": pricing.online_sell_price,
                        "mrp": p_add.get("mrp") if p_add.get("mrp") is not None else add_infos.get("mrp"),
                        "discount_percent": p_add.get("discount_percent") if p_add.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0),
                        "discount_type": p_add.get("discount_type") if p_add.get("discount_type") is not None else add_infos.get("discount_type"),
                        "discount_amount": p_add.get("discount_amount") if p_add.get("discount_amount") is not None else add_infos.get("discount_amount"),
                        "offer_valid_until": p_add.get("offer_valid_until") if p_add.get("offer_valid_until") is not None else add_infos.get("offer_valid_until"),
                        "buy_price_tax_inclusive": p_add.get("buy_price_tax_inclusive") if p_add.get("buy_price_tax_inclusive") is not None else add_infos.get("buy_price_tax_inclusive", True),
                        "cost_price_tax_inclusive": p_add.get("cost_price_tax_inclusive") if p_add.get("cost_price_tax_inclusive") is not None else add_infos.get("cost_price_tax_inclusive", True),
                        "cost_tax_type": p_add.get("cost_tax_type") or add_infos.get("cost_tax_type") or "inclusive",
                        "pricing_tax_type": p_add.get("pricing_tax_type") or add_infos.get("pricing_tax_type") or "inclusive",
                    }
                if rop:
                    reorder_point_infos = {
                        "id": rop.id,
                        "reorder_point": rop.reorder_point,
                        "online_reorder_point": rop.online_reorder_point,
                    }
                if stl:
                    storage_location_infos = {
                        "id": stl.id,
                        "storage_location": stl.name,
                    }

            res_toadd.update(
                {
                    "batch_infos": batch_infos,
                    "serialno_infos": serialno_infos,
                    "stock_infos": stock_infos,
                    "pricing_infos": pricing_infos,
                    "reorder_point_infos": reorder_point_infos,
                    "storage_location_infos": storage_location_infos,
                }
            )

        p_info = res_toadd.get("pricing_infos") or {}
        if not isinstance(p_info, dict):
            p_info = {}
        
        # If pricing_infos is empty, fallback to add_infos pricing
        if not p_info and (add_infos.get("sell_price") is not None or add_infos.get("mrp") is not None):
            p_info = {
                "sell_price": add_infos.get("sell_price"),
                "buy_price": add_infos.get("buy_price"),
                "online_sell_price": add_infos.get("online_sell_price", 0.0),
                "mrp": add_infos.get("mrp"),
                "discount_percent": add_infos.get("discount_percent", 0.0),
                "discount_type": add_infos.get("discount_type"),
                "discount_amount": add_infos.get("discount_amount"),
                "offer_valid_until": add_infos.get("offer_valid_until"),
            }
            res_toadd["pricing_infos"] = p_info

        res_toadd["mrp"] = p_info.get("mrp") if p_info.get("mrp") is not None else add_infos.get("mrp")
        res_toadd["discount_percent"] = p_info.get("discount_percent") if p_info.get("discount_percent") is not None else (add_infos.get("discount_percent") or 0.0)
        res_toadd["discount_type"] = p_info.get("discount_type") if p_info.get("discount_type") is not None else add_infos.get("discount_type")
        res_toadd["discount_amount"] = p_info.get("discount_amount") if p_info.get("discount_amount") is not None else add_infos.get("discount_amount")
        res_toadd["offer_valid_until"] = p_info.get("offer_valid_until") if p_info.get("offer_valid_until") is not None else add_infos.get("offer_valid_until")
        res_toadd["sell_price"] = p_info.get("sell_price") if p_info.get("sell_price") is not None else add_infos.get("sell_price")
        res_toadd["buy_price"] = p_info.get("buy_price") if p_info.get("buy_price") is not None else add_infos.get("buy_price")
        res_toadd["online_sell_price"] = p_info.get("online_sell_price") if p_info.get("online_sell_price") is not None else add_infos.get("online_sell_price", 0.0)
        res_toadd["custom_fields"] = getattr(product, 'custom_fields', None) or getattr(product, 'additional_infos', None) or {}
        return res_toadd

    async def get_products(self, data: GetAllProductSchema):
        offset = data.offset if data.offset > 0 else 1
        cursor = (offset - 1) * data.limit

        stmt = select(Products)
        
        if getattr(data, 'exclude_inactive', None) is True:
            stmt = stmt.where(Products.is_active == True)
        elif getattr(data, 'exclude_active', None) is True:
            stmt = stmt.where(Products.is_active == False)
        elif data.active is not None:
            stmt = stmt.where(Products.is_active == data.active)

        if getattr(data, 'exclude_tracking', None) is True:
            stmt = stmt.where(Products.have_tracking == False)
        elif getattr(data, 'exclude_non_tracking', None) is True:
            stmt = stmt.where(Products.have_tracking == True)
        elif getattr(data, 'have_tracking', None) is not None:
            stmt = stmt.where(Products.have_tracking == data.have_tracking)

        if data.visible_online is not None:
            stmt = stmt.where(Products.visible_online == data.visible_online)
        if getattr(data, 'category_id', None):
            stmt = stmt.where(Products.category_id == data.category_id)
        if getattr(data, 'unit_id', None):
            stmt = stmt.where(Products.unit_id == data.unit_id)

        search_q = getattr(data, 'query', None) or getattr(data, 'q', None)
        if search_q:
            search_term = f"%{search_q}%"
            stmt = stmt.outerjoin(ProductVariants, Products.id == ProductVariants.product_id).where(
                or_(
                    Products.name.ilike(search_term),
                    Products.id.ilike(search_term),
                    Products.ui_id.ilike(search_term),
                    Products.sku.ilike(search_term),
                    Products.barcode.ilike(search_term),
                    Products.brand.ilike(search_term),
                    Products.category_id.ilike(search_term),
                    Products.unit_id.ilike(search_term),
                    ProductVariants.name.ilike(search_term),
                    ProductVariants.sku.ilike(search_term),
                    ProductVariants.barcode.ilike(search_term),
                    ProductVariants.id.ilike(search_term)
                )
            ).distinct()

        stmt = (
            stmt
            .options(
                selectinload(Products.variants).load_only(*self.variant_cols),
                selectinload(Products.batches).load_only(*self.batch_cols),
                selectinload(Products.stocks).load_only(*self.inventory_stocks_cols),
                selectinload(Products.pricings).load_only(*self.invetory_pricing_cols),
                selectinload(Products.storage_locations).load_only(*self.inventory_stl_cols),
                selectinload(Products.reorder_points).load_only(*self.inventory_rop_cols),
            )
            .order_by(Products.created_at.desc(), Products.id.asc())
        )

        if data.include_serialno:
            stmt = stmt.options(
                selectinload(Products.serialnos).load_only(*self.serialno_cols)
            )

        if not has_stock_filter(data):
            stmt = stmt.limit(data.limit).offset(cursor)
            res = (await self.session.execute(stmt)).scalars().all()
            return [self._map_product(product, data.include_serialno) for product in res]

        res = (await self.session.execute(stmt)).scalars().all()
        mapped = [self._map_product(product, data.include_serialno) for product in res]
        filtered = [p for p in mapped if filter_product_item(p, data)]
        if data.limit:
            return filtered[cursor:cursor + data.limit]
        return filtered

    async def get_overall_stats_by_shop_id(self, shop_id: str) -> dict:
        """Compute stock KPI stats across all active, tracked products of a shop from Postgres."""
        stmt = (
            select(Products)
            .where(
                Products.shop_id == shop_id,
                Products.is_active == True,
                Products.have_tracking != False,
            )
            .options(
                selectinload(Products.variants).load_only(*self.variant_cols),
                selectinload(Products.batches).load_only(*self.batch_cols),
                selectinload(Products.stocks).load_only(*self.inventory_stocks_cols),
                selectinload(Products.pricings).load_only(*self.invetory_pricing_cols),
                selectinload(Products.storage_locations).load_only(*self.inventory_stl_cols),
                selectinload(Products.reorder_points).load_only(*self.inventory_rop_cols),
            )
        )
        res = (await self.session.execute(stmt)).scalars().all()
        mapped = [self._map_product(product, include_serialno=False) for product in res]
        return compute_overall_stock_stats(mapped)

    async def get_products_by_shop_id(self, data: GetProductsByShopId):
        include_meta = bool(getattr(data, "include_meta", False))
        offset = data.offset if (data.offset and data.offset > 0) else 1
        cursor = (offset - 1) * data.limit if data.limit else 0

        base_stmt = select(Products).where(Products.shop_id == data.shop_id)

        if getattr(data, 'exclude_inactive', None) is True:
            base_stmt = base_stmt.where(Products.is_active == True)
        elif getattr(data, 'exclude_active', None) is True:
            base_stmt = base_stmt.where(Products.is_active == False)
        elif data.active is not None:
            base_stmt = base_stmt.where(Products.is_active == data.active)

        if getattr(data, 'exclude_tracking', None) is True:
            base_stmt = base_stmt.where(Products.have_tracking == False)
        elif getattr(data, 'exclude_non_tracking', None) is True:
            base_stmt = base_stmt.where(Products.have_tracking == True)
        elif getattr(data, 'have_tracking', None) is not None:
            base_stmt = base_stmt.where(Products.have_tracking == data.have_tracking)

        if data.visible_online is not None:
            base_stmt = base_stmt.where(Products.visible_online == data.visible_online)
        if getattr(data, 'category_id', None):
            base_stmt = base_stmt.where(Products.category_id == data.category_id)
        if getattr(data, 'unit_id', None):
            base_stmt = base_stmt.where(Products.unit_id == data.unit_id)

        search_q = getattr(data, 'query', None) or getattr(data, 'q', None)
        if search_q:
            search_term = f"%{search_q}%"
            base_stmt = base_stmt.outerjoin(ProductVariants, Products.id == ProductVariants.product_id).where(
                or_(
                    Products.name.ilike(search_term),
                    Products.id.ilike(search_term),
                    Products.ui_id.ilike(search_term),
                    Products.sku.ilike(search_term),
                    Products.barcode.ilike(search_term),
                    Products.brand.ilike(search_term),
                    Products.category_id.ilike(search_term),
                    Products.unit_id.ilike(search_term),
                    ProductVariants.name.ilike(search_term),
                    ProductVariants.sku.ilike(search_term),
                    ProductVariants.barcode.ilike(search_term),
                    ProductVariants.id.ilike(search_term)
                )
            ).distinct()

        stmt = (
            base_stmt
            .options(
                selectinload(Products.variants).load_only(*self.variant_cols),
                selectinload(Products.batches).load_only(*self.batch_cols),
                selectinload(Products.stocks).load_only(*self.inventory_stocks_cols),
                selectinload(Products.pricings).load_only(*self.invetory_pricing_cols),
                selectinload(Products.storage_locations).load_only(*self.inventory_stl_cols),
                selectinload(Products.reorder_points).load_only(*self.inventory_rop_cols),
            )
            .order_by(Products.created_at.desc(), Products.id.asc())
        )

        if data.include_serialno:
            stmt = stmt.options(
                selectinload(Products.serialnos).load_only(*self.serialno_cols)
            )

        if not has_stock_filter(data):
            total_count = 0
            if include_meta:
                count_stmt = select(func.count()).select_from(
                    base_stmt.with_only_columns(Products.id).subquery()
                )
                total_count = (await self.session.execute(count_stmt)).scalar() or 0
            if data.limit:
                stmt = stmt.limit(data.limit).offset(cursor)
            res = (await self.session.execute(stmt)).scalars().all()
            items = [self._map_product(product, data.include_serialno) for product in res]
            if not include_meta:
                return items
            overall_stats = await self.get_overall_stats_by_shop_id(data.shop_id)
            return {
                "inventories": items,
                "total_count": total_count,
                "overall_stats": overall_stats,
            }

        res = (await self.session.execute(stmt)).scalars().all()
        mapped = [self._map_product(product, data.include_serialno) for product in res]
        filtered = [p for p in mapped if filter_product_item(p, data)]
        total_count = len(filtered)
        items = filtered[cursor:cursor + data.limit] if data.limit else filtered
        if not include_meta:
            return items
        overall_stats = await self.get_overall_stats_by_shop_id(data.shop_id)
        return {
            "inventories": items,
            "total_count": total_count,
            "overall_stats": overall_stats,
        }

    async def get_products_by_id(self, data: GetProductsById):
        stmt = select(Products).where(Products.shop_id == data.shop_id, Products.id == data.id)
        
        if getattr(data, 'exclude_inactive', None) is True:
            stmt = stmt.where(Products.is_active == True)
        elif getattr(data, 'exclude_active', None) is True:
            stmt = stmt.where(Products.is_active == False)
        elif data.active is not None:
            stmt = stmt.where(Products.is_active == data.active)

        if getattr(data, 'exclude_tracking', None) is True:
            stmt = stmt.where(Products.have_tracking == False)
        elif getattr(data, 'exclude_non_tracking', None) is True:
            stmt = stmt.where(Products.have_tracking == True)
        elif getattr(data, 'have_tracking', None) is not None:
            stmt = stmt.where(Products.have_tracking == data.have_tracking)

        if data.visible_online is not None:
            stmt = stmt.where(Products.visible_online == data.visible_online)

        stmt = (
            stmt
            .options(
                selectinload(Products.variants).load_only(*self.variant_cols),
                selectinload(Products.batches).load_only(*self.batch_cols),
                selectinload(Products.stocks).load_only(*self.inventory_stocks_cols),
                selectinload(Products.pricings).load_only(*self.invetory_pricing_cols),
                selectinload(Products.storage_locations).load_only(*self.inventory_stl_cols),
                selectinload(Products.reorder_points).load_only(*self.inventory_rop_cols),
            )
        )

        if data.include_serialno:
            stmt = stmt.options(selectinload(Products.serialnos).load_only(*self.serialno_cols))

        res = (await self.session.execute(stmt)).scalars().one_or_none()
        if not res:
            return None
        mapped = self._map_product(res, data.include_serialno)
        if not filter_product_item(mapped, data):
            return None
        return mapped

    async def get_bulk_products_by_id(self, data: GetBulkProductsById):
        stmt = select(Products).where(Products.id.in_(data.id))
        if data.shop_id:
            stmt = stmt.where(Products.shop_id == data.shop_id)

        stmt = stmt.options(
            selectinload(Products.variants).load_only(*self.variant_cols),
            selectinload(Products.batches).load_only(*self.batch_cols),
            selectinload(Products.stocks).load_only(*self.inventory_stocks_cols),
            selectinload(Products.pricings).load_only(*self.invetory_pricing_cols),
            selectinload(Products.storage_locations).load_only(*self.inventory_stl_cols),
            selectinload(Products.reorder_points).load_only(*self.inventory_rop_cols),
        )

        if getattr(data, 'exclude_inactive', None) is True:
            stmt = stmt.where(Products.is_active == True)
        elif getattr(data, 'exclude_active', None) is True:
            stmt = stmt.where(Products.is_active == False)
        elif data.active is not None:
            stmt = stmt.where(Products.is_active == data.active)

        if getattr(data, 'exclude_tracking', None) is True:
            stmt = stmt.where(Products.have_tracking == False)
        elif getattr(data, 'exclude_non_tracking', None) is True:
            stmt = stmt.where(Products.have_tracking == True)
        elif getattr(data, 'have_tracking', None) is not None:
            stmt = stmt.where(Products.have_tracking == data.have_tracking)

        if data.visible_online is not None:
            stmt = stmt.where(Products.visible_online == data.visible_online)

        if data.include_serialno:
            stmt = stmt.options(selectinload(Products.serialnos).load_only(*self.serialno_cols))

        stmt = stmt.execution_options(populate_existing=True)
        res = (await self.session.execute(stmt)).scalars().all()
        mapped = [self._map_product(product, data.include_serialno) for product in res]
        return [p for p in mapped if filter_product_item(p, data)]

    

    
    


    async def verify_bulk_product(self,data: List[str]):
        stmt=(
            select(
                *self.product_cols
            )
            .where(
                Products.id.in_(data)
            )
        )

        res=(await self.session.execute(stmt)).mappings().all()
        ic(res)
        return res
    

    async def verify_bulk_variant(self,data: List[str]):
        stmt=(
            select(
                *self.variant_cols
            )
            .where(
                ProductVariants.id.in_(data)
            )
        )

        res=(await self.session.execute(stmt)).mappings().all()
        ic(res)
        return res
    

    async def verify_bulk_batch(self,data: List[str]):
        stmt=(
            select(
                *self.batch_cols
            )
            .where(
                ProductBatches.id.in_(data)
            )
        )

        res=(await self.session.execute(stmt)).mappings().all()
        ic(res)
        return res
    
    async def verify_bulk_serialno(self,data: List[str]):
        stmt=(
            select(
                *self.serialno_cols
            )
            .where(
                ProductSerialNumbers.id.in_(data)
            )
        )

        res=(await self.session.execute(stmt)).mappings().all()
        ic(res)
        return res
    

    async def verify_bulk_serialno_name(self,data: List[dict]):
        results = []
        for d in data:
            if not d.get('names'):
                continue
            stmt = (
                select(ProductSerialNumbers.id)
                .where(
                    ProductSerialNumbers.shop_id == d['shop_id'],
                    ProductSerialNumbers.product_id == d['product_id'],
                    ProductSerialNumbers.variant_id.is_not_distinct_from(d['variant_id']),
                    ProductSerialNumbers.batch_id.is_not_distinct_from(d['batch_id']),
                    ProductSerialNumbers.name.in_(d['names'])
                )
            )
            res_item = (await self.session.execute(stmt)).scalars().all()
            for row_id in res_item:
                results.append({"id": row_id})
        ic(results)
        return results
    

    async def verify_bulk_batch_name(self,data: List[dict]):
        results = []
        for d in data:
            if not d.get('names'):
                continue
            stmt = (
                select(ProductBatches.id)
                .where(
                    ProductBatches.shop_id == d['shop_id'],
                    ProductBatches.product_id == d['product_id'],
                    ProductBatches.variant_id.is_not_distinct_from(d['variant_id']),
                    ProductBatches.name.in_(d['names'])
                )
            )
            res_item = (await self.session.execute(stmt)).scalars().all()
            for row_id in res_item:
                results.append({"id": row_id})
        ic(results)
        return results
    

    async def verify_combined(self,data:VerifyCombinedSchema):
        products=[]
        variants=[]
        batches=[]
        serialnos=[]
        
        if data.products:
           res=await self.verify_bulk_product(data=data.products)
           ic(res)
           products.extend(res)

        if data.variants:
           res=await self.verify_bulk_variant(data=data.variants)
           ic(res)
           variants.extend(res)

        if data.batches:
           res=await self.verify_bulk_batch(data=data.batches)
           ic(res)
           batches.extend(res)

        if data.serialnos:
            res=await self.verify_bulk_serialno(data=data.serialnos)
            ic(res)
            serialnos.extend(res)
        


        return {
            "products":products,
            "variants":variants,
            "batches":batches,
            "serialnos":serialnos
        }
    
    async def get_product_names_by_shop_id(self, shop_id: str) -> List[str]:
        stmt = select(Products.name).where(Products.shop_id == shop_id)
        res = await self.session.execute(stmt)
        return list(res.scalars().all())