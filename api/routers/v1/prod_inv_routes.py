from fastapi import APIRouter,Depends,Query,HTTPException,UploadFile,File,Form,Response,Request
from schemas.v1.prod_inv_schemas.request_schemas import CreateProdInvSchema,UpdateProdInvSchema,DeleteProdInvSchema,UpdateAllProdInvSchema
from schemas.v1.inventory_schemas.request_schemas import ReserveInventorySchema,ReleaseInventorySchema,CommitInventorySchema,ReleaseItemInventorySchema
from infras.primary_db.repos.inventory_repo import InventoryRepo
from infras.primary_db.repos.product_repo import ProductRepo
from hyperlocal_platform.core.models.req_res_models import SuccessResponseTypDict,BaseResponseTypDict
from ...handlers.prod_inv_handler import HandleProdInvRequest
from typing import Annotated,Optional,List
from infras.primary_db.main import get_pg_async_session,AsyncSession
from hyperlocal_platform.core.enums.timezone_enum import TimeZoneEnum
from schemas.v1.product_schemas.request_schemas import GetAllProductSchema,GetProductsById,GetProductsByShopId,DeleteProductSchema,GetBulkProductsById
from icecream import ic
from pydantic import BaseModel
from integrations.utility_service import upload_assets,delete_assets
from sqlalchemy import select
from infras.primary_db.models.product_model import Products
from core.utils.similarity_check import find_similar_name


class UploadImagesSchema(BaseModel):
    shop_id:str
    product_id:str

    @classmethod
    def as_form(
        cls,
        shop_id:str=Form(...),
        product_id:str=Form(...)
    ):
        return cls(
            shop_id=shop_id,
            product_id=product_id
        )


class DeleteImagesSchema(BaseModel):
    shop_id:str
    product_id:str
    urls:List[str]

class CheckProductNameSchema(BaseModel):
    shop_id: str
    name: str

router=APIRouter(
    tags=["Inventory CRUD's"],
    prefix='/inventories'
)

PG_ASYNC_SESSION=Annotated[AsyncSession,Depends(get_pg_async_session)]

from core.utils.user_info import get_current_user_id, require_delete_product_permission

@router.post('/check-name')
async def check_product_name(data: CheckProductNameSchema, session: PG_ASYNC_SESSION):
    repo = ProductRepo(session=session)
    existing_names = await repo.get_product_names_by_shop_id(shop_id=data.shop_id)
    similar_name = find_similar_name(data.name, existing_names)
    
    if similar_name:
        return {
            "allowed": False,
            "similar_name": similar_name,
            "message": f"A product with a similar name '{similar_name}' already exists."
        }
    
    return {
        "allowed": True,
        "message": "Product name is unique."
    }


@router.get('/names/{shop_id}')
async def get_product_names(shop_id: str, session: PG_ASYNC_SESSION):
    repo = ProductRepo(session=session)
    existing_names = await repo.get_product_names_by_shop_id(shop_id=shop_id)
    return {"data": existing_names}


@router.post('')
async def create(data:CreateProdInvSchema,session:PG_ASYNC_SESSION,user_id: Optional[str] = Depends(get_current_user_id)):
    return await HandleProdInvRequest(session=session).create(data=data, executing_user_id=user_id)


@router.post('/bulk')
async def create_bulk(data:List[CreateProdInvSchema],session:PG_ASYNC_SESSION,user_id: Optional[str] = Depends(get_current_user_id)):
    return await HandleProdInvRequest(session=session).create_bulk(data=data, executing_user_id=user_id)


@router.post('/bulk-import')
async def create_bulk_import(data:List[CreateProdInvSchema],session:PG_ASYNC_SESSION,user_id: Optional[str] = Depends(get_current_user_id)):
    return await HandleProdInvRequest(session=session).create_bulk(data=data, executing_user_id=user_id)


@router.post('/upload/images')
async def upload_images(request: Request, session:PG_ASYNC_SESSION,data:Annotated[UploadImagesSchema,Depends(UploadImagesSchema.as_form)],files:List[UploadFile]=File(...)):
    stmt_res=(await session.execute(
        select(Products)
        .where(Products.id==data.product_id,Products.shop_id==data.shop_id)
    )).scalar_one_or_none()

    if not stmt_res:
        raise HTTPException(
            status_code=404,
            detail="Product not Found"
        )
    
    forward_headers = {}
    for h_name in ("x-backend-base-url", "x-forwarded-host", "x-forwarded-proto", "x-forwarded-prefix"):
        h_val = request.headers.get(h_name)
        if h_val:
            forward_headers[h_name] = h_val
    try:
        urls=await upload_assets(files=files, forward_headers=forward_headers)
    except TypeError:
        urls=await upload_assets(files=files)
    if isinstance(urls, dict) and urls.get("error"):
        raise HTTPException(
            status_code=500,
            detail=urls["error"]
        )
    if not isinstance(urls, list) or not urls:
        raise HTTPException(
            status_code=500,
            detail="Failed to upload product images to storage"
        )
    image_urls = list(stmt_res.image_url) if stmt_res.image_url else []
    if len(image_urls) + len(files) > 3:
        raise HTTPException(
            status_code=400,
            detail="Cannot add more than 3 images in total"
        )
        
    image_urls.extend(urls)
    stmt_res.image_url = image_urls

    await session.commit()
    from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo
    await ProdInvReadDbRepo.add_updatereaddb(shop_id=data.shop_id, product_ids=[data.product_id], session=session)
    return True


@router.delete('/upload/images')
async def delete_images(session:PG_ASYNC_SESSION,data:DeleteImagesSchema):
    stmt_res=(await session.execute(
        select(Products)
        .where(Products.id==data.product_id,Products.shop_id==data.shop_id)
    )).scalar_one_or_none()

    if not stmt_res:
        raise HTTPException(
            status_code=400,
            detail="Product not found"
        )
    
    image_urls = list(stmt_res.image_url) if stmt_res.image_url else []
    FOUND_COUNT=0

    for url in data.urls:
        if url in image_urls:
            FOUND_COUNT+=1
    if len(data.urls)!=FOUND_COUNT:
        raise HTTPException(
            status_code=400,
            detail="Images not Found"
        )
    
    deleted=await delete_assets(urls=data.urls)
    ic(deleted,data.urls,data.shop_id,data.product_id)
    
    final_image_url = [url for url in image_urls if url not in data.urls]
    stmt_res.image_url = final_image_url

    await session.commit()

    from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo
    await ProdInvReadDbRepo.add_updatereaddb(shop_id=data.shop_id, product_ids=[data.product_id], session=session)
    return True


@router.put('')
async def update(data:UpdateProdInvSchema,session:PG_ASYNC_SESSION,user_id: Optional[str] = Depends(get_current_user_id)):
    return await HandleProdInvRequest(session=session).update(data=data, executing_user_id=user_id)

class BulkDeleteRequest(BaseModel):
    ids: List[str]
    shop_id: Optional[str] = None

@router.post('/{shop_id}/bulk-delete')
async def bulk_delete_by_shop(
    shop_id: str,
    data: BulkDeleteRequest,
    session: PG_ASYNC_SESSION,
    user_id: str = Depends(require_delete_product_permission),
):
    return await HandleProdInvRequest(session=session).bulk_delete(shop_id=shop_id, ids=data.ids, executing_user_id=user_id)

@router.delete('/{shop_id}/bulk')
async def bulk_delete_by_shop_del(
    shop_id: str,
    data: BulkDeleteRequest,
    session: PG_ASYNC_SESSION,
    user_id: str = Depends(require_delete_product_permission),
):
    return await HandleProdInvRequest(session=session).bulk_delete(shop_id=shop_id, ids=data.ids, executing_user_id=user_id)

@router.post('/bulk-delete')
async def bulk_delete_generic(
    data: BulkDeleteRequest,
    session: PG_ASYNC_SESSION,
    user_id: str = Depends(require_delete_product_permission),
):
    if not data.shop_id:
        raise HTTPException(status_code=400, detail="shop_id is required")
    return await HandleProdInvRequest(session=session).bulk_delete(shop_id=data.shop_id, ids=data.ids, executing_user_id=user_id)

@router.delete('/{shop_id}/{id}')
async def delete(
    session:PG_ASYNC_SESSION,
    data:DeleteProductSchema=Depends(),
    user_id: str = Depends(require_delete_product_permission),
):
    return await HandleProdInvRequest(session=session).delete(data=data, executing_user_id=user_id)

@router.get('')
async def get_all(session:PG_ASYNC_SESSION,data:GetAllProductSchema=Depends()):
    return await HandleProdInvRequest(session=session).get(data=data)

@router.get('/by/shop/{shop_id}')
async def getby_shop_id(session:PG_ASYNC_SESSION,data:GetProductsByShopId=Depends()):
    return await HandleProdInvRequest(session=session).getby_shop_id(data=data)

@router.get('/by/id/{shop_id}/{id}')
async def getby_id(session:PG_ASYNC_SESSION,data:GetProductsById=Depends()):
    return await HandleProdInvRequest(session=session).getby_id(data=data)

@router.post('/by/ids')
async def get_bulk_by_ids(data: GetBulkProductsById, session: PG_ASYNC_SESSION):
    return await HandleProdInvRequest(session=session).get_bulk_by_ids(data=data)

@router.post('/reservations/reserve')
async def reserve_stock(data:ReserveInventorySchema, session:PG_ASYNC_SESSION):
    ic("hello World")
    repo = InventoryRepo(session=session)
    prod_repo=ProductRepo(session=session)
    is_prod_exists=await prod_repo.get_products_by_id(data=GetProductsById(shop_id=data.shop_id,id=data.product_id))
    ic(is_prod_exists)
    if not is_prod_exists:
        raise HTTPException(
            status_code=404,
            detail="Product does not exists"
        )

    has_variant,has_batch,has_serialno=is_prod_exists['type_infos']['has_variant'],is_prod_exists['type_infos']['has_batch'],is_prod_exists['type_infos']['has_serialno']
    if (has_variant and not data.variant_id) or (has_batch and not data.batch_id) and (has_serialno and not data.serialno_infos):
        raise HTTPException(
            status_code=400,
            detail="Some of the variant batch and serialno id was not exists"
        )
    
    # For non-tracking products, skip stock reservation (no stock rows exist)
    # but still create a reservation record so commit can create stock adj entry
    have_tracking = is_prod_exists.get('have_tracking', True)
    try:
        res = await repo.reserve_stock(data=data, skip_stock_check=not have_tracking)
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    return SuccessResponseTypDict(detail=BaseResponseTypDict(status_code=200, success=res, msg="Stock reserved"))


@router.post('/reservations/release')
async def release_reservations(data:ReleaseInventorySchema, session:PG_ASYNC_SESSION):
    repo = InventoryRepo(session=session)
    res = await repo.release_reservations(data=data)
    return SuccessResponseTypDict(detail=BaseResponseTypDict(status_code=200, success=res, msg="Reservations released"))

@router.post('/reservations/release-item')
async def release_reservation_item(data:ReleaseItemInventorySchema, session:PG_ASYNC_SESSION):
    repo = InventoryRepo(session=session)
    res = await repo.release_reservation_item(data=data)
    return SuccessResponseTypDict(detail=BaseResponseTypDict(status_code=200, success=res, msg="Reservation item released"))

@router.post('/reservations/commit')
async def commit_reservations(data:CommitInventorySchema, session:PG_ASYNC_SESSION):
    repo = InventoryRepo(session=session)
    res = await repo.commit_reservations(data=data)
    return SuccessResponseTypDict(detail=BaseResponseTypDict(status_code=200, success=res, msg="Reservations committed"))


@router.post('/bulk-update')
async def bulk_update_prodinv(data: List[UpdateAllProdInvSchema], session: PG_ASYNC_SESSION, user_id: Optional[str] = Depends(get_current_user_id)):
    from infras.primary_db.models.inventory_model import InventoryPricings
    from infras.primary_db.models.product_model import Products

    for item in data:
        if item.sell_price is not None or item.online_sell_price is not None:
            effective_mrp = item.mrp if (item.mrp is not None and float(item.mrp) > 0) else None
            if effective_mrp is None:
                p_stmt = select(InventoryPricings.additional_infos).where(
                    InventoryPricings.product_id == item.product_id,
                    InventoryPricings.shop_id == item.shop_id,
                    InventoryPricings.is_active == True,
                )
                if item.variant_id:
                    p_stmt = p_stmt.where(InventoryPricings.variant_id == item.variant_id)
                pricing_add = (await session.execute(p_stmt)).scalars().first()
                if isinstance(pricing_add, dict) and pricing_add.get("mrp"):
                    effective_mrp = float(pricing_add["mrp"])
                else:
                    cf_stmt = select(Products.custom_fields).where(
                        Products.id == item.product_id,
                        Products.shop_id == item.shop_id,
                    )
                    cf = (await session.execute(cf_stmt)).scalar_one_or_none()
                    if isinstance(cf, dict) and cf.get("mrp"):
                        effective_mrp = float(cf["mrp"])

            if effective_mrp is not None and effective_mrp > 0:
                HandleProdInvRequest(session=session)._validate_pricing_against_mrp(
                    item, fallback_mrp=effective_mrp
                )

    from infras.primary_db.services.prod_inv_service import ProductInventoryService
    service = ProductInventoryService(session=session)
    res = await service.update_all(data=data, executing_user_id=user_id)
    if res:
        await session.commit()
    return SuccessResponseTypDict(detail=BaseResponseTypDict(status_code=200, success=bool(res), msg="Inventory updated successfully"))


class SerialConsumeItemSchema(BaseModel):
    order_item_id: Optional[str] = None
    product_id: str
    variant_id: Optional[str] = None
    batch_id: Optional[str] = None
    serials: List[str]


class ConsumeSerialsRequestSchema(BaseModel):
    shop_id: str
    items: List[SerialConsumeItemSchema]


@router.post('/serials/consume')
async def consume_serials(
    data: ConsumeSerialsRequestSchema,
    session: Annotated[AsyncSession, Depends(get_pg_async_session)],
):
    """Validate and consume AVAILABLE serial numbers for an accepted online order without altering physical_stocks."""
    from infras.primary_db.models.product_model import ProductSerialNumbers
    from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo
    from core.data_formats.enums.product_enums import ProductSerialnoStatusEnums
    from sqlalchemy import or_

    if not data.items:
        return {"detail": {"status_code": 200, "success": True, "msg": "No serials to consume"}, "assigned_items": []}

    assigned_items = []
    all_serial_ids_to_delete: List[str] = []
    seen_serial_ids: set[str] = set()
    affected_product_ids: set[str] = set()

    for item in data.items:
        requested = [str(s).strip() for s in (item.serials or []) if s is not None and str(s).strip()]
        if not requested:
            continue

        if len(set(requested)) != len(requested):
            raise HTTPException(status_code=400, detail="Duplicate serial numbers provided for an order item")

        stmt = (
            select(ProductSerialNumbers)
            .where(
                ProductSerialNumbers.shop_id == data.shop_id,
                ProductSerialNumbers.product_id == item.product_id,
                ProductSerialNumbers.status == ProductSerialnoStatusEnums.AVAILABLE.value,
                or_(
                    ProductSerialNumbers.id.in_(requested),
                    ProductSerialNumbers.name.in_(requested),
                ),
            )
            .with_for_update()
        )
        if item.variant_id:
            stmt = stmt.where(ProductSerialNumbers.variant_id == item.variant_id)
        if item.batch_id:
            stmt = stmt.where(ProductSerialNumbers.batch_id == item.batch_id)

        rows = (await session.execute(stmt)).scalars().all()
        by_id = {str(r.id): r for r in rows}
        by_name = {str(r.name): r for r in rows}

        resolved = []
        missing = []
        for req in requested:
            match = by_id.get(req) or by_name.get(req)
            if not match:
                missing.append(req)
            elif str(match.id) in seen_serial_ids:
                raise HTTPException(status_code=400, detail=f"Serial number '{match.name}' is selected multiple times in the same order")
            else:
                seen_serial_ids.add(str(match.id))
                resolved.append({"id": str(match.id), "name": str(match.name)})
                all_serial_ids_to_delete.append(str(match.id))

        if missing:
            raise HTTPException(
                status_code=400,
                detail=f"Serial number(s) unavailable or invalid for product {item.product_id}: {', '.join(missing)}",
            )

        affected_product_ids.add(item.product_id)
        assigned_items.append({
            "order_item_id": item.order_item_id,
            "product_id": item.product_id,
            "variant_id": item.variant_id,
            "batch_id": item.batch_id,
            "serialno_infos": resolved,
        })

    if all_serial_ids_to_delete:
        await ProductRepo(session=session).delete_bulk_serialno(data=all_serial_ids_to_delete)
        await ProdInvReadDbRepo().add_updatereaddb(
            shop_id=data.shop_id,
            product_ids=list(affected_product_ids),
            session=session,
        )
        await session.commit()

    return {
        "detail": {"status_code": 200, "success": True, "msg": "Serial numbers consumed successfully"},
        "assigned_items": assigned_items,
    }


# --- Export Routes ---
from schemas.v1.export_schemas import ExportDataRequestSchema
import json, os, uuid, asyncio
from datetime import datetime, timezone
import redis.asyncio as aioredis

REDIS_URL = os.getenv("PLATFORM_REDIS_URL") or "redis://localhost:6379"

@router.post('/export')
async def export_products(data: ExportDataRequestSchema):
    job_id = str(uuid.uuid4())
    payload = data.model_dump()
    payload["job_id"] = job_id
    
    try:
        redis_client = aioredis.Redis.from_url(REDIS_URL, decode_responses=True)
        await redis_client.set(
            f"EXPORT_JOB:{job_id}",
            json.dumps({
                "job_id": job_id,
                "entity": "PRODUCT",
                "status": "QUEUED",
                "params": payload,
                "created_at": datetime.now(timezone.utc).isoformat()
            }),
            ex=86400
        )
        await redis_client.aclose()
    except Exception as e:
        ic(f"Redis queue error: {e}")

    try:
        from background_worker import export_products_task
        asyncio.create_task(export_products_task(None, payload))
    except Exception:
        try:
            from infras.primary_db.services.product_export_service import process_product_export
            asyncio.create_task(process_product_export(payload))
        except Exception as e:
            ic(f"Failed to start async export task: {e}")
    
    return SuccessResponseTypDict(
        detail=BaseResponseTypDict(
            msg="Product export job scheduled successfully in the background",
            status_code=202,
            success=True
        ),
        data={
            "job_id": job_id,
            "entity": "PRODUCT",
            "status": "QUEUED"
        }
    )

@router.get('/export/status/{job_id}')
async def get_product_export_status(job_id: str):
    try:
        redis_client = aioredis.Redis.from_url(REDIS_URL, decode_responses=True)
        raw = await redis_client.get(f"EXPORT_JOB:{job_id}")
        await redis_client.aclose()
        if not raw:
            raise HTTPException(status_code=404, detail="Export job not found")
        job_data = json.loads(raw)
        return SuccessResponseTypDict(
            detail=BaseResponseTypDict(
                msg="Export status fetched successfully",
                status_code=200,
                success=True
            ),
            data=job_data
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post('/export/download')
async def download_product_export(data: ExportDataRequestSchema):
    from infras.primary_db.services.product_export_service import generate_product_export_file
    payload = data.model_dump()
    file_bytes, file_name, content_type, total_count = await generate_product_export_file(payload)
    
    return Response(
        content=file_bytes,
        media_type=content_type,
        headers={
            "Content-Disposition": f"attachment; filename={file_name}",
            "Access-Control-Expose-Headers": "Content-Disposition",
            "X-Total-Count": str(total_count)
        }
    )

@router.get('/export/download/{shop_id}')
async def download_product_export_get(
    shop_id: str,
    format: str = Query("xlsx"),
    q: Optional[str] = Query(None),
    category_id: Optional[str] = Query(None),
    unit_id: Optional[str] = Query(None),
    stock_status: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None),
    to_date: Optional[str] = Query(None),
    from_record: int = Query(1),
    to_record: int = Query(5000)
):
    from infras.primary_db.services.product_export_service import generate_product_export_file
    payload = {
        "shop_id": shop_id,
        "format": format,
        "query": q,
        "category_id": category_id,
        "unit_id": unit_id,
        "stock_status": stock_status,
        "from_date": from_date,
        "to_date": to_date,
        "from_record": from_record,
        "to_record": to_record
    }
    file_bytes, file_name, content_type, total_count = await generate_product_export_file(payload)
    
    return Response(
        content=file_bytes,
        media_type=content_type,
        headers={
            "Content-Disposition": f"attachment; filename={file_name}",
            "Access-Control-Expose-Headers": "Content-Disposition",
            "X-Total-Count": str(total_count)
        }
    )

