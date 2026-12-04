import asyncio
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from icecream import ic
from sqlalchemy import func, select

from core.utils.stock_out_tracker import (
    INACTIVATED_REASON_90_DAYS,
    OUT_OF_STOCK_INACTIVATION_DAYS,
)
from helpers.emit_notification import emit_notification
from infras.primary_db.main import AsyncInventoryLocalSession
from infras.primary_db.models.inventory_model import InventoryStocks
from infras.primary_db.models.product_model import Products
from infras.read_db.repos.prod_inv_repo import ProdInvReadDbRepo


async def run_out_of_stock_inactivation_sweep() -> dict:
    """Backfill missing out_of_stock_since timestamps and auto-inactivate items out of stock >= 90 days."""
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(days=OUT_OF_STOCK_INACTIVATION_DAYS)

    backfilled_count = 0
    inactivated_count = 0
    touched_by_shop: dict[str, set[str]] = defaultdict(set)
    inactivated_by_shop: dict[str, list[str]] = defaultdict(list)

    async with AsyncInventoryLocalSession() as session:
        stock_agg = (
            select(
                InventoryStocks.product_id.label("product_id"),
                func.coalesce(func.sum(InventoryStocks.available_stocks), 0.0).label("total_avail"),
                func.max(InventoryStocks.updated_at).label("last_stock_updated_at"),
            )
            .group_by(InventoryStocks.product_id)
            .subquery()
        )

        # Step A: Backfill missing out_of_stock_since for active tracked items with <= 0 available stock.
        backfill_stmt = (
            select(Products, stock_agg.c.last_stock_updated_at)
            .outerjoin(stock_agg, Products.id == stock_agg.c.product_id)
            .where(
                Products.have_tracking == True,
                Products.is_active == True,
                Products.out_of_stock_since.is_(None),
                func.coalesce(stock_agg.c.total_avail, 0.0) <= 0,
            )
        )
        backfill_rows = (await session.execute(backfill_stmt)).all()
        for product, last_stock_updated_at in backfill_rows:
            product.out_of_stock_since = (
                last_stock_updated_at
                or product.updated_at
                or product.created_at
                or now_utc
            )
            touched_by_shop[product.shop_id].add(product.id)
            backfilled_count += 1

        if backfilled_count:
            await session.flush()

        # Step B: Auto-inactivate active tracked items out of stock for >= 90 days.
        inactivate_stmt = (
            select(Products)
            .outerjoin(stock_agg, Products.id == stock_agg.c.product_id)
            .where(
                Products.have_tracking == True,
                Products.is_active == True,
                Products.out_of_stock_since.is_not(None),
                Products.out_of_stock_since <= cutoff,
                func.coalesce(stock_agg.c.total_avail, 0.0) <= 0,
            )
        )
        stale_products = (await session.execute(inactivate_stmt)).scalars().all()
        for product in stale_products:
            product.is_active = False
            product.auto_inactivated_at = now_utc
            product.inactivated_reason = INACTIVATED_REASON_90_DAYS
            touched_by_shop[product.shop_id].add(product.id)
            inactivated_by_shop[product.shop_id].append(product.name or product.sku or product.id)
            inactivated_count += 1

        if backfilled_count or inactivated_count:
            await session.commit()

        # Sync affected products to Mongo Read DB per shop.
        for shop_id, pids in touched_by_shop.items():
            if not pids:
                continue
            try:
                await ProdInvReadDbRepo.add_updatereaddb(
                    shop_id=shop_id,
                    product_ids=list(pids),
                    session=session,
                )
            except Exception as sync_err:
                ic(f"Error syncing Read DB in run_out_of_stock_inactivation_sweep for shop {shop_id}: {sync_err}")

    # Notify each shop whose products were auto-inactivated.
    for shop_id, names in inactivated_by_shop.items():
        if not names:
            continue
        preview = ", ".join(names[:5])
        if len(names) > 5:
            preview += f" (+{len(names) - 5} more)"
        await emit_notification(
            title="Products Auto-Inactivated (90 Days Out of Stock)",
            message=f"{len(names)} product(s) were automatically inactivated after {OUT_OF_STOCK_INACTIVATION_DAYS} days out of stock: {preview}",
            type="warning",
            additional_metadata={
                "shop_id": shop_id,
                "audience": "merchant",
                "target_shop": True,
                "module": "inventory",
                "count": len(names),
                "product_names": names[:20],
                "reason": INACTIVATED_REASON_90_DAYS,
            },
        )

    return {
        "backfilled": backfilled_count,
        "inactivated": inactivated_count,
        "shops_notified": len(inactivated_by_shop),
    }


async def inactivate_stale_out_of_stock_loop(interval_seconds: int = 3600):
    """Background task to periodically run the 90-day out-of-stock auto-inactivation sweep."""
    while True:
        try:
            summary = await run_out_of_stock_inactivation_sweep()
            if summary.get("backfilled") or summary.get("inactivated"):
                print(
                    f"[INVENTORY] Out-of-stock sweep completed: "
                    f"backfilled={summary['backfilled']}, inactivated={summary['inactivated']}, "
                    f"shops_notified={summary['shops_notified']}"
                )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            ic(f"Error in inactivate_stale_out_of_stock_loop: {e}")

        try:
            await asyncio.sleep(interval_seconds)
        except asyncio.CancelledError:
            raise
