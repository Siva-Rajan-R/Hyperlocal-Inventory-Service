from datetime import datetime, timezone
from typing import Iterable, List

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from infras.primary_db.models.inventory_model import InventoryStocks
from infras.primary_db.models.product_model import Products

OUT_OF_STOCK_INACTIVATION_DAYS = 90
INACTIVATED_REASON_90_DAYS = "OUT_OF_STOCK_90_DAYS"


async def sync_products_stock_out_state(
    session: AsyncSession,
    product_ids: Iterable[str],
    reactivate_when_in_stock: bool = True,
) -> List[str]:
    """Synchronize out_of_stock_since and reactivation state for affected products.

    Tracked products hitting <= 0 available stock keep their active status and receive
    an out_of_stock_since timestamp (if active and not already set). Products returning
    to > 0 stock clear out_of_stock_since and optionally reactivate.
    """
    unique_ids = list(dict.fromkeys(str(pid) for pid in (product_ids or []) if pid))
    if not unique_ids:
        return []

    # Flush pending ORM/DML stock mutations before aggregating available_stocks.
    await session.flush()

    prod_stmt = select(Products).where(Products.id.in_(unique_ids))
    products = (await session.execute(prod_stmt)).scalars().all()
    if not products:
        return []

    stock_stmt = (
        select(
            InventoryStocks.product_id,
            func.coalesce(func.sum(InventoryStocks.available_stocks), 0.0),
        )
        .where(InventoryStocks.product_id.in_(unique_ids))
        .group_by(InventoryStocks.product_id)
    )
    stock_rows = (await session.execute(stock_stmt)).all()
    avail_by_product = {row[0]: float(row[1] or 0.0) for row in stock_rows}

    now_utc = datetime.now(timezone.utc)
    modified_ids: List[str] = []

    for product in products:
        if not product.have_tracking:
            if product.out_of_stock_since is not None:
                product.out_of_stock_since = None
                modified_ids.append(product.id)
            continue

        total_avail = avail_by_product.get(product.id, 0.0)
        if total_avail <= 0:
            # Never deactivate immediately on zero stock; only start the 90-day clock.
            if product.is_active is True and product.out_of_stock_since is None:
                product.out_of_stock_since = now_utc
                modified_ids.append(product.id)
        else:
            changed = False
            if product.out_of_stock_since is not None:
                product.out_of_stock_since = None
                changed = True
            if reactivate_when_in_stock and product.is_active is False:
                product.is_active = True
                product.auto_inactivated_at = None
                product.inactivated_reason = None
                changed = True
            if changed:
                modified_ids.append(product.id)

    if modified_ids:
        await session.flush()

    return modified_ids
