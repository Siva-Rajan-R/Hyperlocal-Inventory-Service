import os
from dotenv import load_dotenv
load_dotenv()
from arq.connections import RedisSettings
from infras.primary_db.services.product_export_service import process_product_export

redis_url = os.getenv("PLATFORM_REDIS_URL") or "redis://localhost:6379"
redis_settings = RedisSettings.from_dsn(redis_url)

async def export_products_task(ctx, payload: dict):
    return await process_product_export(payload)

async def startup(ctx):
    pass

async def shutdown(ctx):
    pass

class WorkerSettings:
    queue_name = "product_export_queue"
    redis_settings = redis_settings
    functions = [export_products_task]
    on_startup = startup
    on_shutdown = shutdown
