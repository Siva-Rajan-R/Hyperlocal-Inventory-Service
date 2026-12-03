from typing import Optional, List
from icecream import ic
from core.configs.settings_config import SETTINGS


async def emit_notification(
    title: str,
    message: str,
    type: str = "info",  # info, error, warning, announcement
    user_id: Optional[str] = None,
    user_ids: Optional[List[str]] = None,
    target_type: str = "particular",  # all, particular
    additional_metadata: Optional[dict] = None
):
    try:
        from messaging.main import RabbitMQMessagingConfig
        env_val = str(getattr(SETTINGS.ENVIRONMENT, "value", SETTINGS.ENVIRONMENT)).lower()
        meta = dict(additional_metadata) if isinstance(additional_metadata, dict) else {}
        if not meta.get("environment"):
            meta["environment"] = env_val

        rabbitmq_msg_obj = RabbitMQMessagingConfig()
        payload = {
            "title": title,
            "message": message,
            "type": type,
            "user_id": user_id,
            "user_ids": user_ids,
            "target_type": target_type,
            "environment": env_val,
            "additional_metadata": meta,
        }
        published = await rabbitmq_msg_obj.publish_event(
            routing_key="notifications.service.routing.key",
            exchange_name="notifications.service.exchange",
            payload=payload,
            headers={}
        )
        if published:
            ic(f"Notification event emitted successfully: {title} (env={env_val})")
        else:
            ic(f"Notification event publish skipped: {title} (env={env_val})")
    except Exception as e:
        ic(f"Failed to emit notification event '{title}': {e}")
