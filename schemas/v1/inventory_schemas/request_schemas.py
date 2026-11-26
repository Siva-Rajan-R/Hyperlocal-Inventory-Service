from pydantic import BaseModel
from datetime import date
from typing import Optional,List,Dict


# STOCKS
class CreateInventoryStockSchema(BaseModel):
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    physical_stocks:float
    reserved_stocks:Optional[float]=None


class UpdateInventoryStockSchema(BaseModel):
    id:str
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    physical_stocks:Optional[float]=None
    reserved_stocks:Optional[float]=None




# PRICING
class CreateInventoryPricingSchema(BaseModel):
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    buy_price:float
    sell_price:float
    online_sell_price:float = 0.0

class UpdateInventoryPricingSchema(BaseModel):
    id:str
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    buy_price:float
    sell_price:float
    online_sell_price:Optional[float]=None




# STORAGE LOCATION
class CreateInventoryStorageLocationSchema(BaseModel):
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    name:str

class UpdateInventoryStorageLocationSchema(BaseModel):
    id:str
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    name:Optional[str]=None


# REORDER POINT
class CreateInventoryReorderPointSchema(BaseModel):
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    reorder_point:float
    online_reorder_point:float = 0.0

class UpdateInventoryReorderPointSchema(BaseModel):
    id:str
    shop_id:str
    product_id:str
    variant_id:Optional[str]=None
    batch_id:Optional[str]=None
    reorder_point:Optional[float]=None
    online_reorder_point:Optional[float]=None





class VerifyInventoryCombinedSchema(BaseModel):
    stocks: List[str] = []
    pricings: List[str] = []
    storage_locations: List[str] = []
    reorder_points: List[str] = []

from datetime import datetime



class SerialnoInfosProdInvType(BaseModel):
    id:Optional[str]=None
    name:Optional[str]=None


class ReserveInventorySchema(BaseModel):
    session_id: str
    product_id: str
    variant_id: Optional[str] = None
    batch_id: Optional[str] = None
    serialno_infos:Optional[List[SerialnoInfosProdInvType]]=None
    shop_id: str
    qty: float
    expires_at: datetime

class ReleaseInventorySchema(BaseModel):
    session_id: str

class CommitInventorySchema(BaseModel):
    session_id: str
    entity_name: str
    entity_id: Optional[str] = None
    record_stock: bool = False
    added_by: Optional[str] = None
    accepted_by: Optional[str] = None
    executed_by: Optional[str] = None
    user_id: Optional[str] = None
    user_name: Optional[str] = None
    user_email: Optional[str] = None
    user_role: Optional[str] = None
    user_info: Optional[dict] = None
    user_infos: Optional[dict] = None

class ReleaseItemInventorySchema(BaseModel):
    session_id: str
    product_id: str
    variant_id: Optional[str] = None
    batch_id: Optional[str] = None
