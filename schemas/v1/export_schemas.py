from pydantic import BaseModel, Field
from typing import Optional, Literal, List

class ExportDataRequestSchema(BaseModel):
    shop_id: str
    from_record: Optional[int] = Field(default=1, ge=1, description="Starting record index (1-indexed)")
    to_record: Optional[int] = Field(default=1000, ge=1, description="Ending record index (1-indexed)")
    format: Optional[Literal["csv", "xlsx"]] = Field(default="xlsx", description="File format: csv or xlsx")
    query: Optional[str] = Field(default=None, description="Search term filter")
    from_date: Optional[str] = Field(default=None, description="Start date (YYYY-MM-DD)")
    to_date: Optional[str] = Field(default=None, description="End date (YYYY-MM-DD)")
    category_id: Optional[str] = Field(default=None, description="Category filter")
    unit_id: Optional[str] = Field(default=None, description="Unit filter")
    stock_status: Optional[str] = Field(default=None, description="Stock status filter (in_stock, low_stock, out_of_stock)")
    is_active: Optional[bool] = Field(default=None, description="Active status filter")
    have_tracking: Optional[bool] = Field(default=None, description="Inventory tracking filter")
    user_id: Optional[str] = Field(default=None, description="Requesting User ID for notification")
    product_ids: Optional[List[str]] = Field(default=None, description="Specific product IDs to export")

class ExportJobResponseSchema(BaseModel):
    job_id: str
    entity: str = "PRODUCT"
    status: str = "QUEUED"
    message: str = "Product export job scheduled successfully in the background"

class ExportStatusResponseSchema(BaseModel):
    job_id: str
    entity: str = "PRODUCT"
    status: str  # QUEUED, IN_PROGRESS, COMPLETED, FAILED
    download_url: Optional[str] = None
    file_name: Optional[str] = None
    total_records: Optional[int] = 0
    created_at: Optional[str] = None
    completed_at: Optional[str] = None
    error: Optional[str] = None
