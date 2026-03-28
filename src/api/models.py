from pydantic import BaseModel, Field

class UserClick(BaseModel):
    user_id: str = Field(..., description="Unique identifier for the user.")
    item_id: str = Field(..., description="Unique identifier for the item clicked.")
    timestamp: int = Field(..., description="Unix timestamp of the click event.")

class ClickResponse(BaseModel):
    status: str
    message: str
    item_id: str
