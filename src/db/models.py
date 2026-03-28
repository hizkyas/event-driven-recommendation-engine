from sqlalchemy import Column, Integer, String
from sqlalchemy.orm import declarative_base

Base = declarative_base()

class TrendingItem(Base):
    __tablename__ = "trending_items"

    item_id = Column(String, primary_key=True, index=True)
    total_clicks = Column(Integer, nullable=False, default=0)
