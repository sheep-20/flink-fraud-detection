"""
用户行为数据模型
"""
from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel
import json
import random


class UserBehavior(BaseModel):
    """用户行为事件"""
    timestamp: datetime
    user_id: str
    session_id: str
    action: str  # view, add_cart, order, pay, cancel
    product_id: str
    product_category: str
    price: float
    ip_address: str
    device_type: str
    province: str
    city: str
    
    def to_json(self) -> str:
        """转换为JSON字符串"""
        data = self.model_dump()
        data['timestamp'] = self.timestamp.isoformat()
        return json.dumps(data, ensure_ascii=False)


class UserProfile(BaseModel):
    """用户画像"""
    user_id: str
    user_type: str  # normal, premium, fraud
    registration_time: datetime
    total_orders: int
    total_amount: float
    preferred_categories: List[str]
    risk_score: float  # 0-1, 欺诈风险评分
    
    
# 模拟数据生成配置
PRODUCTS = [
    {"id": "P001", "name": "iPhone 15", "category": "electronics", "price": 8999.0},
    {"id": "P002", "name": "MacBook Pro", "category": "electronics", "price": 12999.0},
    {"id": "P003", "name": "无线耳机", "category": "electronics", "price": 299.0},
    {"id": "P004", "name": "运动鞋", "category": "sports", "price": 599.0},
    {"id": "P005", "name": "羽绒服", "category": "clothing", "price": 899.0},
    {"id": "P006", "name": "护肤套装", "category": "beauty", "price": 1299.0},
    {"id": "P007", "name": "零食大礼包", "category": "food", "price": 199.0},
    {"id": "P008", "name": "智能手环", "category": "electronics", "price": 399.0},
    {"id": "P009", "name": "瑜伽垫", "category": "sports", "price": 89.0},
    {"id": "P010", "name": "咖啡机", "category": "appliances", "price": 899.0},
]

PROVINCES = [
    "北京", "上海", "广东", "浙江", "江苏", "四川", "湖北", "湖南",
    "山东", "河南", "福建", "安徽", "江西", "辽宁", "陕西", "河北"
]

ACTIONS = ["view", "add_cart", "order", "pay", "cancel"]
DEVICE_TYPES = ["desktop", "mobile", "tablet"]




