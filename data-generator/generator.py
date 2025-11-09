"""
电商用户行为数据实时生成器
模拟真实用户行为并发送到Kafka
"""
import time
import random
import json
from datetime import datetime, timedelta
from typing import List
from kafka import KafkaProducer
from models import UserBehavior, UserProfile, PRODUCTS, PROVINCES, ACTIONS, DEVICE_TYPES


class UserBehaviorGenerator:
    """用户行为数据生成器"""
    
    def __init__(self, kafka_bootstrap: str = "localhost:9093", topic: str = "user-behavior"):
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode('utf-8'),
            acks='all',  # 确保消息送达
            retries=3,
            request_timeout_ms=30000,  # 请求超时 30 秒
            api_version=(0, 10, 1),  # 明确指定 API 版本，避免自动检测失败
            connections_max_idle_ms=540000  # 连接空闲超时
        )
        self.topic = topic
        self.users = {}  # 用户池
        self.sessions = {}  # 会话池
        
    def create_user_profile(self, user_id: str) -> UserProfile:
        """创建用户画像"""
        user_type = random.choices(
            ['normal', 'premium', 'fraud'],
            weights=[0.85, 0.10, 0.05]  # 5%用户是异常用户
        )[0]
        
        # 根据用户类型设置不同的行为特征
        if user_type == 'fraud':
            total_orders = random.randint(50, 200)  # 异常用户订单很多
            risk_score = random.uniform(0.7, 1.0)
        elif user_type == 'premium':
            total_orders = random.randint(20, 50)
            risk_score = random.uniform(0.0, 0.2)
        else:
            total_orders = random.randint(1, 15)
            risk_score = random.uniform(0.0, 0.3)
            
        return UserProfile(
            user_id=user_id,
            user_type=user_type,
            registration_time=datetime.now() - timedelta(days=random.randint(1, 365)),
            total_orders=total_orders,
            total_amount=total_orders * random.uniform(100, 1000),
            preferred_categories=random.sample([p['category'] for p in PRODUCTS], k=random.randint(1, 3)),
            risk_score=risk_score
        )
    
    def generate_behavior(self, user: UserProfile, timestamp: datetime) -> UserBehavior:
        """生成用户行为"""
        # 为异常用户生成异常行为
        if user.user_type == 'fraud':
            # 异常用户：短时间内大量下单
            action = random.choices(
                ACTIONS,
                weights=[0.2, 0.1, 0.5, 0.15, 0.05]  # 50%概率下单
            )[0]
        else:
            # 正常用户行为分布
            action = random.choices(
                ACTIONS,
                weights=[0.60, 0.15, 0.10, 0.10, 0.05]
            )[0]
        
        # 生成会话ID（如果不存在则创建新会话）
        session_id = f"{user.user_id}_session_{random.randint(1, 5)}"
        
        # 选择商品
        if user.user_type == 'fraud':
            # 异常用户选择高价值商品
            product = random.choice([p for p in PRODUCTS if p['price'] > 500])
        else:
            product = random.choice(PRODUCTS)
        
        # 生成行为事件
        behavior = UserBehavior(
            timestamp=timestamp,
            user_id=user.user_id,
            session_id=session_id,
            action=action,
            product_id=product['id'],
            product_category=product['category'],
            price=product['price'],
            ip_address=self._generate_ip(),
            device_type=random.choice(DEVICE_TYPES),
            province=random.choice(PROVINCES),
            city=f"{random.choice(PROVINCES)}市"
        )
        
        return behavior
    
    def _generate_ip(self) -> str:
        """生成IP地址"""
        return f"{random.randint(1, 223)}.{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}"
    
    def generate_fraud_cluster(self, num_users: int = 5, behaviors_per_user: int = 20):
        """生成团伙欺诈：多个用户使用相同IP短时间内大量下单"""
        shared_ip = self._generate_ip()
        print(f"🔥 生成团伙欺诈行为，共享IP: {shared_ip}")
        
        for _ in range(num_users):
            user_id = f"fraud_user_{random.randint(10000, 99999)}"
            user = self.create_user_profile(user_id)
            self.users[user_id] = user
            
            timestamp = datetime.now()
            for _ in range(behaviors_per_user):
                behavior = self.generate_behavior(user, timestamp)
                behavior.ip_address = shared_ip  # 关键：使用共享IP
                behavior.action = "order"  # 全部是下单行为
                
                # 发送到Kafka
                self.send_behavior(behavior)
                timestamp += timedelta(seconds=random.randint(1, 5))
    
    def send_behavior(self, behavior: UserBehavior):
        """发送行为数据到Kafka"""
        data = behavior.model_dump()
        data['timestamp'] = behavior.timestamp.isoformat()
        
        # 添加延迟
        time.sleep(0.01)  # 每10ms发送一条
        
        self.producer.send(self.topic, value=data)
    
    def run(self, duration_minutes: int = 60, events_per_second: int = 10):
        """运行数据生成器"""
        print(f"🚀 启动数据生成器")
        print(f"   - 持续时间: {duration_minutes} 分钟")
        print(f"   - 生成速率: {events_per_second} 事件/秒")
        print(f"   - 目标Topic: {self.topic}")
        
        start_time = time.time()
        end_time = start_time + duration_minutes * 60
        event_count = 0
        
        # 创建初始用户池
        for i in range(100):
            user_id = f"user_{i:04d}"
            self.users[user_id] = self.create_user_profile(user_id)
        
        # 每秒生成团伙欺诈数据
        fraud_cluster_interval = 30  # 每30秒生成一次团伙欺诈
        last_fraud_cluster = time.time()
        
        try:
            while time.time() < end_time:
                # 随机选择用户或创建新用户
                if random.random() < 0.7:
                    user = random.choice(list(self.users.values()))
                else:
                    user_id = f"user_{random.randint(1000, 9999)}"
                    user = self.create_user_profile(user_id)
                    self.users[user_id] = user
                
                # 生成行为事件
                behavior = self.generate_behavior(user, datetime.now())
                self.send_behavior(behavior)
                event_count += 1
                
                # 每30秒生成一次团伙欺诈
                if time.time() - last_fraud_cluster >= fraud_cluster_interval:
                    self.generate_fraud_cluster(
                        num_users=random.randint(3, 8),
                        behaviors_per_user=random.randint(15, 30)
                    )
                    last_fraud_cluster = time.time()
                
                # 控制生成速率
                time.sleep(1.0 / events_per_second)
                
                if event_count % 100 == 0:
                    elapsed = time.time() - start_time
                    rate = event_count / elapsed
                    print(f"⏱️  已生成 {event_count} 条事件，速率: {rate:.2f} 事件/秒")
        
        except KeyboardInterrupt:
            print("\n⏹️  用户中断生成器")
        
        finally:
            self.producer.flush()
            self.producer.close()
            elapsed = time.time() - start_time
            print(f"\n✅ 生成完成!")
            print(f"   - 总事件数: {event_count}")
            print(f"   - 总耗时: {elapsed:.2f} 秒")
            print(f"   - 平均速率: {event_count/elapsed:.2f} 事件/秒")


def main():
    """主函数"""
    generator = UserBehaviorGenerator()
    
    # 配置参数
    duration = 30  # 运行30分钟
    events_per_second = 20  # 每秒20个事件
    
    try:
        generator.run(duration_minutes=duration, events_per_second=events_per_second)
    except Exception as e:
        print(f"❌ 发生错误: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()




