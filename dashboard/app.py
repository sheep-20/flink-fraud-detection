"""
实时电商数据分析Dashboard
从Redis读取实时数据并可视化展示
"""
from flask import Flask, render_template, jsonify
from flask_socketio import SocketIO, emit
import redis
import json
import threading
import time
from datetime import datetime

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secret!'
socketio = SocketIO(app, cors_allowed_origins="*")

# 连接Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

def fetch_realtime_data():
    """获取实时数据"""
    data = {
        'timestamp': datetime.now().isoformat(),
        'fraud_alerts': [],
        'metrics': {}
    }
    
    try:
        # 获取最近的告警
        alert_keys = r.lrange('fraud:alerts:list', 0, 10)
        alerts = []
        for key in alert_keys:
            alert_data = r.get(key)
            if alert_data:
                alerts.append(json.loads(alert_data))
        data['fraud_alerts'] = alerts
    except Exception as e:
        print(f"Error fetching data: {e}")
    
    return data

@app.route('/')
def index():
    """主页面"""
    return render_template('dashboard.html')

@app.route('/api/alerts')
def get_alerts():
    """获取告警列表API"""
    alert_keys = r.lrange('fraud:alerts:list', 0, 20)
    alerts = []
    for key in alert_keys:
        alert_data = r.get(key)
        if alert_data:
            alerts.append(json.loads(alert_data))
    
    return jsonify({
        'count': len(alerts),
        'alerts': alerts
    })

@app.route('/api/metrics')
def get_metrics():
    """获取实时指标API"""
    # 模拟实时指标
    metrics = {
        'timestamp': datetime.now().isoformat(),
        'total_events': r.get('metrics:total_events') or '0',
        'fraud_count': r.llen('fraud:alerts:list'),
        'active_users': r.scard('metrics:active_users') or 0,
        'total_revenue': r.get('metrics:total_revenue') or '0.0'
    }
    return jsonify(metrics)

@socketio.on('connect')
def handle_connect():
    """WebSocket连接"""
    print('Client connected')
    emit('connected', {'data': 'Connected to real-time dashboard'})

@socketio.on('disconnect')
def handle_disconnect():
    """WebSocket断开"""
    print('Client disconnected')

def background_task():
    """后台任务 - 定时推送实时数据"""
    while True:
        try:
            data = fetch_realtime_data()
            socketio.emit('realtime_update', data)
            time.sleep(2)  # 每2秒推送一次
        except Exception as e:
            print(f"Background task error: {e}")
            time.sleep(5)

if __name__ == '__main__':
    print("🚀 Starting Dashboard Server...")
    print("📊 Open http://localhost:8082 in your browser")
    
    # 启动后台任务
    socketio.start_background_task(background_task)
    
    # 运行Flask应用
    socketio.run(app, host='0.0.0.0', port=8082, debug=False)

