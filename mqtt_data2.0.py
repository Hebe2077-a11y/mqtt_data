#!/usr/bin/env python3
"""
基于MQTT的实时生理数据监测系统
从EMQX Broker接收JSON格式的血氧和心率数据，以队列存储并显示实时波动图
"""

import json
import time
import threading
import matplotlib.pyplot as plt
import matplotlib.animation as animation
from collections import deque
from datetime import datetime
import paho.mqtt.client as mqtt
import logging

plt.rcParams['font.sans-serif'] = ['SimHei'] # 用来正常显示中文标签SimHei
plt.rcParams['axes.unicode_minus'] = False # 用来正常显示负号
# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('mqtt_monitor.log')
    ]
)
logger = logging.getLogger(__name__)

class MQTTPhysioMonitor:
    def __init__(self, queue_size=50):
        # MQTT配置
        self.mqtt_config = {
            'broker': 'localhost',      # EMQX服务器地址
            'port': 1883,               # MQTT端口
            'topic': 'sensors',  # 订阅主题
            'client_id': f'physio-monitor-{int(time.time())}',
            'username': None,           # 如果需要认证
            'password': None            # 如果需要认证
        }
        
        # 数据队列配置
        self.queue_size = queue_size
        self.timestamps = deque(maxlen=queue_size)
        self.oxygen_data = deque(maxlen=queue_size)
        self.heart_rate_data = deque(maxlen=queue_size)
        self.data_lock = threading.Lock()
        
        # MQTT客户端
        self.mqtt_client = None
        self.connected = False
        
        # 图表初始化
        self.fig, (self.ax1, self.ax2) = plt.subplots(2, 1, figsize=(12, 8))
        self.setup_chart()
        
        # 动画对象
        self.ani = None
        
    def setup_chart(self):
        """初始化图表设置"""
        # 血氧饱和度图表
        self.ax1.set_title('实时血氧饱和度监测 - 等待数据...', fontsize=14, fontweight='bold')
        self.ax1.set_ylabel('血氧饱和度 (%)', fontsize=12)
        self.ax1.set_ylim(90, 100)
        self.ax1.grid(True, alpha=0.3)
        self.ax1.set_facecolor('#f8f9fa')
        self.line1, = self.ax1.plot([], [], 'r-', linewidth=2, label='血氧饱和度')
        self.ax1.legend(loc='upper right')
        
        # 心率图表
        self.ax2.set_title('实时心率监测 - 等待数据...', fontsize=14, fontweight='bold')
        self.ax2.set_ylabel('心率 (bpm)', fontsize=12)
        self.ax2.set_xlabel('时间 (秒)', fontsize=12)
        self.ax2.set_ylim(60, 120)
        self.ax2.grid(True, alpha=0.3)
        self.ax2.set_facecolor('#f8f9fa')
        self.line2, = self.ax2.plot([], [], 'b-', linewidth=2, label='心率')
        self.ax2.legend(loc='upper right')
        
        plt.tight_layout()
    
    def on_mqtt_connect(self, client, userdata, flags, rc):
        """MQTT连接回调函数"""
        if rc == 0:
            self.connected = True
            logger.info(f"成功连接到MQTT Broker: {self.mqtt_config['broker']}")
            # 订阅主题
            client.subscribe(self.mqtt_config['topic'])
            logger.info(f"已订阅主题: {self.mqtt_config['topic']}")
        else:
            logger.error(f"连接失败，返回码: {rc}")
            self.connected = False
    
    def on_mqtt_message(self, client, userdata, msg):
        """MQTT消息回调函数"""
        try:
            # 解析JSON数据
            payload = msg.payload.decode('utf-8')
            data = json.loads(payload)
            
            # 验证数据格式
            if not all(key in data for key in ['oxygen_saturation', 'heart_rate']):
                logger.warning(f"数据格式错误，缺少必要字段: {data}")
                return
            
            oxygen = float(data['oxygen_saturation'])
            heart_rate = float(data['heart_rate'])
            timestamp = datetime.now()
            
            # 线程安全地添加数据到队列
            with self.data_lock:
                self.timestamps.append(timestamp)
                self.oxygen_data.append(oxygen)
                self.heart_rate_data.append(heart_rate)
            
            logger.info(f"收到数据: {timestamp.strftime('%H:%M:%S')} - "
                       f"血氧: {oxygen}%, 心率: {heart_rate}bpm, "
                       f"队列: {len(self.timestamps)}/{self.queue_size}")
            
        except json.JSONDecodeError as e:
            logger.error(f"JSON解析错误: {e}, 原始数据: {msg.payload}")
        except ValueError as e:
            logger.error(f"数据值错误: {e}, 数据: {data}")
        except Exception as e:
            logger.error(f"处理消息时发生错误: {e}")
    
    def on_mqtt_disconnect(self, client, userdata, rc):
        """MQTT断开连接回调函数"""
        self.connected = False
        if rc != 0:
            logger.warning("意外断开连接，尝试重连...")
            try:
                self.connect_mqtt()
            except Exception as e:
                logger.error(f"重连失败: {e}")
    
    def connect_mqtt(self):
        """连接到MQTT Broker"""
        try:
            self.mqtt_client = mqtt.Client(
                client_id=self.mqtt_config['client_id'],
                protocol=mqtt.MQTTv311
            )
            
            # 设置回调函数
            self.mqtt_client.on_connect = self.on_mqtt_connect
            self.mqtt_client.on_message = self.on_mqtt_message
            self.mqtt_client.on_disconnect = self.on_mqtt_disconnect
            
            # 设置认证（如果需要）
            if self.mqtt_config['username'] and self.mqtt_config['password']:
                self.mqtt_client.username_pw_set(
                    self.mqtt_config['username'],
                    self.mqtt_config['password']
                )
            
            # 连接到Broker
            self.mqtt_client.connect(
                self.mqtt_config['broker'],
                self.mqtt_config['port'],
                60
            )
            
            # 启动MQTT网络循环
            self.mqtt_client.loop_start()
            logger.info("MQTT客户端已启动")
            
        except Exception as e:
            logger.error(f"连接MQTT Broker失败: {e}")
            raise
    
    def update_plot(self, frame):
        """更新图表数据"""
        with self.data_lock:
            # 获取当前数据
            timestamps = list(self.timestamps)
            oxygen_values = list(self.oxygen_data)
            heart_rate_values = list(self.heart_rate_data)
        
        if timestamps:
            # 转换为相对时间（秒）
            time_diffs = [(ts - timestamps[0]).total_seconds() for ts in timestamps]
            
            # 更新血氧图表
            self.line1.set_data(time_diffs, oxygen_values)
            self.ax1.set_xlim(0, max(time_diffs) if time_diffs else 10)
            
            # 更新心率图表
            self.line2.set_data(time_diffs, heart_rate_values)
            self.ax2.set_xlim(0, max(time_diffs) if time_diffs else 10)
            
            # 实时更新标题显示最新数据
            if oxygen_values and heart_rate_values:
                self.ax1.set_title(f'实时血氧饱和度监测 - 当前: {oxygen_values[-1]:.1f}%', 
                                  fontsize=14, fontweight='bold')
                self.ax2.set_title(f'实时心率监测 - 当前: {heart_rate_values[-1]:.0f}bpm', 
                                  fontsize=14, fontweight='bold')
        
        return self.line1, self.line2
    
    def start_monitoring(self):
        """启动实时监控"""
        logger.info("启动生理数据实时监控...")
        
        # 连接到MQTT Broker
        self.connect_mqtt()
        
        # 创建动画
        self.ani = animation.FuncAnimation(
            self.fig, 
            self.update_plot, 
            interval=1000,  # 每秒更新一次
            blit=True,
            cache_frame_data=False
        )
        
        # 显示图表
        plt.show()
    
    def stop_monitoring(self):
        """停止监控"""
        if self.mqtt_client:
            self.mqtt_client.loop_stop()
            self.mqtt_client.disconnect()
            logger.info("MQTT客户端已停止")
        
        if self.ani:
            self.ani.event_source.stop()
            logger.info("动画已停止")
    
    def get_current_stats(self):
        """获取当前统计信息"""
        with self.data_lock:
            stats = {
                'total_points': len(self.timestamps),
                'latest_oxygen': self.oxygen_data[-1] if self.oxygen_data else None,
                'latest_heart_rate': self.heart_rate_data[-1] if self.heart_rate_data else None,
                'timestamps': [ts.strftime('%H:%M:%S') for ts in self.timestamps],
                'connected': self.connected
            }
        return stats

def print_stats_periodically(monitor):
    """定期打印统计信息"""
    while True:
        stats = monitor.get_current_stats()
        print(f"\n=== 系统状态 ===")
        print(f"MQTT连接: {'已连接' if stats['connected'] else '断开'}")
        print(f"数据点数: {stats['total_points']}")
        if stats['latest_oxygen'] and stats['latest_heart_rate']:
            print(f"最新数据: 血氧 {stats['latest_oxygen']}%, 心率 {stats['latest_heart_rate']}bpm")
        print("=" * 20)
        time.sleep(10)

def main():
    """主函数"""
    print("=" * 60)
    print("基于MQTT的实时生理数据监测系统")
    print("=" * 60)
    print("配置信息:")
    print(f"  MQTT Broker: localhost:1883")
    print(f"  订阅主题: sensors/physio")
    print(f"  数据队列大小: 50")
    print("=" * 60)
    
    try:
        # 创建监控器
        monitor = MQTTPhysioMonitor(queue_size=50)
        
        # 启动统计信息线程
        stats_thread = threading.Thread(target=print_stats_periodically, args=(monitor,))
        stats_thread.daemon = True
        stats_thread.start()
        
        # 启动监控
        monitor.start_monitoring()
        
    except KeyboardInterrupt:
        print("\n用户中断程序")
    except Exception as e:
        logger.error(f"程序运行错误: {e}")
        print(f"错误: {e}")
    finally:
        monitor.stop_monitoring()
        print("程序已正常退出")

if __name__ == "__main__":
    main()