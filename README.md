# 工业传感器模拟系统

基于 Go 语言的工业传感器模拟系统，包含 1000 个传感器节点、MQTT 消息队列、网关服务和 InfluxDB 时序数据库。

## 系统架构

```
传感器节点 (1000个)
    |
    |  MQTT + Protobuf
    v
Mosquitto MQTT Broker
    |
    |  订阅主题
    v
网关服务 (聚合计算)
    |
    |  写入时序数据
    v
InfluxDB
```

## 组件说明

### 1. 传感器模拟器 (`cmd/sensor-simulator`)
- 模拟 1000 个工业传感器节点
- 每 5 秒发送一次遥测数据
- 使用 Protobuf 序列化数据
- 发送到 MQTT 主题: `sensors/{sensor_id}/telemetry`

### 2. 网关服务 (`cmd/gateway`)
- 订阅所有传感器的 MQTT 主题
- 每分钟计算一次平均值
- 将聚合结果写入 InfluxDB

### 3. 遥测数据字段
- `temperature`: 温度 (°C)
- `humidity`: 湿度 (%)
- `pressure`: 气压 (hPa)
- `vibration`: 振动强度
- `battery_level`: 电池电量 (%)

## 快速开始

### 使用 Docker Compose

```bash
# 启动所有服务
docker-compose up -d

# 查看日志
docker-compose logs -f gateway

# 停止服务
docker-compose down
```

### 本地运行

```bash
# 编译所有组件
make build

# 启动网关服务
make run-gateway

# 启动传感器模拟器（另一个终端）
make run-simulator
```

## 访问 InfluxDB UI

- 地址: http://localhost:8086
- 用户名: admin
- 密码: admin12345
- 组织: k12
- 桶: sensor_data

## 项目结构

```
k12/
├── cmd/
│   ├── sensor-simulator/  # 传感器模拟器
│   └── gateway/           # 网关服务
├── proto/                 # Protobuf 定义
├── config/                # 配置文件
├── docker-compose.yml
├── Dockerfile.gateway
├── Dockerfile.simulator
├── Makefile
└── go.mod
```
