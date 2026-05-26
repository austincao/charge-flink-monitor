# 充电桩实时监控 — Flink 实时计算教程

> 基于 `charge-flink-monitor` 工程，从零到一理解 Flink 在真实业务场景中的完整应用。

---

## 目录

1. [工程概述](#1-工程概述)
2. [数据链路全景](#2-数据链路全景)
3. [技术栈与架构](#3-技术栈与架构)
4. [环境搭建与启动](#4-环境搭建与启动)
5. [核心模块详解](#5-核心模块详解)
6. [Flink 核心概念对照](#6-flink-核心概念对照)
7. [数据模型设计](#7-数据模型设计)
8. [数据库设计](#8-数据库设计)
9. [告警系统设计](#9-告警系统设计)
10. [窗口聚合详解](#10-窗口聚合详解)
11. [前端大盘实现](#11-前端大盘实现)
12. [练习与改造建议](#12-练习与改造建议)
13. [生产化建议](#13-生产化建议)
14. [附录](#附录)

---

## 1. 工程概述

`charge-flink-monitor` 是一个围绕**充电桩实时监控**的 Flink 实战教程工程。它模拟了一个充电 SaaS 平台的实时计算侧最小闭环，目标不是花架子 Demo，而是把 Flink 在业务系统中的常见能力完整串联。

### 核心目标

- 学习 Flink DataStream API 的完整用法
- 理解 Event Time、Watermark、Keyed State、Timer、Window 等核心概念
- 掌握从数据模拟 → 实时计算 → 存储 → 查询 → 展示的全链路
- 理解实时告警系统的实现方式

### 适用人群

- 有后端/SaaS 开发经验，想学习 Flink 的工程师
- 需要了解实时计算在 IoT/物联网场景中应用的开发者
- 希望理解"充电 SaaS 实时计算侧"最小闭环的架构师

---

## 2. 数据链路全景

```
┌─────────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐     ┌─────────┐
│  充电桩模拟器  │────▶│  Kafka   │────▶│  Flink   │────▶│PostgreSQL│────▶│ FastAPI │
│ simulator.py │     │ pile-    │     │ Job      │     │  3 张表   │     │  REST   │
│  (Python)    │     │ telemetry│     │ (Java)   │     │          │     │  API    │
└─────────────┘     └──────────┘     └──────────┘     └──────────┘     └────┬────┘
                                                                          │
                                                                          ▼
                                                                 ┌──────────┐
                                                                 │  Web 大盘  │
                                                                 │ (HTML/JS)│
                                                                 └──────────┘
```

### 链路说明

| 环节 | 技术 | 职责 |
|------|------|------|
| 数据模拟 | Python + kafka-python-ng | 生成多城市、多站点、多充电桩的遥测数据，包含正常/故障/离线/乱序等场景 |
| 消息队列 | Apache Kafka 3.7 | 作为 Flink 的数据源，topic 为 `pile-telemetry` |
| 实时计算 | Apache Flink 1.20.4 (Java 17) | 从 Kafka 消费数据，进行告警检测、窗口聚合，写入 PostgreSQL |
| 存储 | PostgreSQL 16 | 存储桩最新状态、站点分钟聚合、告警事件 |
| 查询 API | FastAPI (Python) | 从 PostgreSQL 查询数据，提供 REST 接口 |
| 前端大盘 | 纯 HTML/CSS/JS + Canvas | 5 秒轮询 API，展示 KPI、趋势图、告警、桩状态墙 |

---

## 3. 技术栈与架构

### 3.1 技术栈清单

| 层级 | 技术 | 版本 | 用途 |
|------|------|------|------|
| 数据模拟 | Python 3.12 | 3.12 | 生成模拟充电桩数据 |
| 消息队列 | Apache Kafka | 3.7.0 | 实时数据管道 |
| 实时计算 | Apache Flink | 1.20.4 | 流式处理引擎 |
| 计算语言 | Java | 17 | Flink 作业开发 |
| 存储 | PostgreSQL | 16 | 结构化数据存储 |
| 查询服务 | FastAPI | 0.115.6 | REST API 服务 |
| 前端 | 原生 HTML/CSS/JS | - | 实时监控大盘 |
| 部署 | Docker Compose | v2 | 一键启动全部服务 |

### 3.2 工程目录结构

```
charge-flink-monitor/
├── api/                          # FastAPI 查询服务
│   ├── Dockerfile
│   ├── main.py                   # API 路由定义
│   └── requirements.txt
├── dashboard/                    # 前端大盘
│   ├── Dockerfile
│   ├── nginx.conf
│   └── static/
│       ├── index.html            # 大盘页面
│       ├── app.js                # 前端逻辑
│       └── styles.css            # 样式
├── flink-job/                    # Flink 实时计算作业
│   ├── Dockerfile
│   ├── pom.xml                   # Maven 依赖
│   ├── submit.sh                 # 作业提交脚本
│   └── src/main/java/com/example/charge/
│       ├── ChargingPileMonitoringJob.java   # 作业入口
│       ├── function/
│       │   ├── AlertDetector.java           # 告警检测器
│       │   ├── StationMetricAccumulator.java # 聚合累加器
│       │   ├── StationMetricAggregate.java  # 窗口聚合函数
│       │   └── StationMetricWindowFunction.java # 窗口输出函数
│       ├── model/
│       │   ├── PileTelemetry.java           # 遥测数据模型
│       │   ├── StationMetric.java           # 站点指标模型
│       │   └── PileAlert.java               # 告警模型
│       ├── serde/
│       │   └── PileTelemetryDeserializationSchema.java # 反序列化
│       └── sink/
│           └── PostgresSinks.java            # JDBC Sink
├── infra/postgres/
│   └── init.sql                  # 数据库初始化脚本
├── simulator/                    # 数据模拟器
│   ├── Dockerfile
│   ├── simulator.py              # 模拟器主逻辑
│   └── requirements.txt
├── docs/
│   ├── learning-guide.md         # 学习指南
│   ├── operations.md             # 运维排错
│   └── tutorial.md               # 本教程
├── docker-compose.yml            # 服务编排
├── Makefile                      # 常用命令封装
└── README.md
```

---

## 4. 环境搭建与启动

### 4.1 前置要求

- Docker（推荐 24+）
- Docker Compose v2
- 建议内存：至少 6 GB

### 4.2 一键启动

```bash
# 构建并启动所有服务
docker compose up --build -d

# 查看服务状态
docker compose ps

# 查看模拟器日志
docker compose logs -f simulator

# 查看 Flink 提交日志
docker compose logs -f flink-submit

# 查看 TaskManager 日志
docker compose logs -f flink-taskmanager
```

### 4.3 访问地址

| 服务 | 地址 | 说明 |
|------|------|------|
| 实时大盘 | http://localhost:3000 | 充电桩监控大屏 |
| API 文档 | http://localhost:8000/docs | FastAPI Swagger UI |
| Flink UI | http://localhost:8082 | 作业、Task、Checkpoint 管理 |
| Kafka UI | http://localhost:8081 | 查看 topic 和消息 |
| PostgreSQL | localhost:5432 | 用户/密码: `flink/flink`，库: `charge_monitor` |

### 4.4 停止与清理

```bash
# 停止所有服务
docker compose down

# 彻底清空数据（包括 PostgreSQL 数据和 Flink checkpoint）
docker compose down -v
```

---

## 5. 核心模块详解

### 5.1 数据模拟器 (simulator/simulator.py)

模拟器是整条数据链路的起点，负责生成逼真的充电桩遥测数据。

**核心设计：**

- **站点模板**：4 个城市（上海、深圳、北京、成都），每城市 12 个充电桩，共 48 个桩
- **状态机**：每个桩有 `IDLE` → `CHARGING` → `IDLE` 的状态流转，以及 `FAULT` 异常状态
- **乱序模拟**：5% 的事件会故意制造 5~20 秒的事件时间回退
- **离线模拟**：部分桩会随机停止上报 45~90 秒
- **异常场景**：低概率生成过温、功率尖峰、充电中低功率、故障码等

**状态流转概率：**

| 当前状态 | 事件 | 概率 |
|----------|------|------|
| IDLE | 开始充电 | 3.5% |
| IDLE | 随机离线 | 0.18% |
| CHARGING | 故障 | 0.6% |
| CHARGING | 充电完成回到 IDLE | 1% |
| CHARGING | 随机离线 | 0.15% |
| FAULT | 恢复为 IDLE | 4% |

### 5.2 Flink 作业入口 (ChargingPileMonitoringJob.java)

这是整个实时计算的核心，定义了完整的数据处理管道。

**处理管道：**

```
Kafka Source → 反序列化 → 事件时间 + Watermark
    ├──▶ PostgreSQL pile_latest (最新状态)
    ├──▶ AlertDetector → PostgreSQL alerts (告警)
    └──▶ 窗口聚合 → PostgreSQL station_minute_metrics (站点指标)
```

**核心配置：**

```java
// 并行度：2
// Checkpoint 间隔：10 秒
// Checkpoint 模式：EXACTLY_ONCE
// Watermark：容忍 10 秒乱序
// 状态后端：hashmap
```

### 5.3 告警检测器 (AlertDetector.java)

这是 Flink **Keyed State + Timer** 的经典应用。

**Keyed State 维护：**

| State 变量 | 类型 | 含义 |
|-----------|------|------|
| `lastSeenTs` | `ValueState<Long>` | 每个桩最后一次上报时间 |
| `lastStationId` | `ValueState<String>` | 每个桩所属站点 |
| `offlineAlertOpen` | `ValueState<Boolean>` | 是否已打开离线告警 |

**五大告警规则：**

| 规则 | 类型 | 默认阈值 | 严重级别 |
|------|------|----------|----------|
| 过温 | `OVER_TEMPERATURE` | ≥ 72°C | MAJOR / CRITICAL (≥82°C) |
| 功率尖峰 | `POWER_SPIKE` | > 160kW | CRITICAL |
| 充电中低功率 | `LOW_POWER_WHARGING` | < 2kW | MINOR |
| 设备故障码 | `FAULT_CODE` | faultCode 非空 | MAJOR |
| 离线上报中断 | `PILE_OFFLINE` | 45 秒无上报 | MAJOR |

**离线检测机制：**

```java
// 每次收到事件，注册一个未来的 event-time timer
ctx.timerService().registerEventTimeTimer(
    event.eventTimeMillis + offlineTimeoutMs
);

// Timer 触发时，检查是否超时且未打开告警
// 如果超时 → 输出 PILE_OFFLINE 告警
// 如果恢复上报 → 输出 PILE_RECOVERY 告警
```

### 5.4 窗口聚合 (StationMetricAggregate + StationMetricWindowFunction)

按站点分组，1 分钟滚动窗口聚合。

**AggregateFunction 三阶段：**

1. **createAccumulator**：创建累加器，包含事件计数、功率/温度统计、每个桩的最新状态
2. **add**：逐条事件累加，更新每个桩的最新状态（按事件时间）
3. **merge**：合并多个子窗口的累加器（用于 Flink 并行窗口合并）

**ProcessWindowFunction 输出：**

从累加器中提取最终指标：

- 事件总数、唯一桩数
- 充电/空闲/故障/离线桩数
- 平均功率、总功率（最新功率和）
- 最高温度、平均温度

### 5.5 JDBC Sink (PostgresSinks.java)

三个 Sink 函数，分别写入三张表：

| Sink | 表 | 写入策略 |
|------|---|----------|
| `pileLatestSink` | `pile_latest` | UPSERT：`ON CONFLICT (pile_id)` 更新，带 `event_ts` 条件保护 |
| `stationMetricSink` | `station_minute_metrics` | UPSERT：`ON CONFLICT (window_start, station_id)` 更新 |
| `alertSink` | `alerts` | 去重插入：`ON CONFLICT (alert_id) DO NOTHING` |

**批量配置：** 每 50 条或 1 秒批量提交，最多重试 3 次。

### 5.6 反序列化 (PileTelemetryDeserializationSchema.java)

从 Kafka 读取 JSON 字符串，反序列化为 `PileTelemetry` 对象。

- 使用 Jackson ObjectMapper
- 未知字段忽略（`FAIL_ON_UNKNOWN_PROPERTIES = false`）
- 自动补全缺失的 `eventId`、`eventTimeMillis`、`status`

---

## 6. Flink 核心概念对照

本教程将 Flink 核心概念与充电桩监控业务一一对应：

| Flink 概念 | 在本工程中的位置 | 业务含义 |
|-----------|-----------------|----------|
| **Source** | `KafkaSource` 读取 `pile-telemetry` topic | 从消息队列消费设备遥测数据 |
| **Serialization** | `PileTelemetryDeserializationSchema` | JSON 字符串 → Java 对象 |
| **Event Time** | `eventTimeMillis` 字段 | 使用设备事件时间，而非处理时间 |
| **Watermark** | `forBoundedOutOfOrderness(10s)` | 容忍 10 秒乱序，适合 IoT 场景 |
| **KeyBy** | `.keyBy(event -> event.pileId)` / `.keyBy(event -> event.stationId)` | 按桩/站点分区处理 |
| **State** | `ValueState<Long> lastSeenTs` | 每个桩维护最后上报时间 |
| **Timer** | `registerEventTimeTimer()` | 离线检测：超时后触发告警 |
| **Window** | `TumblingEventTimeWindows.of(Time.minutes(1))` | 每站 1 分钟聚合 |
| **Sink** | `JdbcSink` 写入 PostgreSQL | 结果持久化 |
| **Checkpoint** | `EXACTLY_ONCE` 模式 | 作业失败后状态恢复 |

---

## 7. 数据模型设计

### 7.1 PileTelemetry（遥测数据）

```java
public class PileTelemetry implements Serializable {
    public String eventId;              // 事件唯一 ID
    public long eventTimeMillis;        // 事件时间（毫秒时间戳）
    public String stationId;            // 站点 ID
    public String stationName;          // 站点名称
    public String city;                 // 城市
    public String pileId;               // 充电桩 ID
    public int connectorId;             // 枪口编号
    public String status;               // 状态：IDLE / CHARGING / FAULT
    public double voltage;              // 电压 (V)
    public double currentAmp;           // 电流 (A)
    public double powerKw;              // 功率 (kW)
    public double temperatureC;         // 温度 (°C)
    public double soc;                  // 电池电量百分比
    public double meterKwh;             // 电表读数 (kWh)
    public String sessionId;            // 充电会话 ID
    public String userId;               // 用户 ID
    public String faultCode;            // 故障码
    public double lat, lon;             // 经纬度
}
```

### 7.2 StationMetric（站点分钟指标）

```java
public class StationMetric implements Serializable {
    public long windowStartMillis;      // 窗口开始时间
    public long windowEndMillis;        // 窗口结束时间
    public String stationId;            // 站点 ID
    public long totalEvents;            // 窗口内事件总数
    public long uniquePiles;            // 窗口内唯一桩数
    public long chargingPiles;          // 充电中桩数
    public long idlePiles;              // 空闲桩数
    public long faultPiles;             // 故障桩数
    public long offlinePiles;           // 离线桩数
    public double avgPowerKw;           // 平均功率
    public double sumPowerKw;           // 总功率（最新功率和）
    public double maxTemperatureC;      // 最高温度
    public double avgTemperatureC;      // 平均温度
}
```

### 7.3 PileAlert（告警模型）

```java
public class PileAlert implements Serializable {
    public String alertId;            // 告警唯一 ID（格式：类型:桩ID:事件ID）
    public long alertTimeMillis;      // 告警时间
    public String stationId;          // 所属站点
    public String pileId;             // 涉事桩
    public String severity;           // 严重级别：INFO / MINOR / MAJOR / CRITICAL
    public String alertType;          // 告警类型：OVER_TEMPERATURE / POWER_SPIKE 等
    public String message;            // 人类可读消息
    public double value;              // 触发值
    public double threshold;          // 阈值
    public String sourceEventId;      // 来源事件 ID
}
```

---

## 8. 数据库设计

### 8.1 表结构

**pile_latest** — 每个充电桩最新状态（主键：pile_id）

| 字段 | 类型 | 说明 |
|------|------|------|
| pile_id | TEXT (PK) | 充电桩唯一标识 |
| station_id | TEXT | 站点 ID |
| station_name | TEXT | 站点名称 |
| city | TEXT | 城市 |
| connector_id | INTEGER | 枪口编号 |
| event_ts | TIMESTAMPTZ | 事件时间 |
| ingest_ts | TIMESTAMPTZ | 入库时间 |
| status | TEXT | 状态 |
| voltage / currentAmp / power_kw | DOUBLE PRECISION | 电气参数 |
| temperature_c / soc / meter_kwh | DOUBLE PRECISION | 温度/SOC/电表 |
| session_id / user_id | TEXT | 会话/用户 |
| fault_code | TEXT | 故障码 |
| lat / lon | DOUBLE PRECISION | 经纬度 |

**station_minute_metrics** — 站点分钟聚合（联合主键：window_start, station_id）

| 字段 | 类型 | 说明 |
|------|------|------|
| window_start / window_end | TIMESTAMPTZ | 窗口起止 |
| station_id | TEXT | 站点 ID |
| total_events | BIGINT | 事件总数 |
| unique_piles / charging_piles / idle_piles / fault_piles / offline_piles | BIGINT | 各类桩数 |
| avg_power_kw / sum_power_kw | DOUBLE PRECISION | 平均/总功率 |
| max_temperature_c / avg_temperature_c | DOUBLE PRECISION | 温度统计 |

**alerts** — 告警事件（主键：alert_id）

| 字段 | 类型 | 说明 |
|------|------|------|
| alert_id | TEXT (PK) | 告警唯一 ID |
| alert_ts | TIMESTAMPTZ | 告警时间 |
| station_id / pile_id | TEXT | 站点/桩 |
| severity / alert_type | TEXT | 级别/类型 |
| message | TEXT | 消息 |
| value / threshold | DOUBLE PRECISION | 触发值/阈值 |
| source_event_id | TEXT | 来源事件 |

### 8.2 索引

```sql
-- 按站点查询桩状态
CREATE INDEX idx_pile_latest_station ON pile_latest(station_id);

-- 按时间倒序查询最新数据
CREATE INDEX idx_pile_latest_event_ts ON pile_latest(event_ts DESC);

-- 按站点+时间查询窗口指标
CREATE INDEX idx_station_metrics_station_time ON station_minute_metrics(station_id, window_start DESC);

-- 按时间/站点查询告警
CREATE INDEX idx_alerts_time ON alerts(alert_ts DESC);
CREATE INDEX idx_alerts_station_time ON alerts(station_id, alert_ts DESC);
```

---

## 9. 告警系统设计

### 9.1 告警类型总览

| 告警类型 | 触发条件 | 严重级别 | 业务含义 |
|----------|----------|----------|----------|
| `OVER_TEMPERATURE` | 温度 ≥ 72°C | MAJOR (≥82°C 为 CRITICAL) | 充电桩温度过高，存在安全隐患 |
| `POWER_SPIKE` | 功率 > 160kW | CRITICAL | 功率超过安全阈值 |
| `LOW_POWER_WHARGING` | 充电中功率 < 2kW | MINOR | 充电中但功率异常偏低 |
| `FAULT_CODE` | faultCode 非空或状态为 FAULT | MAJOR | 设备上报故障码 |
| `PILE_OFFLINE` | 超过 45 秒无上报 | MAJOR | 充电桩离线 |
| `PILE_RECOVERY` | 离线后恢复上报 | INFO | 充电桩恢复 |

### 9.2 告警去重机制

- `pile_latest` Sink：`ON CONFLICT (pile_id)` 更新，带 `event_ts <= EXCLUDED.event_ts` 条件，保证幂等
- `alerts` Sink：`ON CONFLICT (alert_id) DO NOTHING`，通过 `alertId` 去重
- `alertId` 格式：`{类型}:{pileId}:{eventId}`，保证唯一性

### 9.3 告警生命周期

```
事件上报 → AlertDetector.processElement()
    ├── 实时规则检查（温度/功率/故障）
    │   └── 输出 PileAlert → PostgreSQL alerts
    ├── 注册离线 Timer
    └── onTimer() 超时触发
        ├── 输出 PILE_OFFLINE 告警
        └── 恢复上报时输出 PILE_RECOVERY 告警
```

---

## 10. 窗口聚合详解

### 10.1 窗口定义

```java
events
    .keyBy(event -> event.stationId)
    .window(TumblingEventTimeWindows.of(Time.minutes(1)))
    .aggregate(new StationMetricAggregate(), new StationMetricWindowFunction())
```

- **KeyBy**：按 `stationId` 分区，每个站点的流独立处理
- **Window**：1 分钟滚动窗口（Event Time）
- **AggregateFunction**：增量聚合，减少内存占用
- **ProcessWindowFunction**：窗口结束时从累加器生成最终结果

### 10.2 聚合指标

| 指标 | 计算方式 | 用途 |
|------|----------|------|
| `totalEvents` | 窗口内事件总数 | 流量统计 |
| `uniquePiles` | 窗口内唯一桩数 | 站点规模 |
| `chargingPiles` | 最新状态为 CHARGING 的桩数 | 实时负载 |
| `idlePiles` | 最新状态为 IDLE 的桩数 | 空闲资源 |
| `faultPiles` | 最新状态为 FAULT 的桩数 | 故障监控 |
| `offlinePiles` | 最新状态为 OFFLINE 的桩数 | 离线监控 |
| `avgPowerKw` | 所有事件功率的平均值 | 平均负载 |
| `sumPowerKw` | 最新功率求和 | 站点总功率 |
| `maxTemperatureC` | 最高温度 | 安全监控 |
| `avgTemperatureC` | 平均温度 | 环境监控 |

### 10.3 为什么用 AggregateFunction + ProcessWindowFunction 组合？

- **AggregateFunction**：增量聚合，每个事件到来时更新累加器，内存占用小
- **ProcessWindowFunction**：窗口结束时从累加器生成最终结果，可以访问窗口元数据（窗口起止时间）
- 这种组合比直接使用 `ProcessWindowFunction` 更高效，因为不需要在内存中保存所有事件

---

## 11. 前端大盘实现

### 11.1 架构

```
Dashboard (HTML/CSS/JS)
    │
    ▼ 5 秒轮询
FastAPI REST API
    │
    ▼ SQL 查询
PostgreSQL (3 张表)
```

### 11.2 API 接口

| 端点 | 功能 | 数据来源 |
|------|------|----------|
| `GET /api/health` | 健康检查 | PostgreSQL 连通性 |
| `GET /api/kpis` | 总览 KPI | `pile_latest` + `alerts` |
| `GET /api/stations` | 站点列表 | `pile_latest` + `station_minute_metrics` |
| `GET /api/piles` | 桩状态列表 | `pile_latest` |
| `GET /api/alerts` | 告警列表 | `alerts` |
| `GET /api/power-trend` | 功率趋势 | `station_minute_metrics` |
| `GET /api/station-layout` | 站点分布 | `pile_latest` |

### 11.3 大盘功能模块

| 模块 | 说明 | 技术实现 |
|------|------|----------|
| KPI 卡片 | 总桩数、充电中、故障/陈旧、总功率、最高温度、告警数 | 6 个卡片，实时展示 |
| 功率趋势图 | 最近 30 分钟站点聚合功率曲线 | Canvas 绘制折线图 |
| 站点概览表 | 每个站点当前状态、功率、温度 | 表格展示 |
| 告警列表 | 按时间倒序展示最近告警 | 颜色区分严重级别 |
| 桩状态墙 | 每个桩一个状态点 | 网格布局，颜色编码 |
| 站点分布图 | 按经纬度归一化展示 | Canvas 定位 |

### 11.4 前端技术要点

- **无框架**：纯 HTML/CSS/JS，不依赖任何前端框架
- **轮询**：`setInterval(refresh, 5000)` 每 5 秒刷新
- **Canvas 图表**：手动绘制功率趋势折线图，支持高 DPI 屏幕
- **状态编码**：颜色区分 `CHARGING`(绿)、`FAULT`(红)、`IDLE`(蓝)、`STALE`(灰)
- **本地存储**：`localStorage` 保存 API 地址配置

---

## 12. 练习与改造建议

按照从易到难的顺序，建议完成以下练习：

### 练习 1：修改离线阈值

**目标**：理解参数配置对告警行为的影响。

**步骤**：
1. 修改 `docker-compose.yml` 中 `flink-submit` 的环境变量：
   ```yaml
   OFFLINE_TIMEOUT_MS: "15000"  # 从 45 秒改为 15 秒
   ```
2. 重新提交作业：
   ```bash
   docker compose up --build flink-submit
   ```
3. 观察告警列表中 `PILE_OFFLINE` 数量增加。

### 练习 2：新增"站点故障风暴"规则

**目标**：学习在 Flink 中实现跨桩的复合告警规则。

**实现思路**：
```java
// 过滤出故障事件
events
    .filter(event -> event.hasFault())
    // 按站点分组
    .keyBy(event -> event.stationId)
    // 滑动窗口：5 分钟窗口，1 分钟滑动
    .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
    // 统计故障数量
    .process(new ProcessWindowFunction<PileTelemetry, PileAlert, String, TimeWindow>() {
        public void process(String stationId, Context ctx,
                           Iterable<PileTelemetry> events, Collector<PileAlert> out) {
            long faultCount = StreamSupport.stream(events.spliterator(), false).count();
            if (faultCount >= 5) {
                out.collect(PileAlert.of(
                    "STATION_FAULT_STORM:" + stationId,
                    ctx.window().getEnd(),
                    stationId, null,
                    "CRITICAL", "STATION_FAULT_STORM",
                    "站点 " + stationId + " 5 分钟内故障数超过 5 个",
                    faultCount, 5, null));
            }
        }
    });
```

### 练习 3：窗口粒度调整

**目标**：理解窗口大小对 Dashboard 刷新粒度的影响。

**步骤**：
1. 修改 `ChargingPileMonitoringJob.java` 中的窗口时间：
   ```java
   .window(TumblingEventTimeWindows.of(Time.seconds(10)))  // 从 1 分钟改为 10 秒
   ```
2. 重新构建并提交作业。
3. 观察 Dashboard 数据刷新频率变化。

### 练习 4：引入 Flink SQL

**目标**：学习使用 Flink SQL 替代 DataStream API。

**实现思路**：
```sql
CREATE TABLE pile_telemetry (
    eventId STRING,
    eventTimeMillis BIGINT,
    stationId STRING,
    pileId STRING,
    status STRING,
    powerKw DOUBLE,
    temperatureC DOUBLE,
    WATERMARK FOR eventTimeMillis AS eventTimeMillis - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'pile-telemetry',
    ...
);

CREATE TABLE station_metrics (
    windowStart TIMESTAMP(3),
    windowEnd TIMESTAMP(3),
    stationId STRING,
    totalEvents BIGINT,
    chargingPiles BIGINT,
    avgPowerKw DOUBLE,
    sumPowerKw DOUBLE
) WITH (
    'connector' = 'jdbc',
    'table-name' = 'station_minute_metrics',
    ...
);

INSERT INTO station_metrics
SELECT
    TUMBLE_START(eventTimeMillis, INTERVAL '1' MINUTE) AS windowStart,
    TUMBLE_END(eventTimeMillis, INTERVAL '1' MINUTE) AS windowEnd,
    stationId,
    COUNT(*) AS totalEvents,
    COUNTIF(status = 'CHARGING') AS chargingPiles,
    AVG(powerKw) AS avgPowerKw,
    SUM(powerKw) AS sumPowerKw
FROM pile_telemetry
GROUP BY stationId, TUMBLE(eventTimeMillis, INTERVAL '1' MINUTE);
```

### 练习 5：引入维表 Join

**目标**：学习 Flink 维表关联。

**实现思路**：
1. 创建站点维度表 `station_dim(station_id, operator_id, province, capacity_kw, price_policy_id)`
2. 在 Flink 中使用 JOIN 将遥测数据与维度表关联
3. 在聚合时加入运营商、区域等业务信息

### 练习 6：替换存储后端

**目标**：了解实时数仓的选型。

**建议替换为**：
- ClickHouse：适合高写入吞吐的时序分析
- Apache Doris：支持实时 OLAP 和即席查询
- Apache StarRocks：高性能实时数仓
- Apache Iceberg / Hudi：数据湖格式，支持 ACID

---

## 13. 生产化建议

本教程工程是学习用的最小闭环。如果要投入生产，建议从以下方向继续完善：

### 13.1 设备接入层

- **MQTT Broker**：充电桩通过 MQTT 协议上报数据
- **设备鉴权**：每个桩有唯一证书/Token
- **协议解析**：不同厂商的充电桩协议可能不同，需要适配层

### 13.2 数据质量

- **Schema 管理**：使用 Avro/Protobuf + Schema Registry
- **脏数据处理**：侧输出流处理异常数据
- **死信队列**：无法处理的消息进入死信队列

### 13.3 监控与告警

- **Prometheus + Grafana**：监控 Flink 自身运行指标
- **反压监控**：及时发现和处理背压问题
- **告警闭环**：告警去重、抑制、恢复通知、工单系统

### 13.4 高可用

- **Checkpoint + Savepoint**：作业失败恢复、版本升级
- **多副本**：Flink JobManager 高可用（HA）
- **数据一致性**：端到端 exactly-once 需要支持事务的 sink

### 13.5 多租户

- **运营商隔离**：不同运营商的数据隔离
- **权限控制**：基于角色的访问控制
- **SLA 保障**：不同租户的优先级和资源配额

---

## 附录

### 附录 A：常用命令速查

```bash
# 启动/停止
make up              # 构建并启动
make down            # 停止
make reset           # 停止并清空数据

# 日志查看
make ps              # 查看服务状态
make logs            # 查看全部日志
make flink           # 查看 Flink 日志
make api             # 查看 API 日志
make simulator       # 查看模拟器日志

# 数据库操作
make postgres        # 进入 psql

# 提交作业
make submit          # 重新提交 Flink 作业

# Kafka 操作
docker compose exec kafka kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --list

docker compose exec kafka kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 \
    --topic pile-telemetry \
    --from-beginning \
    --max-messages 5

# 数据库查询
docker compose exec postgres psql -U flink -d charge_monitor

select * from pile_latest order by event_ts desc limit 5;
select * from station_minute_metrics order by window_start desc limit 5;
select * from alerts order by alert_ts desc limit 10;
```

### 附录 B：关键文件索引

| 文件路径 | 说明 |
|----------|------|
| `flink-job/src/main/java/com/example/charge/ChargingPileMonitoringJob.java` | Flink 作业入口 |
| `flink-job/src/main/java/com/example/charge/function/AlertDetector.java` | 告警检测器（Keyed State + Timer） |
| `flink-job/src/main/java/com/example/charge/function/StationMetricAggregate.java` | 窗口聚合函数 |
| `flink-job/src/main/java/com/example/charge/function/StationMetricWindowFunction.java` | 窗口输出函数 |
| `flink-job/src/main/java/com/example/charge/sink/PostgresSinks.java` | JDBC Sink |
| `flink-job/src/main/java/com/example/charge/serde/PileTelemetryDeserializationSchema.java` | 反序列化 |
| `flink-job/src/main/java/com/example/charge/model/PileTelemetry.java` | 遥测数据模型 |
| `flink-job/src/main/java/com/example/charge/model/StationMetric.java` | 站点指标模型 |
| `flink-job/src/main/java/com/example/charge/model/PileAlert.java` | 告警模型 |
| `simulator/simulator.py` | 数据模拟器 |
| `api/main.py` | FastAPI 查询服务 |
| `dashboard/static/index.html` | 前端大盘页面 |
| `dashboard/static/app.js` | 前端逻辑 |
| `infra/postgres/init.sql` | 数据库初始化脚本 |
| `docker-compose.yml` | 服务编排 |
| `Makefile` | 常用命令封装 |

### 附录 C：Flink 作业提交流程

```
1. 构建 Flink 作业 JAR
   ├── 使用 Maven 编译打包 (maven-shade-plugin)
   └── 生成 charge-flink-job-1.0.0.jar

2. 提交作业到 Flink JobManager
   ├── Docker 容器 flink-submit 执行 submit.sh
   ├── 等待 JobManager 就绪
   ├── 检查作业是否已运行（避免重复提交）
   └── 通过 flink run -d 提交作业

3. TaskManager 加载作业
   ├── 从 JobManager 接收任务分配
   ├── 连接 Kafka Source 消费数据
   ├── 执行告警检测和窗口聚合
   └── 通过 JDBC Sink 写入 PostgreSQL

4. 作业运行
   ├── 定期 Checkpoint 保存状态
   ├── 通过 Flink UI 监控作业状态
   └── 通过 Dashboard 查看实时数据
```

---

*本文档基于 charge-flink-monitor 工程编写，最后更新：2026-05-18*
