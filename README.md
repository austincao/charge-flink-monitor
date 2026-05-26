# Charge Flink Monitor

一个围绕“充电桩实时监控”的 Flink 实战工程。

数据链路：

```text
充电桩模拟器 -> Kafka -> Apache Flink -> PostgreSQL -> FastAPI -> Web 实时大盘
```

这个工程的目标不是做一个花架子 Demo，而是把 Flink 在业务系统里的常见能力串起来：

- Kafka Source：实时接收充电桩遥测数据
- Event Time + Watermark：处理乱序数据
- Keyed State：按充电桩维护状态
- Event-time Timer：检测“长时间无上报”的离线告警
- Window：按站点做分钟级聚合
- JDBC Sink：写入 PostgreSQL
- Dashboard：查看 KPI、站点负载、告警、桩状态

> 适合有后端/SaaS经验的人学习 Flink。你可以把它理解成“充电 SaaS 的实时计算侧最小闭环”。
<img width="867" height="774" alt="image" src="https://github.com/user-attachments/assets/a8890aae-a4d7-4578-a5ef-4a3eb04bfa5f" />


---

## 1. 快速启动

前置要求：

- Docker
- Docker Compose v2
- 建议内存：至少 6 GB

启动：

```bash
docker compose up --build -d
```

查看服务状态：

```bash
docker compose ps
```

查看日志：

```bash
docker compose logs -f simulator

docker compose logs -f flink-submit

docker compose logs -f flink-taskmanager
```

停止：

```bash
docker compose down
```

彻底清空数据：

```bash
docker compose down -v
```

---

## 2. 访问地址

| 服务 | 地址 | 说明 |
|---|---|---|
| 实时大盘 | http://localhost:3000 | 充电桩监控大屏 |
| API 文档 | http://localhost:8000/docs | FastAPI Swagger |
| Flink UI | http://localhost:8082 | Flink 作业、Task、Checkpoint |
| Kafka UI | http://localhost:8081 | 查看 topic 和消息 |
| PostgreSQL | localhost:5432 | user/password: `flink/flink`, db: `charge_monitor` |

首次启动后，通常几十秒内能看到 Dashboard 开始刷新。

---

## 3. 工程结构

```text
charge-flink-monitor/
├── api/                    # FastAPI 查询 PostgreSQL，给大盘提供接口
├── dashboard/              # 无框架静态 Web 大盘，纯 HTML/CSS/JS
├── flink-job/              # Flink Java 实时计算作业
├── infra/postgres/         # PostgreSQL 初始化表结构
├── simulator/              # 充电桩数据模拟器，写入 Kafka
├── docs/                   # 学习和运维说明
├── docker-compose.yml      # 一键启动全部服务
└── Makefile                # 常用命令封装
```

---

## 4. 模拟数据说明

模拟器会生成多个城市/站点/充电桩的数据：

- 站点：上海、深圳、北京、成都
- 每站若干充电桩
- 状态：`IDLE`、`CHARGING`、`FAULT`
- 指标：电压、电流、功率、温度、SOC、电表读数
- 事件时间：会故意制造少量乱序事件
- 离线场景：某些桩会停止上报一段时间，Flink 通过 event-time timer 触发离线告警
- 异常场景：过温、故障码、充电中低功率、功率尖峰

Kafka topic：

```text
pile-telemetry
```

查看 Kafka 消息：

```bash
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic pile-telemetry \
  --from-beginning \
  --max-messages 5
```

---

## 5. PostgreSQL 表

主要表：

| 表 | 说明 |
|---|---|
| `pile_latest` | 每个充电桩最新状态，用于桩状态卡片和总览 KPI |
| `station_minute_metrics` | Flink 分钟窗口聚合结果，用于站点趋势和站点榜单 |
| `alerts` | Flink 检测出的告警事件 |

连接数据库：

```bash
docker compose exec postgres psql -U flink -d charge_monitor
```

常用查询：

```sql
select * from pile_latest order by event_ts desc limit 5;
select * from station_minute_metrics order by window_start desc limit 5;
select * from alerts order by alert_ts desc limit 10;
```

---

## 6. Flink 作业做了什么

核心入口：

```text
flink-job/src/main/java/com/example/charge/ChargingPileMonitoringJob.java
```

主要逻辑：

### 6.1 Kafka Source

从 `pile-telemetry` 读取 JSON 数据。

### 6.2 Event Time + Watermark

按照 `eventTimeMillis` 做事件时间处理，允许最多 10 秒乱序。

### 6.3 Keyed State + Timer

按 `pileId` 分组：

- 保存每个桩最后一次上报时间
- 每次上报后注册一个离线检测 timer
- 如果超过阈值没有新数据，输出 `PILE_OFFLINE` 告警
- 如果离线后恢复上报，输出 `PILE_RECOVERY` 告警

### 6.4 实时告警

规则在 `AlertDetector` 中：

| 规则 | 默认阈值 |
|---|---:|
| 过温 | `>= 72°C` |
| 功率尖峰 | `> 160kW` |
| 充电中低功率 | `< 2kW` |
| 设备故障码 | `faultCode != null` 或状态为 `FAULT` |
| 离线上报中断 | `45秒` |

### 6.5 分钟窗口聚合

按 `stationId` 分组，1 分钟滚动窗口：

- 事件数
- 唯一充电桩数
- 充电/空闲/故障/离线数量
- 平均功率
- 站点当前负载估算
- 最高温度
- 平均温度

---

## 7. 大盘功能

Dashboard 采用典型运维/业务监控布局：

- 顶部 KPI 卡片：在线桩、充电桩、故障桩、总功率、近10分钟告警
- 功率趋势：最近 30 分钟站点聚合功率曲线
- 站点概览：每个站点当前状态、功率、温度
- 告警列表：按时间倒序展示最近告警
- 充电桩状态墙：每个桩一个状态点，快速观察异常
- 站点分布：简化版站点空间分布图

---

## 8. 常用命令

也可以使用 Makefile：

```bash
make up       # 构建并启动
make ps       # 查看服务
make logs     # 查看全部日志
make flink    # 查看 Flink 任务日志
make down     # 停止
make reset    # 停止并清空 volume
```

---

## 9. 可以练习的改造点

建议按这个顺序改：

1. 修改 `simulator/simulator.py`，增加更多业务字段，例如枪口状态、订单ID、计费策略、VIN、运营商。
2. 修改 `AlertDetector`，增加规则，例如同一站点 5 分钟内故障数超过 N 个。
3. 把 `station_minute_metrics` 的窗口从 1 分钟改成 10 秒，观察 Dashboard 刷新粒度变化。
4. 把 PostgreSQL 换成 ClickHouse / Doris / StarRocks，更接近实时数仓。
5. 引入 Flink SQL，把部分聚合从 DataStream API 改成 SQL。
6. 引入 CDC，把站点/桩基础资料从 MySQL 同步到 Flink 做维表 Join。
7. 引入 Prometheus/Grafana 监控 Flink 自身运行指标。

---

## 10. 说明

这个 Demo 的 PostgreSQL Sink 使用幂等 upsert 和告警 ID 去重，适合教学和本地演示。生产上要根据数据源、目标库和一致性要求选择更严格的端到端 exactly-once 方案，例如支持事务提交的 sink、XA、或者具备幂等写入能力的实时数仓。
