# Flink 学习路线：结合充电桩实时监控工程

这份说明按“看现象 -> 找代码 -> 改逻辑”的顺序设计。

---

## 1. 先看数据流

启动后，先打开：

- Dashboard: http://localhost:3000
- Flink UI: http://localhost:8082
- Kafka UI: http://localhost:8081
- API Docs: http://localhost:8000/docs

观察顺序：

1. `simulator` 容器持续向 Kafka 写 JSON。
2. Flink UI 中出现 `Charge Pile Realtime Monitoring` 作业。
3. PostgreSQL 中 `pile_latest` 很快有数据。
4. 等到 1 分钟窗口结束后，`station_minute_metrics` 开始有数据。
5. Dashboard 的 KPI 和趋势图刷新。

---

## 2. Source：Kafka 数据入口

代码：

```text
flink-job/src/main/java/com/example/charge/ChargingPileMonitoringJob.java
```

关注：

```java
KafkaSource<PileTelemetry> source = KafkaSource.<PileTelemetry>builder()
    .setBootstrapServers(kafkaBootstrap)
    .setTopics(topic)
    .setGroupId("charge-monitoring-flink")
    .setStartingOffsets(OffsetsInitializer.earliest())
    .setValueOnlyDeserializer(new PileTelemetryDeserializationSchema())
    .build();
```

这里对应生产系统中的：

```text
MQTT/设备网关/业务服务 -> Kafka -> Flink
```

---

## 3. Event Time 和 Watermark

模拟器会制造少量乱序事件。

Flink 使用：

```java
WatermarkStrategy
  .<PileTelemetry>forBoundedOutOfOrderness(Duration.ofSeconds(10))
  .withTimestampAssigner((event, recordTimestamp) -> event.eventTimeMillis)
```

含义：

- 以设备事件时间 `eventTimeMillis` 为准
- 最多容忍 10 秒乱序
- 这比简单使用服务器接收时间更适合 IoT/充电桩场景

---

## 4. Keyed State：按桩维护状态

代码：

```text
flink-job/src/main/java/com/example/charge/function/AlertDetector.java
```

核心状态：

```java
ValueState<Long> lastSeenTs;
ValueState<String> lastStationId;
ValueState<Boolean> offlineAlertOpen;
```

业务含义：

- 每个 `pileId` 一份状态
- 保存最后上报时间
- 保存是否已经打开过离线告警

这就是 Flink 很适合实时风控、设备监控的原因：它不是每条数据来了就“无记忆处理”，而是能在流上维护状态。

---

## 5. Timer：离线检测

每收到一个事件：

```java
ctx.timerService().registerEventTimeTimer(event.eventTimeMillis + offlineTimeoutMs);
```

如果后续没有更新，timer 到期后输出：

```text
PILE_OFFLINE
```

如果离线后恢复上报，输出：

```text
PILE_RECOVERY
```

这类规则很适合：

- 充电桩心跳超时
- 设备离线
- BMS 通信中断
- 订单长时间未结束

---

## 6. Window：站点级分钟聚合

代码：

```text
StationMetricAggregate.java
StationMetricWindowFunction.java
```

逻辑：

```java
events
  .keyBy(event -> event.stationId)
  .window(TumblingEventTimeWindows.of(Time.minutes(1)))
  .aggregate(...)
```

业务输出：

- 每站充电桩数量
- 当前充电数量
- 故障数量
- 平均功率
- 站点总功率
- 最高温度

这类结果可以进入：

- 实时大屏
- 实时数仓
- 运营看板
- 告警系统

---

## 7. Sink：写 PostgreSQL

代码：

```text
flink-job/src/main/java/com/example/charge/sink/PostgresSinks.java
```

这个 Demo 使用：

- `pile_latest`: upsert，保证每个桩只有一行最新数据
- `station_minute_metrics`: 按窗口和站点 upsert
- `alerts`: 按 `alert_id` 去重

生产提醒：

- PostgreSQL 适合教学和小规模演示
- 大规模实时分析更常见是 ClickHouse/Doris/StarRocks/Iceberg/Hudi
- 要严格端到端 exactly-once，需要选择支持事务或幂等写入的 sink 方案

---

## 8. 推荐练习

### 练习 1：把离线阈值改短

修改 `docker-compose.yml`：

```yaml
OFFLINE_TIMEOUT_MS: "15000"
```

重启：

```bash
docker compose up --build -d flink-submit
```

观察告警增加。

### 练习 2：新增“站点故障风暴”规则

目标：同一站点 5 分钟内故障数超过 5 个，输出 `STATION_FAULT_STORM`。

实现方向：

```text
events
  .filter(event.hasFault())
  .keyBy(event.stationId)
  .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
```

### 练习 3：把 DataStream 聚合改成 Flink SQL

可以保留 Kafka Source 和 PostgreSQL Sink，把站点窗口聚合改成 SQL：

```sql
SELECT
  stationId,
  TUMBLE_START(rowtime, INTERVAL '1' MINUTE),
  COUNT(*)
FROM telemetry
GROUP BY stationId, TUMBLE(rowtime, INTERVAL '1' MINUTE)
```

### 练习 4：加入维表

增加一张 MySQL/PostgreSQL 表：

```text
station_dim(station_id, operator_id, province, capacity_kw, price_policy_id)
```

Flink 中做维表关联后再聚合。

---

## 9. 你应该重点理解的 Flink 概念

| 概念 | 在本工程中的位置 |
|---|---|
| Source | KafkaSource 读取充电桩遥测 |
| Serialization | JSON -> PileTelemetry |
| Event Time | 使用设备事件时间 |
| Watermark | 容忍 10 秒乱序 |
| KeyBy | 按 pileId / stationId 分区 |
| State | 每个桩保存 lastSeenTs |
| Timer | 离线检测 |
| Window | 每站 1 分钟聚合 |
| Sink | JDBC 写 PostgreSQL |
| Checkpoint | 作业失败恢复状态 |
