# 运维与排错

## 1. Flink 作业没起来

查看提交日志：

```bash
docker compose logs -f flink-submit
```

查看 JobManager：

```bash
docker compose logs -f flink-jobmanager
```

常见原因：

- Docker 内存不足
- Maven 构建依赖下载失败
- Kafka/PostgreSQL 尚未 ready

可以重新提交：

```bash
docker compose up --build flink-submit
```

---

## 2. Dashboard 没数据

先看 API：

```bash
curl http://localhost:8000/api/health
curl http://localhost:8000/api/kpis
```

再看数据库：

```bash
docker compose exec postgres psql -U flink -d charge_monitor -c "select count(*) from pile_latest;"
docker compose exec postgres psql -U flink -d charge_monitor -c "select count(*) from station_minute_metrics;"
```

注意：`station_minute_metrics` 是 1 分钟窗口，启动后需要等一个窗口结束才会出现数据。

---

## 3. Kafka 没消息

```bash
docker compose logs -f simulator
```

查看 topic：

```bash
docker compose exec kafka kafka-topics.sh --bootstrap-server kafka:9092 --list
```

消费几条：

```bash
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic pile-telemetry \
  --from-beginning \
  --max-messages 3
```

---

## 4. 清空环境

```bash
docker compose down -v
```

这会删除 PostgreSQL 数据和 Flink checkpoint。

---

## 5. 生产化建议

这个工程是学习型最小闭环。生产系统建议继续补齐：

- 设备接入层：MQTT Broker、设备鉴权、协议解析
- Schema 管理：Avro/Protobuf + Schema Registry
- 数据质量：脏数据侧输出、死信队列
- 维表：站点、桩、运营商、价格策略、区域
- Sink：ClickHouse/Doris/StarRocks/Iceberg/Hudi
- 监控：Prometheus + Grafana + Flink metrics
- 告警闭环：告警去重、抑制、恢复、通知、工单
- 权限：多租户 SaaS 下的运营商隔离
- SLA：checkpoint、savepoint、作业升级、反压监控
