# Flink 充电桩监控 Demo — 演示脚本

适用于技术分享/内部分享，覆盖从启动到交互展示的全流程。

---

## 阶段一：启动与环境展示

**1. 一键启动所有服务**
```bash
make up          # 或 docker compose up --build -d
```

**2. 查看服务状态（确认全部 Running）**
```bash
make ps         # 或 docker compose ps
```

**3. 口述架构图（数据链路）**

> 模拟器 → Kafka → Flink → PostgreSQL → FastAPI → Web 大盘

---

## 阶段二：数据生成层（Kafka）

**4. 查看模拟器日志（确认数据在产生）**
```bash
make simulator   # 或 docker compose logs -f simulator
```

**5. 查看 Kafka 原始消息（展示实时数据流入）**
```bash
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic pile-telemetry \
  --from-beginning \
  --max-messages 3
```

> **演示点**：展示 JSON 格式的遥测数据，说明包含桩ID、功率、温度、SOC等字段

---

## 阶段三：Flink 实时计算层

**6. 查看 Flink 作业提交日志（确认作业已启动）**
```bash
make flink       # 或 docker compose logs -f flink-submit
```

**7. 打开 Flink UI（http://localhost:8082）**
- 展示 Job 已运行
- 点击 Stages 查看算子链路（Source → AlertDetector → Sink / Window）
- 点击 Checkpoints 展示状态备份

> **演示点**：说明 Flink 核心概念在代码中的对应关系
> - Source → KafkaSource 读 pile-telemetry
> - Event Time + Watermark（容忍10秒乱序）
> - Keyed State（按桩ID维护最后上报时间）
> - Timer（离线检测：超时触发告警）
> - Window（按站点1分钟滚动窗口聚合）

**8. 查看 TaskManager 日志（看到告警和窗口输出）**
```bash
docker compose logs -f flink-taskmanager | grep "Alert\|Metric"
```

---

## 阶段四：数据存储层（PostgreSQL）

**9. 进入数据库查看三张核心表的数据增长**
```bash
docker compose exec postgres psql -U flink -d charge_monitor

-- 查看每个充电桩最新状态
select pile_id, station_name, status, power_kw, temperature_c
from pile_latest order by event_ts desc limit 5;

-- 查看站点分钟窗口聚合结果
select * from station_minute_metrics order by window_start desc limit 5;

-- 查看告警事件
select * from alerts order by alert_ts desc limit 10;

-- 查看告警类型分布
select alert_type, count(*) from alerts group by alert_type;

-- 查看告警严重级别分布
select severity, count(*) from alerts group by severity;

-- 查看各站点在线/故障桩数
select station_name, status, count(*) from pile_latest group by station_name, status;
```

> **演示点**：说明三张表的职责 — `pile_latest`(桩状态)、`station_minute_metrics`(窗口聚合)、`alerts`(告警)

---

## 阶段五：实时大盘展示（http://localhost:3000）

**10. 打开 Dashboard，逐项展示功能模块**

| 模块 | 演示要点 |
|------|---------|
| **顶部 KPI** | 总桩数、在线/故障数量、总功率、告警数 — 实时数字 |
| **功率趋势图** | Canvas 绘制的最近30分钟各站点功率曲线 — 展示时间序列可视化 |
| **站点概览** | 4个城市站点的功率、温度对比表 |
| **告警列表** | 颜色区分的严重级别（CRITICAL红/MAJOR橙/MINOR黄）|
| **桩状态墙** | 48个桩的颜色编码（绿=充电/蓝=空闲/红=故障/灰=陈旧）|
| **站点分布图** | 按经纬度归一化的空间分布 |

---

## 阶段六：交互演示（高潮环节！让听众看到"变化"）

**11. 实时展示数据流转（多终端同步）**

```bash
# Terminal 1: 看 Kafka 新消息
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic pile-telemetry

# Terminal 2: 看 Flink 处理日志（告警输出）
docker compose logs -f flink-taskmanager | grep "Alert"

# Terminal 3: 看数据库告警表实时插入
docker compose exec postgres psql -U flink -d charge_monitor \
  -c "select * from alerts order by alert_ts desc limit 5;"

# Browser: 打开 http://localhost:3000 看大盘实时刷新
```

> **演示点**：三端同时展示，体现"数据从产生 → 计算 → 存储 → 展示"的全链路延迟

**12. 等待告警触发（模拟器已内置异常场景）**
- 过温告警：温度 ≥ 72°C 触发，≥ 82°C 为 CRITICAL
- 功率尖峰：功率 > 160kW 触发（CRITICAL）
- 充电中低功率：充电中但 < 2kW（MINOR）
- 设备故障码：faultCode 非空（MAJOR）
- 离线上报中断：45秒无上报 → PILE_OFFLINE（MAJOR）
- 离线下线后恢复 → PILE_RECOVERY（INFO）

> 如果想加速告警出现：修改 `docker-compose.yml` 中 `OFFLINE_TIMEOUT_MS` 从45改为15，重新提交作业

---

## 阶段七：Flink 特性深度演示

**13. 展示 Kafka UI（http://localhost:8081）**
- 查看 `pile-telemetry` topic 的4个分区
- 查看消息消费延迟

**14. 在 Flink UI 展示 Checkpoint**
- 进入 Job → Checkpoints 页面
- 说明 EXACTLY_ONCE 模式、Checkpoint 间隔（10秒）

**15. 展示 Keyed State**
- 在 Flink UI → Tasks → AlertDetector 中查看状态大小

---

## 阶段八：运维操作（收尾）

**16. 快速查询常用 API**
```bash
curl http://localhost:8000/api/kpis | jq .
curl http://localhost:8000/api/alerts?limit=5 | jq .
curl http://localhost:8000/api/power-trend | jq .
```

**17. 停止环境**
```bash
make down     # 或 docker compose down
# 如需彻底清空: make reset  (docker compose down -v)
```

---

## 演示时间线建议

| 阶段 | 预估时间 | 关键内容 |
|------|---------|---------|
| 启动环境 | 2-3分钟 | `make up`，等服务就绪 |
| 数据链路展示 | 2分钟 | Kafka 消息 + 模拟器日志 |
| Flink 作业讲解 | 3-5分钟 | UI 展示 + 核心概念对照表 |
| 数据库三张表 | 3分钟 | psql 查询演示 |
| 实时大盘展示 | 5分钟 | 逐项讲解6个模块 |
| 交互演示（高潮） | 5-8分钟 | 三终端同步看数据流转，等告警触发 |
| 运维操作 + Q&A | 5分钟 | API查询、Flink/Kafka UI细节 |

**总时长建议：30-40分钟**
