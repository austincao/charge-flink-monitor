# 数据安全检查报告

**项目**: charge-flink-monitor  
**检查日期**: 2026-05-26  
**结论**: 可作为本地/教学 Demo 开源；未发现真实密钥或生产凭据泄漏。存在若干**仅限 Demo 环境**的风险项，生产部署前必须加固。

---

## 1. 检查范围

| 类别 | 检查项 |
|------|--------|
| 密钥与凭据 | `.env`、源码、Compose、文档中的硬编码密码/API Key |
| 版本库卫生 | 是否可能提交运行时数据、检查点、调试日志 |
| 数据与隐私 | 模拟数据是否含真实 PII、API 是否过度暴露字段 |
| 接口安全 | SQL 注入、CORS、鉴权、错误信息泄露 |
| 基础设施 | 端口暴露、Kafka/Postgres 是否明文与弱口令 |

扫描方式：全仓库关键词检索（password/secret/token/api_key 等）、人工审阅 `api/`、`simulator/`、`docker-compose.yml`、`.gitignore`。

---

## 2. 检查结果摘要

| 级别 | 数量 | 说明 |
|------|------|------|
| 通过 | 8 | 见下文「已通过项」 |
| 低风险（Demo 可接受） | 5 | 硬编码教学口令、无 API 鉴权等 |
| 建议改进 | 3 | 已在本次提交中处理或文档化 |

**未发现**: 真实 GitHub Token、云 AK/SK、私钥、`.env` 文件、生产数据库连接串。

---

## 3. 已通过项

1. **无 `.env` 落盘** — 工作区不存在 `.env`，且 `.gitignore` 已忽略。
2. **无真实密钥** — 全仓库未检出 `ghp_`/`gho_`/`sk-`/`AKIA` 等模式（仅文档/样式中的无关匹配）。
3. **SQL 参数化** — `api/main.py` 所有动态条件均使用 `%s` 占位符，无字符串拼接 SQL。
4. **模拟用户 ID** — `simulator.py` 中 `user_id` 为 `U` + 7 位随机数字，非真实用户数据。
5. **地理坐标** — 站点坐标为公开城市地标级近似值，非精确用户定位。
6. **无支付/证件类字段** — 表结构与 API 未包含银行卡、身份证、手机号等敏感类型。
7. **Flink 状态未纳入版本库** — `flink-checkpoints/` 已加入 `.gitignore`。
8. **Playwright 调试产物** — `.playwright-mcp/` 已加入 `.gitignore`，避免误提交本地浏览日志。

---

## 4. 风险项与处置

### 4.1 硬编码数据库口令（低风险 · Demo）

**位置**: `docker-compose.yml`、`.env.example`、代码默认值 `flink/flink`  

**说明**:  intentional 本地教学默认口令，非生产密钥。  

**建议**: 生产环境通过环境变量注入强口令；勿将 `.env` 提交到 Git。`.env.example` 已标注仅用于本地。

### 4.2 API 无鉴权（低风险 · Demo）

**位置**: `api/main.py` 全部 `/api/*` 端点  

**说明**: 只读监控接口，面向内网 Demo 大盘。  

**建议**: 公网暴露时增加 API Key、JWT 或反向代理鉴权。

### 4.3 CORS `allow_credentials` + 通配 Origin（已修复）

**原问题**: `API_CORS_ORIGINS=*` 时仍 `allow_credentials=True`，违反浏览器安全模型且易被误配。  

**处置**: `api/main.py` 在 origins 含 `*` 时自动关闭 `allow_credentials`。

### 4.4 PostgreSQL / Kafka 主机端口暴露（低风险 · 本地）

**位置**: `5432`、`29092`、`8000`、`3000` 映射到宿主机  

**建议**: 仅本机开发时保持；云主机上应绑定内网或使用防火墙，Compose 中可去掉不必要的 `ports`。

### 4.5 Kafka 明文、无 SASL（低风险 · 本地）

**说明**: `ALLOW_PLAINTEXT_LISTENER=yes`，适合单机 Demo。  

**建议**: 生产启用 TLS + SASL/ACL。

### 4.6 健康检查错误信息（建议改进）

**位置**: `GET /api/health` 异常时返回 `str(exc)`  

**建议**: 对外仅返回 `error`，详情写日志（本次保留 Demo 行为，已在文档记录）。

### 4.7 `user_id` / `session_id` 字段（信息类 · 模拟数据）

**说明**: API 返回模拟会话字段，便于教学展示充电会话关联。  

**建议**: 若对接真实业务，应对 `user_id` 做脱敏（哈希/尾号）并收紧字段白名单。

---

## 5. 推送前清单（已通过）

- [x] 无 `.env` 文件
- [x] 无 Token/私钥/生产 JDBC URL
- [x] `.gitignore` 覆盖检查点与调试目录
- [x] `MANIFEST.txt` 与待提交文件一致（无意外大文件）
- [x] 文档中口令均为 Demo 说明性质

---

## 6. 生产部署最低要求（参考）

1. 所有口令、Kafka、JDBC 配置来自密钥管理（非镜像内硬编码）。
2. API 鉴权 + HTTPS；CORS 限定明确 Origin 列表。
3. Postgres 不对公网开放；Kafka 启用加密与认证。
4. 真实 `user_id` 脱敏；日志不落完整会话标识。
5. 定期依赖扫描（`pip audit` / `mvn dependency-check`）。

---

## 7. 复验命令

```bash
# 密钥粗扫
rg -i '(ghp_|gho_|sk-|AKIA|BEGIN (RSA |OPENSSH )PRIVATE)' --glob '!.git'

# 确认无 .env
test ! -f .env && echo 'OK: no .env'

# 确认忽略规则
git check-ignore -v flink-checkpoints .playwright-mcp .env 2>/dev/null || true
```

---

*本报告随仓库维护；重大架构变更后请重新执行检查。*
