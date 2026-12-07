---
title: Agent 调用上下文透传
sidebar_position: 3
---

Java SDK 可以把应用标识、业务上下文和上游 Trace 上下文传给 MaxCompute。通过 `odps.options()` 按客户端配置，无需引入 OpenTelemetry。

## 配置客户端

在提交 SQL 或创建 SQLExecutor、Tunnel 客户端前配置元数据。

```java
OdpsOptions options = odps.options();
options.setUserAgentSuffix("my-agent/1");
options.setCallContext(Collections.singletonMap("session_id", "conversation-123"));
options.setTraceContext(
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    "vendor=value");
Instance instance = SQLTask.run(odps, "select 1;");
```

应用已有 JSON 时，可调用 `setCallContextJson`。SDK 把 JSON 原文编码为 UTF-8、无填充的 Base64URL，调用方直接提供原文。

| 配置项 | 环境变量 | HTTP 请求头 |
| --- | --- | --- |
| User-Agent 后缀 | `MC_USER_AGENT_SUFFIX` | 追加到 `User-Agent` 和 `x-odps-user-agent` |
| 业务上下文 JSON | `MC_CALL_CONTEXT` | `odps-call-context` |
| 上游 Trace | `TRACEPARENT` | `traceparent` |
| 厂商 Trace 状态 | `TRACESTATE` | `tracestate` |

`setCallContext(Map)` 生成 `{"version":1,"extensions":{...}}`。只有应用已有业务会话时才提供 `extensions.session_id`。上游有 Trace 上下文时，按 [W3C Trace Context](https://www.w3.org/TR/trace-context/) 提供对应值。两个 Trace 头可独立发送，SDK 本身不会创建 Span。

进程环境变量提供默认值。实例 API 可替换或清除默认值，显式清除后保持为空。`setCallContext` 和 `setCallContextJson` 替换整组业务上下文。`setTraceContext(parent, state)` 同时替换两个 Trace 值，空值对应的头会被省略。单参数 `setTraceContext(parent)` 同时清除原有的 `tracestate`。

在请求及其重试、轮询和后台读取完成前保持客户端配置稳定。并发业务需要不同的上下文时，使用独立的客户端。业务上下文属于客户端配置，修改配置会影响该客户端发起的后续请求。

## Tunnel 和 Storage API

MaxCompute REST、Tunnel 数据请求和 Storage API 支持 `odps-call-context`、User-Agent 后缀及 Trace 头。由 `Odps` 创建的客户端按各自的配置复制时机继承这些值。

独立使用 Storage API 或 Table API 时，可在 Builder 上覆盖环境默认值。

```java
MaxStorageClient.Builder storage = MaxStorageClient.builder()
    .userAgentSuffix("my-agent/1")
    .callContextJson("{\"version\":1,\"extensions\":{\"session_id\":\"conversation-123\"}}");

EnvironmentSettings.Builder table = EnvironmentSettings.newBuilder()
    .withUserAgentSuffix("my-agent/1")
    .withCallContextJson("{\"version\":1,\"extensions\":{\"session_id\":\"conversation-123\"}}");
```

两个 Builder 还需设置各自的连接参数。用 `traceContext(parent, state)` 或 `withTraceContext(parent, state)` 配置 Trace。向业务上下文方法传 `null` 或空字符串可清除该配置。

## 业务头迁移

此前使用 `x-odps-call-context` 的接收方应改读 `odps-call-context`。SDK 通过以上配置只发送新版业务头。新版头在签名前装配，不进入现有 ODPS AK／STS 的签名串。接收方的日志可见性和后续处理取决于接收端。
