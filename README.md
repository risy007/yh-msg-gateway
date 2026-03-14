# yh-msg-gateway

[![Go Version](https://img.shields.io/badge/Go-1.24+-blue.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

基于企业微信、NATS 和 AI 服务的综合消息网关平台。

## 📋 目录

- [项目简介](#项目简介)
- [系统架构](#系统架构)
- [外部依赖](#外部依赖)
- [快速开始](#快速开始)
- [核心功能](#核心功能)
- [API 文档](#api-文档)
- [配置指南](#配置指南)
- [部署说明](#部署说明)
- [开发指南](#开发指南)
- [更新日志](#更新日志)

## 项目简介

yh-msg-gateway 是一个功能强大的消息网关服务，提供以下核心功能：

- **企业微信集成**：完整的 API 封装，支持消息收发、通讯录管理、群聊、外部联系人等功能
- **多渠道支持**：企业微信、QQ Bot、飞书三大渠道统一接入和管理
- **AI 服务集成**：支持 Dify 和 OpenClaw (OpenAI 兼容) AI 服务
- **消息队列**：基于 NATS 的消息发布和 Micro 服务架构
- **支付通知**：富友支付结果通知处理和签名验证
- **监控告警**：PRTG 监控告警自动通知到企业微信
- **用户映射**：ChannelMapper 服务实现跨渠道用户身份统一管理
- **多租户管理**：QQ Bot 支持动态租户绑定、解绑、暂停/恢复

## 系统架构

### 整体架构图

```
┌─────────────────────────────────────────────────────────────────┐
│                        外部系统/平台                              │
├──────────┬──────────┬──────────┬──────────┬─────────────────────┤
│ 企业微信  │ QQ Bot   │  飞书    │ 富友支付  │      PRTG          │
└────┬─────┴────┬─────┴────┬─────┴────┬─────┴──────────┬──────────┘
     │          │          │          │                │
     ▼          ▼          ▼          ▼                ▼
┌──────────────────────────────────────────────────────────────────┐
│                    HTTP Server (Echo)                            │
│  ┌─────────┬──────────┬──────────┬─────────────────────────────┐ │
│  │/wxcall- │/qqbot/   │/feishu/  │ /fuioy/push/notify          │ │
│  │back     │{user_id} │{user_id} │                             │ │
│  └────┬────┴────┬─────┴────┬─────┴───────────┬─────────────────┘ │
└───────┼─────────┼──────────┼─────────────────┼───────────────────┘
        │         │          │                 │
        ▼         ▼          ▼                 ▼
┌──────────────────────────────────────────────────────────────────┐
│                      核心处理层                                   │
│  ┌────────────┐  ┌────────────┐  ┌─────────────────────────────┐│
│  │ 企业微信    │  │ QQ Bot     │  │ 飞书                        ││
│  │ Service    │  │ Service    │  │ Service                     ││
│  └─────┬──────┘  └─────┬──────┘  └───────────┬─────────────────┘│
└────────┼───────────────┼─────────────────────┼──────────────────┘
         │               │                     │
         ▼               ▼                     ▼
┌──────────────────────────────────────────────────────────────────┐
│                      NATS 消息队列                               │
│  ┌────────────────────────────────────────────────────────────┐  │
│  │ ChannelMapper Server  │  AI Services  │  PRTG/Fuiou        │  │
│  │ • user.lookup         │  • Dify       │  • Alert Handler   │  │
│  │ • openclaw.get_bot_id │  • Openclaw   │  • Notify Handler  │  │
│  └────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### 核心组件

#### 1. HTTP 层 (Echo)
- **企业微信回调**: `/wxcallback` - 接收加密消息和事件
- **QQ Bot 回调**: `/qqbot/{user_id}` - 多租户动态路由
- **飞书回调**: `/feishu/{user_id}` - 多租户动态路由
- **富友支付**: `/fuioy/push/notify` - 支付结果通知

#### 2. 服务层
- **企业微信服务**: 完整的 WorkWX API 封装
- **QQ Bot 服务**: 多租户管理，动态绑定/解绑
- **飞书服务**: 多租户机器人服务
- **ChannelMapper**: 渠道用户映射服务（客户端-服务端架构）

#### 3. NATS 层
- **消息发布**: 接收到的消息发布到 NATS 主题
- **Micro 服务**: 提供远程调用接口
- **分布式协调**: ChannelMapper 服务端提供集中式用户映射

## 外部依赖

### 🔴 必需依赖

这些服务必须提前部署并配置正确，否则应用无法正常启动。

#### 1. NATS Server
**用途**: 消息队列、Micro 服务通信、分布式协调

**版本要求**: v2.10+

**配置示例**:
```yaml
# config.yaml
nats:
  address: nats://localhost:4222
```

**启动命令**:
```bash
# Docker
docker run -d --name nats -p 4222:4222 nats:latest

# 二进制
nats-server -m 8222
```

**验证连接**:
```bash
nats ping
```

#### 2. etcd
**用途**: 配置中心、服务发现

**版本要求**: v3.5+

**配置示例**:
```yaml
# config.yaml
etcd:
  endpoints:
    - 10.21.254.105:2379
  username: ""        # 可选
  password: ""        # 可选
  dial_timeout: 5s
  prefix: /configs
```

**启动命令**:
```bash
# Docker
docker run -d \
  --name etcd \
  -p 2379:2379 \
  -p 2380:2380 \
  quay.io/coreos/etcd:v3.5.0 \
  /usr/local/bin/etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://localhost:2379

# 二进制
etcd --listen-client-urls http://0.0.0.0:2379 \
     --advertise-client-urls http://localhost:2379
```

**验证连接**:
```bash
etcdctl endpoint health
```

**配置数据结构**:
```bash
# 企业微信配置
etcdctl put /configs/common/dev/weixin '{"corp_id":"xxx","app":{"agent_id":1000001}}'

# QQ Bot 配置
etcdctl put /configs/myapp/dev/qqbot '{"enabled":true,"app_id":"xxx"}'

# 飞书配置
etcdctl put /configs/myapp/dev/feishu '{"enabled":true,"app_id":"xxx"}'

# Dify 配置
etcdctl put /configs/myapp/dev/dify '{"base_url":"https://api.dify.ai","api_key":"xxx"}'

# PRTG 配置
etcdctl put /configs/myapp/dev/prtg '{"subject":"prtg.alert"}'

# 富友支付配置
etcdctl put /configs/common/dev/fuiou '{"mchnt_key":"xxx"}'
```

### 🟡 可选依赖（功能依赖）

这些服务根据启用的功能决定是否需要配置。

#### 3. 企业微信
**用途**: 企业消息收发、通讯录管理

**申请地址**: [企业微信开发者中心](https://developer.work.weixin.qq.com/)

**所需配置**:
- CorpID: 企业唯一标识
- AgentID: 应用 ID
- CorpSecret: 应用密钥
- Token & EncodingAESKey: 消息加解密

**配置路径**: `/configs/common/{env}/weixin`

#### 4. QQ Bot
**用途**: QQ 机器人消息收发

**申请地址**: [QQ 机器人开放平台](https://bot.q.qq.com/)

**所需配置**:
- AppID: 机器人 ID
- AppSecret: 机器人密钥
- Token: 回调验证令牌

**配置路径**: `/configs/{app_name}/{env}/qqbot`

**支持多租户**: 支持动态绑定多个 QQ Bot 实例

#### 5. 飞书
**用途**: 飞书机器人消息收发

**申请地址**: [飞书开放平台](https://open.feishu.cn/)

**所需配置**:
- AppID: 应用 ID
- AppSecret: 应用密钥
- EncryptKey: 事件加密密钥
- VerificationToken: 验证令牌

**配置路径**: `/configs/{app_name}/{env}/feishu`

#### 6. Dify AI
**用途**: AI 对话服务

**官网**: [Dify.ai](https://dify.ai/)

**所需配置**:
- BaseURL: API 地址
- API Key: 访问密钥
- Bot Type: chat/completion/workflow

**配置路径**: `/configs/{app_name}/{env}/dify`

#### 7. OpenAI / OpenClaw
**用途**: OpenAI 兼容的 AI 服务

**支持平台**:
- OpenAI (https://api.openai.com)
- Azure OpenAI
- 其他兼容 OpenAI API 的服务

**配置路径**: `/configs/common/{env}/weixin.bots`

#### 8. PRTG
**用途**: 网络监控告警

**官网**: [PRTG Network Monitor](https://www.paessler.com/prtg)

**集成方式**:
- PRTG 发送告警到 NATS 主题
- 网关接收并转发到企业微信

**配置路径**: `/configs/{app_name}/{env}/prtg`

#### 9. 富友支付
**用途**: 支付结果通知

**官网**: [富友支付](https://www.fuiou.com/)

**所需配置**:
- MchntKey: 商户密钥（用于签名验证）

**配置路径**: `/configs/common/{env}/fuiou`

### 🔵 开发依赖

#### 10. kmyh-config (本地模块)
**用途**: 配置管理客户端库

**位置**: `../kmyh-config` (相对路径)

**说明**: 内部封装的 etcd 配置管理库

## 快速开始

### 环境要求

- **Go**: 1.24+
- **NATS Server**: v2.10+
- **etcd**: v3.5+
- **操作系统**: Linux/macOS/Windows

### 1. 安装依赖服务

```bash
# 启动 NATS
docker run -d --name nats -p 4222:4222 nats:latest

# 启动 etcd
docker run -d --name etcd -p 2379:2379 \
  quay.io/coreos/etcd:v3.5.0 \
  /usr/local/bin/etcd \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://localhost:2379
```

### 2. 克隆项目

```bash
git clone https://github.com/risy007/yh-msg-gateway.git
cd yh-msg-gateway
```

### 3. 配置

编辑 `config.yaml`:

```yaml
name: yh-gw
env: dev
fx_nolog: true

etcd:
  endpoints:
    - localhost:2379
  dial_timeout: 5s
  prefix: /configs

logger:
  level: debug
  format: console
  to_file: true
  directory: ./logs
  development: true
```

### 4. 初始化配置

```bash
# 设置企业微信配置（可选）
etcdctl put /configs/common/dev/weixin '{
  "corp_id": "your-corp-id",
  "app": {
    "agent_id": 1000001,
    "corp_secret": "your-secret"
  }
}'

# 设置 QQ Bot 配置（可选）
etcdctl put /configs/yh-gw/dev/qqbot '{
  "enabled": true,
  "app_id": "your-app-id",
  "app_secret": "your-secret"
}'
```

### 5. 构建和运行

```bash
# 下载依赖
go mod tidy

# 构建
make build

# 运行
./yh-msgw serve
```

### 6. 验证

```bash
# 查看服务状态
nats micro list

# 测试企业微信服务
nats req workwx.contact.list_depts '{}'

# 测试 ChannelMapper
nats req channelmapper.user.lookup '{"channel":"qq","channel_user_id":"test"}'
```

## 核心功能

### 1. 企业微信服务

**功能特性**:
- 完整的 WorkWX API 封装
- 自动 Token 刷新
- 消息加解密
- 通讯录变更事件监听

**NATS Micro 服务**:
```
workwx.wh.msg.tx          - 发送 Webhook 消息
workwx.app.msg.tx         - 发送 App 消息
workwx.contact.list_depts - 列出部门
workwx.chat.create_appchat - 创建群聊
workwx.external.list      - 列出外部联系人
...
```

**HTTP 回调**: `GET/POST /wxcallback`

### 2. QQ Bot 多租户服务

**功能特性**:
- ✅ 动态租户绑定（无需重启）
- ✅ 动态租户解绑
- ✅ 服务暂停/恢复
- ✅ 独立 Token 刷新生命周期
- ✅ 租户状态查询

**NATS Micro 服务**:
```
qqbot.tenant.bind      - 绑定新租户
qqbot.tenant.unbind    - 解绑租户
qqbot.tenant.pause     - 暂停服务
qqbot.tenant.resume    - 恢复服务
qqbot.tenant.status    - 查询状态
qqbot.tenant.list      - 列出租户
qqbot.msg.send         - 发送消息
...
```

**动态绑定示例**:
```bash
nats req qqbot.tenant.bind '{
  "user_id": "tenant001",
  "app_id": "102456789",
  "app_secret": "your-secret",
  "token": "your-token"
}'
# 响应: {"success":true,"route_path":"/qqbot/tenant001"}
```

**HTTP 回调**: `POST /qqbot/{user_id}`

### 3. 飞书服务

**功能特性**:
- 多租户支持
- 事件订阅处理
- 富媒体消息支持

**NATS Micro 服务**:
```
feishu.msg.send        - 发送消息
feishu.msg.send_text   - 发送文本
feishu.msg.send_image  - 发送图片
...
```

**HTTP 回调**: `POST /feishu/{user_id}`

### 4. ChannelMapper 服务

**架构**: 客户端-服务端分离

**服务端** (`internal/channelmapper/server/`):
- 集中式用户映射管理
- 内存 + 缓存存储
- 支持分布式部署

**客户端** (`internal/channelmapper/`):
- 纯客户端，通过 NATS 调用服务端
- 无本地存储

**NATS Micro 服务**:
```
channelmapper.user.lookup          - 查询映射
channelmapper.user.bind            - 绑定映射
channelmapper.user.unbind          - 解绑映射
channelmapper.user.get_or_create   - 获取或创建
channelmapper.openclaw.get_bot_id  - 获取 Bot ID
channelmapper.openclaw.set_bot_id  - 设置 Bot ID
```

### 5. AI 服务集成

**Dify**:
- 支持对话型、补全型、工作流 Bot
- 文件上传支持
- 流式响应

**OpenClaw**:
- OpenAI 兼容 API
- 多模型切换
- Base64 图片支持

### 6. 其他服务

**富友支付通知**:
- MD5 签名验证
- 异步处理
- 自动转发到 Dify

**PRTG 告警**:
- 接收 PRTG 告警消息
- 格式化并转发到企业微信

## API 文档

详细的 API 文档请参见 [docs/API.md](docs/API.md)，包含：

- 完整的 HTTP API 说明
- NATS Micro 服务接口定义
- 请求/响应示例
- 错误处理说明

## 配置指南

### 配置层次结构

```
/configs
├── common              # 公共配置
│   └── {env}
│       ├── weixin     # 企业微信
│       └── fuiou      # 富友支付
└── {app_name}         # 应用配置
    └── {env}
        ├── qqbot      # QQ Bot
        ├── feishu     # 飞书
        ├── dify       # Dify AI
        └── prtg       # PRTG
```

### 环境变量

```bash
export YHGW_ENV=dev                    # 环境名
export YHGW_ETCD_ENDPOINTS=localhost:2379  # etcd 地址
export YHGW_LOG_LEVEL=debug            # 日志级别
```

### 完整配置示例

详见 [docs/API.md](docs/API.md) 的配置章节。

## 部署说明

### Docker 部署

```dockerfile
FROM golang:1.24-alpine AS builder
WORKDIR /app
COPY . .
RUN go build -o yh-msgw .

FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/yh-msgw .
COPY --from=builder /app/config.yaml .
CMD ["./yh-msgw", "serve"]
```

### 生产环境建议

1. **NATS**: 使用 NATS Cluster 模式，至少 3 节点
2. **etcd**: 使用 etcd Cluster，至少 3 节点
3. **日志**: 使用 ELK 或 Grafana Loki 收集日志
4. **监控**: 集成 Prometheus + Grafana
5. **备份**: 定期备份 etcd 数据

### 高可用架构

```
                    ┌─────────────────┐
                    │   Load Balancer │
                    └────────┬────────┘
                             │
        ┌────────────────────┼────────────────────┐
        │                    │                    │
   ┌────▼────┐          ┌────▼────┐          ┌────▼────┐
   │ Gateway │          │ Gateway │          │ Gateway │
   │ 实例 1  │          │ 实例 2  │          │ 实例 3  │
   └────┬────┘          └────┬────┘          └────┬────┘
        │                    │                    │
        └────────────────────┼────────────────────┘
                             │
              ┌──────────────┼──────────────┐
              │              │              │
        ┌─────▼─────┐  ┌─────▼─────┐  ┌─────▼─────┐
        │  NATS     │  │   etcd    │  │  Channel  │
        │ Cluster   │  │  Cluster  │  │  Mapper   │
        └───────────┘  └───────────┘  │  Server   │
                                      └───────────┘
```

## 开发指南

### 添加新渠道

1. 在 `internal/` 下创建新包（如 `internal/dingtalk/`）
2. 实现 `Service` 结构体和 `NewXXXService` 构造函数
3. 实现 `Start()` 和 `Stop()` 方法
4. 在 `internal/launcher.go` 注册模块
5. 更新文档

### 调试技巧

```bash
# 查看 NATS 主题
nats sub ">"

# 查看 Micro 服务
nats micro list

# 跟踪日志
tail -f logs/yh-wxgw.log

# etcd 配置查看
etcdctl get --prefix /configs
```

## 常见问题

### Q: NATS 连接失败
**A**: 检查 NATS 服务是否启动，地址和端口是否正确

### Q: etcd 配置读取失败
**A**: 检查 etcd 服务状态，确认配置路径格式正确

### Q: QQ Bot 动态绑定失败
**A**: 检查 AppID/AppSecret 是否正确，Token 是否有效

### Q: 企业微信消息接收不到
**A**: 检查回调 URL 配置，Token 和 EncodingAESKey 是否正确

## 更新日志

### v1.1.0 (2025-03-14)
- ✅ 重构 ChannelMapper 为客户端-服务端架构
- ✅ QQ Bot 支持多租户动态管理
- ✅ 支持动态绑定/解绑/暂停/恢复租户
- ✅ 独立的 Token 刷新生命周期管理

### v1.0.0 (2025-03-14)
- 🎉 初始版本发布
- 企业微信完整 API 支持
- QQ Bot 和飞书多渠道接入
- Dify 和 OpenClaw AI 服务集成
- ChannelMapper 用户映射服务
- 富友支付通知处理
- PRTG 告警集成

## 许可证

MIT License

---

**项目地址**: https://github.com/risy007/yh-msg-gateway  
**模块路径**: `github.com/risy007/yh-msg-gateway`  
**可执行文件**: `yh-msgw`
