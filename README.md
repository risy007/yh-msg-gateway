# yh-msg-gateway

[![Go Version](https://img.shields.io/badge/Go-1.24+-blue.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

基于企业微信、NATS 和 AI 服务的综合消息网关平台。

## 项目简介

yh-msg-gateway 是一个功能强大的消息网关服务，提供以下核心功能：

- **企业微信集成**：完整的 API 封装，支持消息收发、通讯录管理、群聊、外部联系人等功能
- **多渠道支持**：企业微信、QQ Bot、飞书三大渠道统一接入和管理
- **AI 服务集成**：支持 Dify 和 OpenClaw (OpenAI 兼容) AI 服务
- **消息队列**：基于 NATS 的消息发布和 Micro 服务架构
- **支付通知**：富友支付结果通知处理和签名验证
- **监控告警**：PRTG 监控告警自动通知到企业微信
- **用户映射**：ChannelMapper 服务实现跨渠道用户身份统一管理

## 技术栈

- **语言**: Go 1.24+
- **Web 框架**: Echo
- **消息队列**: NATS
- **依赖注入**: Uber Fx
- **配置中心**: etcd
- **日志**: Uber Zap

## 项目结构

```
yh-msg-gateway/
├── cmd/                      # 命令行入口
├── docs/
│   └── API.md               # 详细 API 文档
├── errors/                   # 错误定义
├── internal/                 # 内部包（核心代码）
│   ├── channelmapper/       # 渠道用户映射服务
│   ├── dify/                # Dify AI 服务集成
│   ├── feishu/              # 飞书机器人服务
│   ├── fuiou/               # 富友支付通知处理
│   ├── httphandler/         # HTTP 处理器
│   ├── middlewares/         # HTTP 中间件
│   ├── natsmq/              # NATS 消息队列
│   ├── openclaw/            # Openclaw AI 服务
│   ├── prtg/                # PRTG 告警服务
│   ├── qqbot/               # QQ Bot 服务
│   ├── routes/              # HTTP 路由
│   └── weixin/              # 企业微信核心服务
├── utils/                    # 工具函数
├── config.yaml              # 配置文件
├── go.mod                   # Go 模块定义
├── Makefile                 # 构建脚本
└── main.go                  # 主入口
```

## 快速开始

### 环境要求

- Go 1.24+
- NATS Server
- etcd (用于配置管理)

### 安装依赖

```bash
go mod tidy
```

### 配置

编辑 `config.yaml` 文件：

```yaml
name: yh-gw
env: dev
fx_nolog: true

etcd:
  endpoints:
    - 10.21.254.105:2379
  username:
  password:
  dial_timeout: 5s
  prefix: /configs

logger:
  level: debug
  format: console
  to_file: true
  directory: ./logs
  development: true
```

### 构建

```bash
# 使用 Makefile
make build

# 或直接使用 go 命令
go build -o yh-msgw .
```

### 运行

```bash
# 使用 Makefile
make run

# 或直接运行
./yh-msgw
```

## 核心功能

### 1. 企业微信服务

提供完整的 NATS Micro 服务接口：

- **Webhook 消息**: `workwx.wh.msg.tx` - 发送 Webhook 消息
- **App 消息**: `workwx.app.msg.tx` - 发送 App 消息（支持多种消息类型）
- **通讯录**: `workwx.contact.*` - 部门、用户管理
- **群聊**: `workwx.chat.*` - 应用群聊和客户群管理
- **外部联系人**: `workwx.external.*` - 客户管理、标签管理
- **媒体文件**: `workwx.media.*` - 文件上传下载
- **应用管理**: `workwx.agent.*` - 应用信息和 JSAPI
- **用户身份**: `workwx.user.*` - OAuth、OpenID 转换

**HTTP 回调**:
- `GET/POST /wxcallback` - 接收企业微信消息和事件

### 2. AI 服务集成

#### Dify 服务
- 支持对话型、补全型、工作流三种 Bot 类型
- 多 Bot 配置，根据 UserID 路由
- 支持文件上传（图片、文档、视频、语音）
- 流式响应支持

#### OpenClaw 服务
- OpenAI 兼容 API 集成
- 多模型支持
- Base64 图片处理
- 流式对话

### 3. QQ Bot 服务

- 多用户配置支持
- 支持 C2C、群聊、频道消息
- OpenClaw AI 集成
- NATS Micro 服务接口：`qqbot.msg.send`, `qqbot.msg.send_c2c` 等

**HTTP 回调**:
- `POST /qqbot/{user_id}` - 接收 QQ Bot 事件

### 4. 飞书服务

- 多用户配置支持
- 支持文本、Markdown、图片、文件消息
- OpenClaw AI 集成
- NATS Micro 服务接口：`feishu.msg.send`, `feishu.msg.send_text` 等

**HTTP 回调**:
- `POST /feishu/{user_id}` - 接收飞书事件

### 5. ChannelMapper 服务

统一管理不同渠道的用户映射关系：

- `channelmapper.user.lookup` - 查询用户映射
- `channelmapper.user.bind` - 绑定用户映射
- `channelmapper.user.unbind` - 解绑用户映射
- `channelmapper.user.list` - 列出用户映射
- `channelmapper.user.get_or_create` - 获取或创建系统用户ID
- `channelmapper.openclaw.get_bot_id` - 获取 OpenClaw Bot ID
- `channelmapper.openclaw.set_bot_id` - 设置 OpenClaw Bot ID

### 6. 富友支付通知

- MD5 签名验证
- 异步处理防止阻塞
- 自动转发到 Dify 服务

**HTTP 回调**:
- `POST /fuioy/push/notify` - 接收支付通知

### 7. PRTG 告警

- 接收 PRTG 告警通知
- 自动格式化 Markdown 消息
- 发送到企业微信

**NATS 订阅**:
- `prtg.alert` - 接收告警消息

## API 文档

详细的 API 文档请参见 [docs/API.md](docs/API.md)，包含：

- 完整的 HTTP API 说明
- NATS Micro 服务接口定义
- 配置结构和示例
- 错误处理说明
- 使用示例（HTTP、cURL、Go 客户端）

## 常用命令

```bash
# 构建
make build

# 运行
make run

# 清理
make clean

# 整理依赖
make mod

# 运行测试
make test

# 使用 go 命令
go build -o yh-msgw .
go run .
```

## 配置说明

所有配置存储在 etcd 中，路径格式：`/configs/{app_name}/{env}/{service}`

### 主要配置项

- **企业微信** (`/configs/common/{env}/weixin`): CorpID、Agent、Webhook、Contact 等
- **QQ Bot** (`/configs/{app_name}/{env}/qqbot`): AppID、Secret、Webhook 路径等
- **飞书** (`/configs/{app_name}/{env}/feishu`): AppID、Secret、加密密钥等
- **Dify** (`/configs/{app_name}/{env}/dify`): BaseURL、API Key、Bots 配置等
- **PRTG** (`/configs/{app_name}/{env}/prtg`): 告警通知主题等
- **富友支付** (`/configs/common/{env}/fuiou`): 商户密钥等

配置变更后自动热更新，无需重启服务。

## 开发指南

### 添加新服务

1. 在 `internal/` 下创建新包
2. 实现服务结构体和构造函数
3. 注册到 `internal/launcher.go` 的 Fx 模块
4. 如有 HTTP 路由，在 `internal/routes/` 添加
5. 更新文档

### 代码规范

- 使用 Uber Fx 进行依赖注入
- 服务配置通过 etcd 管理
- 日志使用 Uber Zap
- 错误处理使用自定义 errors 包

## 依赖服务

- [NATS Server](https://nats.io/) - 消息队列和 Micro 服务
- [etcd](https://etcd.io/) - 配置中心
- [企业微信 API](https://developer.work.weixin.qq.com/) - 企业微信接口
- [QQ Bot API](https://bot.q.qq.com/) - QQ 机器人接口
- [飞书 API](https://open.feishu.cn/) - 飞书开放平台
- [Dify](https://dify.ai/) - AI 服务
- [OpenAI API](https://platform.openai.com/) - OpenClaw 兼容接口

## 许可证

MIT License

## 更新日志

### v1.0.0 (2025-03-14)
- 初始版本发布
- 企业微信完整 API 支持
- QQ Bot 和飞书多渠道接入
- Dify 和 OpenClaw AI 服务集成
- ChannelMapper 用户映射服务
- 富友支付通知处理
- PRTG 告警集成

---

**模块路径**: `github.com/risy007/yh-msg-gateway`  
**可执行文件**: `yh-msgw`
