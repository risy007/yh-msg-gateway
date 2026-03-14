# yh-msg-gateway 项目 API 文档

yh-msg-gateway 是一个基于企业微信、NATS 和 AI 服务的综合网关平台，提供企业微信 API 封装、HTTP 回调处理、PRTG 告警集成、富友支付通知处理、Dify/Openclaw AI 服务集成等功能。

**模块名称**: `github.com/risy007/yh-msg-gateway`

**可执行文件**: `yh-msgw`

---

## 目录

- [项目概述](#项目概述)
- [系统架构](#系统架构)
- [核心模块](#核心模块)
- [HTTP API](#http-api)
  - [企业微信回调](#企业微信回调)
  - [富友支付回调](#富友支付回调)
- [NATS Micro 服务](#nats-micro-服务)
  - [服务注册](#服务注册)
  - [Webhook 消息模块](#webhook-消息模块)
  - [App 消息模块](#app-消息模块)
  - [通讯录模块](#通讯录模块)
  - [群聊模块](#群聊模块)
  - [外部联系人模块](#外部联系人模块)
  - [媒体文件模块](#媒体文件模块)
  - [应用管理模块](#应用管理模块)
  - [用户身份模块](#用户身份模块)
- [内部服务接口](#内部服务接口)
  - [PRTG 告警服务](#prtg-告警服务)
  - [Dify AI 服务](#dify-ai-服务)
  - [Openclaw AI 服务](#openclaw-ai-服务)
  - [富友支付服务](#富友支付服务)
- [消息发布主题](#消息发布主题)
- [配置说明](#配置说明)
  - [企业微信配置 (weixin)](#企业微信配置-weixin)
  - [富友支付配置 (fuiou)](#富友支付配置-fuiou)
  - [NATS 配置 (nats)](#nats-配置-nats)
  - [PRTG 配置 (prtg)](#prtg-配置-prtg)
  - [Dify 配置 (dify)](#dify-配置-dify)
  - [Openclaw 配置 (weixin.bots)](#openclaw-配置-weixinbots)
- [错误处理](#错误处理)
- [使用示例](#使用示例)

---

## 项目概述

**项目名称**: yh-msg-gateway (消息网关)  
**技术栈**: Go + Echo + NATS + Uber Fx  
**主要功能**:
1. 企业微信 API 封装和消息收发
2. QQ Bot 机器人集成（支持 webhook 回调）
3. NATS Micro 服务注册和调用
4. HTTP 回调处理（企业微信、富友支付、QQ Bot、飞书）
5. 渠道用户映射服务（ChannelMapper）
6. 多租户 AI 服务集成（OpenClaw、Dify）
7. PRTG 监控告警通知
8. Dify/Openclaw AI 服务集成

---

## 系统架构

```
yh-msg-gateway
├── HTTP Server (Echo)
│   ├── /wxcallback       # 企业微信回调
│   ├── /fuioy/push/notify # 富友支付回调（混淆路由）
│   ├── /qqbot/{user_id}  # QQ Bot webhook 回调
│   └── /feishu/{user_id} # 飞书 webhook 回调
├──
├── NATS Micro Service
│   ├── workwx.wh.*       # Webhook 消息
│   ├── workwx.app.*      # App 消息
│   ├── workwx.contact.*  # 通讯录
│   ├── workwx.chat.*     # 群聊
│   ├── workwx.external.* # 外部联系人
│   ├── workwx.media.*    # 媒体文件
│   ├── workwx.agent.*    # 应用管理
│   ├── workwx.user.*     # 用户身份
│   ├── qqbot.*           # QQ Bot 服务
│   ├── feishu.*          # 飞书服务
│   └── channelmapper.*   # 渠道用户映射服务
├──
├── Internal Services
│   ├── PRTG Alert        # PRTG 告警处理
│   ├── Dify Service      # Dify AI 集成
│   ├── Openclaw Service  # Openclaw AI 集成
│   ├── Fuiou Service     # 富友支付通知
│   ├── QQBot Service     # QQ Bot 服务
│   ├── Feishu Service    # 飞书服务
│   └── ChannelMapper     # 渠道用户映射服务
└──
```

---

## 核心模块

| 模块 | 路径 | 说明 |
|------|------|------|
| weixin | `internal/weixin/` | 企业微信核心服务，包含 Webhook、App 消息收发 |
| qqbot | `internal/qqbot/` | QQ Bot 机器人服务，支持多用户配置和 OpenClaw 集成 |
| feishu | `internal/feishu/` | 飞书机器人服务，支持多用户配置和 OpenClaw 集成 |
| channelmapper | `internal/channelmapper/` | 渠道用户映射服务，支持微信、QQ Bot、飞书等渠道的用户统一管理 |
| fuiou | `internal/fuiou/` | 富友支付通知处理 |
| prtg | `internal/prtg/` | PRTG 监控告警处理 |
| dify | `internal/dify/` | Dify AI 服务集成 |
| openclaw | `internal/openclaw/` | Openclaw AI 服务集成 |
| routes | `internal/routes/` | HTTP 路由注册 |
| middlewares | `internal/middlewares/` | HTTP 中间件（CORS、日志、IP 白名单等） |

---

## HTTP API

### 企业微信回调

**URL**: `ANY /wxcallback`

企业微信接收消息和事件的回调端点，用于接收用户发送的消息和各类事件通知。

**请求方式**: GET（验证回调 URL）、POST（接收消息/事件）

**请求参数 (GET)**:
| 参数 | 类型 | 说明 |
|------|------|------|
| msg_signature | string | 消息签名 |
| timestamp | string | 时间戳 |
| nonce | string | 随机字符串 |
| echostr | string | 加密的随机字符串（用于验证）|

**请求参数 (POST)**:
- Body: XML 格式的加密消息

**响应**:
- GET: echostr 解密后的明文
- POST: success 或空响应

**功能**:
- 接收用户发送的文本、图片、语音、视频、文件等消息
- 接收通讯录变更事件（新增/删除/修改用户、部门）
- 接收外部联系人事件（新增客户、标签变更等）
- 将接收到的消息发布到 NATS 主题

---

### 富友支付回调

**URL**: `POST /fuioy/push/notify`

富友支付回调端点，用于接收支付结果通知（路由使用 `fuioy` 作为混淆，防止暴力猜测）。

**请求参数**:
| 参数 | 类型 | 说明 |
|------|------|------|
| req | string | URL 编码的 JSON 数据 |

**请求体示例**:
```
POST /fuioy/push/notify
Content-Type: application/x-www-form-urlencoded

req=%7B%22mchnt_cd%22%3A%22...%22%7D
```

**响应**:
| 状态 | 响应体 | 说明 |
|------|--------|------|
| 成功 | `"1"` | 处理成功 |
| 失败 | `"0"` | 处理失败或签名错误 |

**功能**:
1. 接收支付结果通知
2. 验证 MD5 签名（移除 `key_sign` 字段后计算）
3. 异步转发到 Dify 服务进行处理
4. 支持超时保护（5秒超时）

**通知内容**:
```json
{
  "mchnt_cd": "商户号",
  "order_type": "订单类型",
  "order_amt": "订单金额",
  "out_trade_no": "商户订单号",
  "transaction_id": "富友订单号",
  "key_sign": "签名",
  ...
}
```

---

## NATS Micro 服务

### 服务注册

**服务名称**: 从配置读取（默认 `workwx`）  
**基础 Subject**: `workwx.*`  
**服务描述**: 企业微信 API 服务

**注册分组**:
- `workwx.wh` - Webhook 消息
- `workwx.app` - App 消息和通讯录
- `workwx.contact` - 通讯录
- `workwx.chat` - 群聊
- `workwx.external` - 外部联系人
- `workwx.media` - 媒体文件
- `workwx.agent` - 应用管理
- `workwx.user` - 用户身份

---

### Webhook 消息模块

**Subject 前缀**: `workwx.wh.msg`

#### 发送 Webhook 消息
- **Subject**: `workwx.wh.msg.tx`
- **方法**: `HandleWebhookTx`
- **请求格式**: JSON
- **请求参数**:

```json
{
  "msg_type": "text|markdown|markdown_v2",
  "content": {
    "content": "消息内容"
  }
}
```

**msg_type 支持类型**:
- `text` - 纯文本消息
- `markdown` - Markdown 格式消息
- `markdown_v2` - Markdown V2 格式消息

**响应格式**:
```json
{
  "code": 0,
  "message": "success"
}
```

---

### App 消息模块

**Subject 前缀**: `workwx.app.msg`

#### 发送 App 消息
- **Subject**: `workwx.app.msg.tx`
- **方法**: `HandleAppMsgTx`
- **请求格式**: JSON
- **请求参数**:

```json
{
  "recipient": {
    "user_ids": ["用户ID列表"],
    "party_ids": ["部门ID列表"],
    "tag_ids": ["标签ID列表"],
    "chat_id": "群聊ID"
  },
  "msg_type": "text|markdown|markdown_v2|image|file|video|voice|news|mpnews|textcard|taskcard|templatecard",
  "content": {
    "content": "文本内容",
    "image_url": "图片URL",
    "file_url": "文件URL",
    "video_url": "视频URL",
    "voice_url": "语音URL",
    "title": "标题",
    "description": "描述",
    "url": "链接URL",
    "btntxt": "按钮文本"
  }
}
```

**响应格式**:
```json
{
  "status": "ok"
}
```

---

### 通讯录模块

**Subject 前缀**: `workwx.contact`

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 列出部门 | `workwx.contact.list_depts` | `{"id": 部门ID}` | 部门列表 |
| 列出所有部门 | `workwx.contact.list_all_depts` | 无 | 所有部门列表 |
| 简单列表部门 | `workwx.contact.simple_list_depts` | `{"id": 部门ID}` | 简化部门信息 |
| 简单列表所有部门 | `workwx.contact.simple_list_all_depts` | 无 | 所有简化部门信息 |
| 创建部门 | `workwx.contact.create_dept` | 见下方 | `{"dept_id": 部门ID}` |
| 获取用户信息 | `workwx.contact.get_user` | `{"user_id": "用户ID"}` 或 `{"userid": "用户ID"}` | 用户详情 |
| 列出部门用户 | `workwx.contact.list_users` | `{"dept_id": 部门ID, "fetch_child": true/false}` | 用户列表 |
| 通过手机获取用户ID | `workwx.contact.get_userid_by_mobile` | `{"mobile": "手机号"}` | `{"user_id": "用户ID"}` |
| 通过邮箱获取用户ID | `workwx.contact.get_userid_by_email` | 见下方 | `{"user_id": "用户ID"}` |
| 更新用户 | `workwx.contact.update_user` | 完整用户对象 | `{"status": "ok"}` |
| 获取用户加入二维码 | `workwx.contact.get_user_join_qrcode` | `{"size_type": 尺寸类型}` | `{"url": "二维码URL"}` |

**创建部门请求**:
```json
{
  "name": "部门名称",
  "parent_id": 父部门ID,
  "order": 排序,
  "id": 指定部门ID
}
```

**通过邮箱获取用户ID请求**:
```json
{
  "email": "邮箱地址",
  "email_type": 0
}
```

---

### 群聊模块

**Subject 前缀**: `workwx.chat`

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 创建应用群聊 | `workwx.chat.create_appchat` | 见下方 | `{"chat_id": "群聊ID"}` |
| 更新应用群聊 | `workwx.chat.update_appchat` | 见下方 | `{"status": "ok"}` |
| 获取应用群聊 | `workwx.chat.get_appchat` | `{"chat_id": "群聊ID"}` | 群聊信息 |
| 获取应用群聊详情 | `workwx.chat.get_appchat_info` | `{"chat_id": "群聊ID"}` | 群聊详情 |
| 列出应用群聊 | `workwx.chat.list_appchat` | `{"offset": 偏移量, "limit": 数量限制}` | 群聊列表 |
| 获取客户群信息 | `workwx.chat.get_group_chat_info` | 见下方 | 客户群信息 |
| 列出客户群 | `workwx.chat.list_group_chat` | 见下方 | 客户群列表 |

**创建应用群聊请求**:
```json
{
  "name": "群聊名称",
  "owner": "群主用户ID",
  "user_list": ["成员用户ID列表"]
}
```

**更新应用群聊请求**:
```json
{
  "chat_id": "群聊ID",
  "name": "新名称",
  "owner": "新群主",
  "add_user_list": ["新增成员"],
  "del_user_list": ["删除成员"]
}
```

**获取客户群信息请求**:
```json
{
  "chat_id": "群聊ID",
  "chat_need_name": 1
}
```

---

### 外部联系人模块

**Subject 前缀**: `workwx.external`

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 列出自有外部联系人 | `workwx.external.list` | `{"user_id": "用户ID"}` | 外部用户ID列表 |
| 获取外部联系人详情 | `workwx.external.get` | `{"external_user_id": "外部用户ID"}` | 外部联系人详情 |
| 修改外部联系人备注 | `workwx.external.remark` | ExternalContactRemark 对象 | `{"status": "ok"}` |
| 列出自有跟进成员 | `workwx.external.list_follow_user` | 无 | 跟进成员列表 |
| 列出企业标签 | `workwx.external.list_corp_tags` | `{"tag_ids": "标签ID列表"}` | 标签组列表 |
| 添加企业标签 | `workwx.external.add_corp_tag` | 见下方 | 标签组信息 |
| 编辑企业标签 | `workwx.external.edit_corp_tag` | 见下方 | `{"status": "ok"}` |
| 删除企业标签 | `workwx.external.del_corp_tag` | 见下方 | `{"status": "ok"}` |
| 标记客户标签 | `workwx.external.mark_tag` | 见下方 | `{"status": "ok"}` |
| 转移客户 | `workwx.external.transfer_customer` | 见下方 | 转移结果 |
| 列出自有未分配客户 | `workwx.external.list_unassigned` | 见下方 | 未分配客户列表 |
| 批量列出自有外部联系人 | `workwx.external.batch_list` | 见下方 | 批量列表结果 |

**添加企业标签请求**:
```json
{
  "group_id": "标签组ID",
  "group_name": "标签组名称"
}
```

**编辑企业标签请求**:
```json
{
  "id": "标签ID",
  "name": "新名称",
  "order": 排序
}
```

**删除企业标签请求**:
```json
{
  "tag_id": ["标签ID列表"],
  "group_id": ["标签组ID列表"]
}
```

**标记客户标签请求**:
```json
{
  "user_id": "用户ID",
  "external_user_id": "外部用户ID",
  "add_tag": ["添加的标签ID"],
  "remove_tag": ["移除的标签ID"]
}
```

**转移客户请求**:
```json
{
  "handover_user_id": "原跟进人",
  "takeover_user_id": "新跟进人",
  "external_user_ids": ["外部用户ID列表"]
}
```

---

### 媒体文件模块

**Subject 前缀**: `workwx.media`

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 上传临时文件 | `workwx.media.upload_temp_file` | `{"file_url": "文件URL"}` | `{"media_id": "媒体ID"}` |
| 上传临时视频 | `workwx.media.upload_temp_video` | `{"file_url": "视频URL"}` | 媒体上传结果 |
| 上传临时语音 | `workwx.media.upload_temp_voice` | `{"file_url": "语音URL"}` | 媒体上传结果 |
| 上传永久图片 | `workwx.media.upload_permanent_image` | `{"file_url": "图片URL"}` | `{"url": "图片URL"}` |
| 获取临时媒体 | `workwx.media.get_temp_media` | `{"media_id": "媒体ID"}` | 媒体文件二进制数据 |

---

### 应用管理模块

**Subject 前缀**: `workwx.agent`

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 获取应用列表 | `workwx.agent.list` | 无 | 应用列表 |
| 获取应用信息 | `workwx.agent.get` | `{"agent_id": 应用ID}` | 应用信息 |
| 获取当前应用信息 | `workwx.agent.get_current` | 无 | 当前应用信息 |
| 获取 JSAPI Ticket | `workwx.agent.get_jsapi_ticket` | 无 | `{"ticket": "ticket值"}` |
| 获取 JSAPI Ticket Agent Config | `workwx.agent.get_jsapi_ticket_agent_config` | 无 | `{"ticket": "ticket值"}` |

---

### 用户身份模块

**Subject 前缀**: `workwx.user`

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 通过 Code 获取用户信息 | `workwx.user.get_user_info_by_code` | `{"code": "授权码"}` | 用户身份信息 |
| JSCode 转 Session | `workwx.user.jscode2session` | `{"jscode": "JSCode"}` | Session 信息 |
| 授权码转用户信息 | `workwx.user.authcode2userinfo` | `{"code": "授权码"}` | 授权用户信息 |
| UserID 转 OpenID | `workwx.user.convert_userid_to_openid` | `{"user_id": "用户ID"}` | `{"openid": "OpenID"}` |
| OpenID 转 UserID | `workwx.user.convert_openid_to_userid` | `{"open_id": "OpenID"}` | `{"user_id": "用户ID"}` |
| OpenGID 转 ChatID | `workwx.user.convert_openid_to_chatid` | `{"open_gid": "OpenGID"}` | `{"chat_id": "ChatID"}` |

---

## 内部服务接口

### PRTG 告警服务

**服务路径**: `internal/prtg/`

**功能**: 接收 PRTG 监控系统的告警通知，并通过企业微信发送告警消息。

**NATS Micro 服务**:
- **Subject**: 从配置读取（默认 `prtg.alert`）
- **Group**: `PRTGAlertToWexinWebhookService`

**接收消息格式**:
```json
{
  "event_time": "2024-01-01 12:00:00",
  "action": "Down",
  "probe_device": "探针设备",
  "device_group": "设备群组",
  "node": "节点设备",
  "sensor_name": "探针名称",
  "current_status": "当前状态",
  "down_time": "停机时间",
  "attached_msg": "附加信息",
  "sensor_id": "探针ID"
}
```

**消息发送**:
- 自动将告警信息格式化为 Markdown 消息
- 发送到配置的企业微信 Webhook 或 App

---

### Dify AI 服务

**服务路径**: `internal/dify/`

**功能**: 集成 Dify AI 服务，处理企业微信用户消息，实现智能对话。

**主要特性**:
1. **消息处理**: 接收企业微信消息，转发到 Dify API
2. **多 Bot 支持**: 根据 UserID 路由到不同的 Dify Bot
3. **文件支持**: 支持图片、文件、视频、语音等媒体文件的上传和分析
4. **流式响应**: 支持流式对话响应
5. **消息缓存**: 使用 BigCache 缓存对话上下文

**配置结构**:
```json
{
  "base_url": "https://api.dify.ai",
  "api_key": "your-api-key",
  "bot_type": "chat",
  "timeout": "60s",
  "cache_period": "5m",
  "handle_workwx_msg": true,
  "bots": [
    {
      "user_id": "default",
      "api_key": "bot-api-key",
      "base_url": "https://api.dify.ai",
      "timeout": "60s"
    }
  ]
}
```

**支持的 Bot 类型**:
- `chat` - 对话型 Bot
- `completion` - 补全型 Bot
- `workflow` - 工作流 Bot

---

### Openclaw AI 服务

**服务路径**: `internal/openclaw/`

**功能**: 集成 Openclaw AI 服务（OpenAI 兼容 API），处理企业微信用户消息。

**主要特性**:
1. **多 Bot 支持**: 根据 UserID 匹配不同的 Bot 配置
2. **流式响应**: 支持流式对话
3. **文件支持**: 支持图片、文件上传
4. **Base64 图片**: 支持将图片转换为 Base64 发送给 AI
5. **超时保护**: 支持请求超时和总超时

**配置结构** (在 weixin.bots 中):
```json
{
  "handle_workwx_msg": true,
  "ack_message": "我已经收到了您发来的消息，正抓紧时间处理...",
  "timeout_message": "后端执行任务超时了...",
  "timeout": "60s",
  "stream_chunk_timeout": "30s",
  "total_timeout": "300s",
  "max_retries": 3,
  "cache_period": "5m",
  "list": [
    {
      "user_id": "default",
      "base_url": "https://api.openai.com",
      "api_key": "sk-...",
      "model": "gpt-4",
      "temperature": 0.7,
      "max_tokens": 2000,
      "system_prompt": "系统提示词"
    }
  ]
}
```

---

### 富友支付服务

**服务路径**: `internal/fuiou/`

**功能**: 处理富友支付结果通知，验证签名，并异步转发到 Dify 服务。

**主要特性**:
1. **签名验证**: MD5 签名验证，支持特殊字段处理
2. **异步处理**: 使用 Goroutine 异步处理，防止阻塞回调响应
3. **超时保护**: 5 秒超时保护
4. **Dify 集成**: 自动转发到 Dify 服务进行处理

**签名算法**:
1. 移除 `shop_cd":"",` 和 `shop_name":"",` 字段
2. 移除 `key_sign` 字段及其值
3. 移除末尾的 `}` 和多余的逗号
4. 拼接密钥计算 MD5

**支持的通知类型**:
- 支付成功通知
- 退款通知
- 订单状态变更通知

---

## 消息发布主题

服务还会通过 NATS 发布以下消息：

### 1. 接收到的消息
- **Subject**: `workwx.app.msg.rx` (可配置)
- **内容**: AppRxMessage JSON

```json
{
  "from_user_id": "发送者ID",
  "msg_type": "text|image|voice|video|file|location|link",
  "content": {
    "content": "文本内容",
    "pic_url": "图片URL",
    "media_id": "媒体ID",
    "file_name": "文件名",
    "latitude": "纬度",
    "longitude": "经度"
  },
  "msg_id": 消息ID
}
```

### 2. 事件通知
- **Subject**: 从配置读取（默认 `workwx.app.event`）
- **内容**: AppEvent JSON

```json
{
  "event_type": "事件类型",
  "change_type": "变更类型",
  "user_id": "用户ID",
  "external_user_id": "外部用户ID",
  "content": {}
}
```

### 3. PRTG 告警消息
- **Subject**: 从配置读取（默认 `prtg.alert`）
- **内容**: AlertMessage JSON

### 4. 富友支付通知
- **Subject**: `fuiou.notify`
- **内容**: PushNotify JSON

### 5. QQ Bot 消息
- **Subject**: `qqbot.msg.rx` (可配置)
- **内容**: QQRxMessage JSON

### 6. 飞书消息
- **Subject**: `feishu.msg.rx` (可配置)
- **内容**: FeishuRxMessage JSON

---

## NATS Micro 服务 - QQ Bot

**Subject 前缀**: `qqbot`

QQ Bot 服务提供以下 NATS Micro 接口：

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 发送消息 | `qqbot.msg.send` | `QQTxMessage` | `{"code": 0, "message": "success"}` |
| 发送 C2C 消息 | `qqbot.msg.send_c2c` | `{"user_id": "", "open_id": "", "content": "", "msg_id": ""}` | `{"code": 0, "message": "success"}` |
| 发送群消息 | `qqbot.msg.send_group` | `{"user_id": "", "group_id": "", "content": "", "msg_id": ""}` | `{"code": 0, "message": "success"}` |
| 发送频道消息 | `qqbot.msg.send_channel` | `{"user_id": "", "channel_id": "", "content": "", "msg_id": ""}` | `{"code": 0, "message": "success"}` |
| 获取 Bot 信息 | `qqbot.bot.info` | 无 | `{"code": 0, "data": BotInfo}` |
| 列出频道 | `qqbot.guild.list` | 无 | `{"code": 0, "data": []GuildInfo}` |
| 列出子频道 | `qqbot.channel.list` | `{"guild_id": ""}` | `{"code": 0, "data": []ChannelInfo}` |
| 列出成员 | `qqbot.member.list` | `{"guild_id": ""}` | `{"code": 0, "data": []MemberInfo}` |

**QQTxMessage 结构**:
```json
{
  "msg_type": "text|markdown|image|file",
  "content": "消息内容",
  "user_id": "用户ID",
  "open_id": "OpenID",
  "group_id": "群ID",
  "channel_id": "频道ID",
  "msg_id": "回复的消息ID",
  "markdown": {
    "content": "Markdown内容"
  },
  "image": {
    "url": "图片URL"
  },
  "file": {
    "url": "文件URL"
  }
}
```

---

## NATS Micro 服务 - 飞书

**Subject 前缀**: `feishu`

飞书服务提供以下 NATS Micro 接口：

| API | Subject | 请求参数 | 响应 |
|-----|---------|----------|------|
| 发送消息 | `feishu.msg.send` | `FeishuTxMessage` | `{"code": 0, "message": "success"}` |
| 发送文本消息 | `feishu.msg.send_text` | `{"user_id": "", "receive_id": "", "text": ""}` | `{"code": 0, "message": "success"}` |
| 发送 Markdown | `feishu.msg.send_markdown` | `{"user_id": "", "receive_id": "", "markdown": ""}` | `{"code": 0, "message": "success"}` |
| 发送图片 | `feishu.msg.send_image` | `{"user_id": "", "receive_id": "", "image_key": ""}` | `{"code": 0, "message": "success"}` |
| 发送文件 | `feishu.msg.send_file` | `{"user_id": "", "receive_id": "", "file_key": ""}` | `{"code": 0, "message": "success"}` |

**FeishuTxMessage 结构**:
```json
{
  "user_id": "配置中的用户ID",
  "receive_id": "接收者ID",
  "msg_type": "text|image|file|markdown|interactive",
  "content": "消息内容",
  "uuid": "可选UUID"
}
```

---

## 配置说明

所有配置存储在 etcd 中，路径格式为：`/configs/common/{env}/{service}`

### 企业微信配置 (weixin)

**路径**: `/configs/common/{env}/weixin`

```json
{
  "enabled": true,
  "corp_id": "wwxxxxx",
  "qyapi_host_override": "",
  "tls_key_log_file": "",
  "web_hook": {
    "key": "webhook-key",
    "subject": "prtg.alert"
  },
  "app": {
    "address": "http://localhost:8080",
    "corp_secret": "secret",
    "agent_id": 1000001,
    "token": "token",
    "encoding_aes_key": "aeskey",
    "tx_subject": "workwx.app.msg.tx",
    "rx_subject": "workwx.app.msg.rx",
    "publish_rx": true
  },
  "contact": {
    "enabled": true,
    "contact_sync_secret": "通讯录同步Secret"
  },
  "event": {
    "enable_contact_change": true,
    "enable_external_contact": true,
    "enable_external_chat": false,
    "enable_oa_approval": false,
    "enable_app_menu": false,
    "enable_app_subscribe": false,
    "enable_kf": false,
    "publish_events": true,
    "event_subject": "workwx.app.event"
  },
  "micro": {
    "enable": true,
    "service_name": "workwx",
    "version": "1.0.0",
    "description": "企业微信API服务",
    "enable_webhook": true,
    "enable_app_msg": true,
    "enable_contact": true,
    "enable_chat": true,
    "enable_external": true,
    "enable_media": true,
    "enable_agent": true,
    "enable_user": true
  },
  "bots": {
    "handle_workwx_msg": true,
    "ack_message": "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！",
    "timeout_message": "后端执行任务超时了...",
    "timeout": "60s",
    "stream_chunk_timeout": "30s",
    "total_timeout": "300s",
    "max_retries": 3,
    "cache_period": "5m",
    "list": [
      {
        "user_id": "default",
        "base_url": "https://api.openai.com",
        "api_key": "sk-...",
        "model": "gpt-4",
        "temperature": 0.7,
        "max_tokens": 2000,
        "system_prompt": "系统提示词"
      }
    ]
  }
}
```

### 富友支付配置 (fuiou)

**路径**: `/configs/common/{env}/fuiou`

```json
{
  "mchnt_key": "your-merchant-key",
  "publish_to_nats": true,
  "publish_to_weixin": false
}
```

### NATS 配置 (nats)

**路径**: `/configs/common/{env}/nats`

```json
{
  "address": "nats://localhost:4222"
}
```

### PRTG 配置 (prtg)

**路径**: `/configs/{app_name}/{env}/prtg`

```json
{
  "subject": "prtg.alert",
  "ack_message": "告警已收到"
}
```

### Dify 配置 (dify)

**路径**: `/configs/{app_name}/{env}/dify`

```json
{
  "base_url": "https://api.dify.ai",
  "api_key": "your-api-key",
  "bot_type": "chat",
  "timeout": "60s",
  "cache_period": "5m",
  "handle_workwx_msg": true,
  "bots": [
    {
      "user_id": "default",
      "api_key": "bot-api-key",
      "base_url": "https://api.dify.ai",
      "timeout": "60s"
    }
  ]
}
```

### Openclaw 配置 (weixin.bots)

Openclaw 配置集成在企业微信配置的 `bots` 字段中。

---

### QQ Bot 配置 (qqbot)

**路径**: `/configs/{app_name}/{env}/qqbot`

```json
{
  "enabled": true,
  "app_id": "your-app-id",
  "app_secret": "your-app-secret",
  "token": "your-token",
  "webhook_path": "/qqbot",
  "use_sandbox": false,
  "session_shared": true,
  "session_prefix": "qqbot",
  "enable_openclaw": true,
  "enable_micro": true,
  "micro_service_name": "qqbot",
  "micro_version": "1.0.0",
  "micro_description": "QQ Bot 服务",
  "ack_message": "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！",
  "timeout_message": "后端执行任务超时了...",
  "unknown_cmd_msg": "抱歉，我不理解您的指令。",
  "users": [
    {
      "user_id": "user1",
      "app_id": "user1-app-id",
      "app_secret": "user1-secret",
      "token": "user1-token",
      "enabled": true,
      "ack_message": "收到消息，正在处理...",
      "system_prompt": "你是一个智能助手"
    }
  ]
}
```

**配置说明**:
- `enabled`: 是否启用 QQ Bot 服务
- `app_id`/`app_secret`: QQ Bot 应用凭证（全局配置）
- `webhook_path`: HTTP 回调路径
- `session_shared`: 是否与会话共享服务集成
- `enable_openclaw`: 是否启用 OpenClaw AI 集成
- `enable_micro`: 是否启用 NATS Micro 服务
- `users`: 多用户配置列表

**注意**: OpenClaw Bot ID 不再在 qqbot 配置中设置，而是通过 ChannelMapper 服务统一管理。使用 `channelmapper.openclaw.get_bot_id` 和 `channelmapper.openclaw.set_bot_id` 接口管理映射关系。

---

### 飞书配置 (feishu)

**路径**: `/configs/{app_name}/{env}/feishu`

```json
{
  "enabled": true,
  "app_id": "your-app-id",
  "app_secret": "your-app-secret",
  "encrypt_key": "your-encrypt-key",
  "verification_token": "your-verification-token",
  "webhook_path": "/feishu",
  "session_shared": true,
  "session_prefix": "feishu",
  "enable_openclaw": true,
  "enable_micro": true,
  "micro_service_name": "feishu",
  "micro_version": "1.0.0",
  "micro_description": "飞书服务",
  "ack_message": "我已经收到了您发来的消息，正抓紧时间处理，等有结果了再报告您！",
  "timeout_message": "后端执行任务超时了...",
  "unknown_cmd_msg": "抱歉，我不理解您的指令。",
  "users": [
    {
      "user_id": "user1",
      "app_id": "user1-app-id",
      "app_secret": "user1-secret",
      "encrypt_key": "user1-encrypt-key",
      "verification_token": "user1-verification-token",
      "enabled": true,
      "ack_message": "收到消息，正在处理...",
      "system_prompt": "你是一个智能助手"
    }
  ]
}
```

**配置说明**:
- `enabled`: 是否启用飞书服务
- `app_id`/`app_secret`: 飞书应用凭证（全局配置）
- `encrypt_key`: 事件订阅加密密钥
- `verification_token`: 验证令牌
- `webhook_path`: HTTP 回调路径
- `session_shared`: 是否与会话共享服务集成
- `enable_openclaw`: 是否启用 OpenClaw AI 集成
- `enable_micro`: 是否启用 NATS Micro 服务
- `users`: 多用户配置列表

**注意**: OpenClaw Bot ID 不再在 feishu 配置中设置，而是通过 ChannelMapper 服务统一管理。使用 `channelmapper.openclaw.get_bot_id` 和 `channelmapper.openclaw.set_bot_id` 接口管理映射关系。

---

### ChannelMapper 服务

ChannelMapper 是渠道用户映射公共服务，用于统一管理不同渠道（微信、QQ Bot、飞书等）的用户映射关系。

**NATS Micro 服务接口**:

#### 1. 查询用户映射
- **Subject**: `channelmapper.user.lookup`
- **请求**:
```json
{
  "channel": "qqbot",
  "channel_user_id": "user-open-id"
}
```
- **响应**:
```json
{
  "found": true,
  "system_user_id": "system-uuid",
  "mapping": {
    "system_user_id": "system-uuid",
    "channel": "qqbot",
    "channel_user_id": "user-open-id",
    "created_at": "2024-01-01T00:00:00Z",
    "updated_at": "2024-01-01T00:00:00Z"
  }
}
```

#### 2. 绑定用户映射
- **Subject**: `channelmapper.user.bind`
- **请求**:
```json
{
  "system_user_id": "system-uuid",
  "channel": "qqbot",
  "channel_user_id": "user-open-id",
  "metadata": {
    "nickname": "用户昵称"
  }
}
```

#### 3. 解绑用户映射
- **Subject**: `channelmapper.user.unbind`
- **请求**:
```json
{
  "channel": "qqbot",
  "channel_user_id": "user-open-id"
}
```

#### 4. 列出用户映射
- **Subject**: `channelmapper.user.list`
- **请求**:
```json
{
  "system_user_id": "system-uuid",
  "channel": "qqbot",
  "page": 1,
  "page_size": 20
}
```

#### 5. 获取或创建系统用户ID
- **Subject**: `channelmapper.user.get_or_create`
- **请求**:
```json
{
  "channel": "qqbot",
  "channel_user_id": "user-open-id"
}
```
- **响应**:
```json
{
  "system_user_id": "system-uuid"
}
```

#### 6. 获取用户 OpenClaw Bot ID
- **Subject**: `channelmapper.openclaw.get_bot_id`
- **说明**: 根据渠道和渠道用户ID获取对应的 OpenClaw Bot ID
- **请求**:
```json
{
  "channel": "qqbot",
  "channel_user_id": "user-open-id"
}
```
- **响应**:
```json
{
  "found": true,
  "openclaw_bot_id": "bot-uuid",
  "system_user_id": "system-uuid"
}
```

#### 7. 设置用户 OpenClaw Bot ID
- **Subject**: `channelmapper.openclaw.set_bot_id`
- **说明**: 为系统用户设置 OpenClaw Bot ID（会应用到该用户的所有渠道映射）
- **请求**:
```json
{
  "system_user_id": "system-uuid",
  "openclaw_bot_id": "bot-uuid"
}
```
- **响应**:
```json
{
  "success": true
}
```

---

## 错误处理

### 错误响应格式

#### HTTP 错误
```json
{
  "code": 400,
  "message": "错误描述"
}
```

#### NATS Micro 错误
```json
{
  "error_code": "400|500",
  "error_message": "错误描述"
}
```

### 错误码

| 错误码 | 说明 |
|--------|------|
| 400 | 请求参数错误（Invalid JSON / Missing required parameter）|
| 500 | 服务器内部错误 |
| 403 | 签名验证失败（富友回调）|

---

## 构建与运行

### 使用 Makefile

项目提供了 Makefile 来简化构建过程：

```bash
# 编译项目（生成 yh-msgw 可执行文件）
make build

# 运行项目（先编译再执行）
make run

# 清理编译产物
make clean

# 整理 Go 模块依赖
make mod

# 运行测试
make test
```

### 直接使用 Go 命令

```bash
# 编译
go build -o yh-msgw .

# 运行
./yh-msgw

# 或
go run .
```

---

## 使用示例

### HTTP 请求示例

#### 发送富友支付通知
```bash
curl -X POST http://localhost:8080/fuioy/push/notify \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "req=%7B%22mchnt_cd%22%3A%22...%22%7D"
```

### NATS 命令行请求

```bash
# 获取部门列表
nats req workwx.contact.list_depts '{"id": 1}'

# 发送文本消息
nats req workwx.app.msg.tx '{"msg_type":"text","recipient":{"user_ids":["zhangsan"]},"content":{"content":"Hello"}}'

# 发送 Webhook 消息
nats req workwx.wh.msg.tx '{"msg_type":"markdown","content":{"content":"**测试消息**"}}'
```

### Go 客户端示例

```go
package main

import (
    "encoding/json"
    "fmt"
    "log"
    "time"
    
    "github.com/nats-io/nats.go"
)

// 发送文本消息
func sendTextMessage(nc *nats.Conn) {
    msg := map[string]interface{}{
        "recipient": map[string]interface{}{
            "user_ids": []string{"ZhangSan"},
        },
        "msg_type": "text",
        "content": map[string]string{
            "content": "你好，这是一条测试消息",
        },
    }
    
    data, _ := json.Marshal(msg)
    resp, err := nc.Request("workwx.app.msg.tx", data, 10*time.Second)
    if err != nil {
        log.Fatal(err)
    }
    
    log.Printf("响应: %s", string(resp.Data))
}

// 获取部门列表
func listDepts(nc *nats.Conn) {
    req := map[string]int64{"id": 1}
    data, _ := json.Marshal(req)
    resp, err := nc.Request("workwx.contact.list_depts", data, 10*time.Second)
    if err != nil {
        log.Fatal(err)
    }
    
    log.Printf("部门列表: %s", string(resp.Data))
}

func main() {
    // 连接到 NATS 服务器
    nc, err := nats.Connect("nats://localhost:4222")
    if err != nil {
        log.Fatal(err)
    }
    defer nc.Close()
    
    // 发送消息
    sendTextMessage(nc)
    
    // 获取部门列表
    listDepts(nc)
}
```

---

## 模块依赖关系

```
Service (internal/weixin/service.go)
├── WHService (workwx_webhook.go) - Webhook消息发送
├── AppService (workwx_app.go) - App应用功能
│   ├── 消息发送 (文本/图片/文件/视频等)
│   ├── 通讯录管理
│   ├── 群聊管理
│   ├── 外部联系人
│   ├── 媒体文件
│   ├── 应用管理
│   └── 用户身份
└── NATS Micro 服务端点注册
    ├── workwx.wh.* (Webhook)
    ├── workwx.app.* (App消息)
    ├── workwx.contact.* (通讯录)
    ├── workwx.chat.* (群聊)
    ├── workwx.external.* (外部联系人)
    ├── workwx.media.* (媒体文件)
    ├── workwx.agent.* (应用管理)
    └── workwx.user.* (用户)

DifyService (internal/dify/service.go)
├── HTTP Client
├── BigCache (消息缓存)
└── 企业微信消息处理器

OpenclawService (internal/openclaw/service.go)
├── HTTP Client
├── BigCache (消息缓存)
└── 企业微信消息处理器

PrtgService (internal/prtg/service.go)
├── NATS Micro Service
└── 企业微信消息发送

PushNotifyService (internal/fuiou/service_push_notify.go)
├── 签名验证
└── Dify 服务转发

QQBotService (internal/qqbot/service.go)
├── Token Manager (多用户支持)
├── OpenAPI Client
├── Event Handlers
│   ├── C2C Message Handler
│   ├── Group Message Handler
│   ├── Channel Message Handler
│   └── Direct Message Handler
├── OpenClaw Integration
├── NATS Micro Service (可选)
└── HTTP Webhook Handler

FeishuService (internal/feishu/service.go)
├── App Credentials Manager (多用户支持)
├── Feishu Client
├── Event Handlers
│   ├── P2P Message Handler
│   ├── Group Message Handler
│   └── Bot Event Handler
├── OpenClaw Integration
├── NATS Micro Service (可选)
└── HTTP Webhook Handler

ChannelMapper (internal/channelmapper/service.go)
├── User Mapping Cache
├── Memory Storage
├── NATS Micro Service
│   ├── user.lookup
│   ├── user.bind
│   ├── user.unbind
│   ├── user.list
│   └── user.get_or_create
└── Multi-Channel Support
    ├── weixin
    ├── qqbot
    └── feishu
```

---

## 源文件位置

- **服务主文件**: `internal/weixin/service.go`
- **App 服务**: `internal/weixin/workwx_app.go`
- **Webhook 服务**: `internal/weixin/workwx_webhook.go`
- **消息结构**: `internal/weixin/messages.go`
- **NATS 模块**: `internal/natsmq/service.go`
- **PRTG 服务**: `internal/prtg/service.go`
- **Dify 服务**: `internal/dify/service.go`
- **Openclaw 服务**: `internal/openclaw/service.go`
- **富友服务**: `internal/fuiou/service_push_notify.go`
- **HTTP 路由**: `internal/routes/`
- **中间件**: `internal/middlewares/`
- **QQ Bot 服务**: `internal/qqbot/`
- **飞书服务**: `internal/feishu/`
- **渠道映射服务**: `internal/channelmapper/`

---

## 配置生效说明

配置变更后会自动热更新，无需重启服务。所有使用配置的服务都注册了 `OnChange` 回调，在配置变更时会自动重新加载配置。

---

*文档生成时间: 2025-03-14*  
*适用版本: yh-msg-gateway v1.0.0*  
*最后更新: 2025-03-14*  
*模块路径: github.com/risy007/yh-msg-gateway*


---

## ChannelMapper 架构说明

### 概述

ChannelMapper 采用**客户端-服务端分离架构**，支持分布式部署和集中式用户映射管理。

### 架构设计

```
┌─────────────────────────────────────────────────────────────┐
│                    应用进程 (Application)                     │
│  ┌──────────────────────┐      ┌──────────────────────────┐ │
│  │   Client 客户端       │◀────▶│    Server 服务端          │ │
│  │  (每个应用实例)        │      │   (可独立部署)            │ │
│  ├──────────────────────┤      ├──────────────────────────┤ │
│  │ • 无本地存储          │      │ • 内存存储 (mappings)     │ │
│  │ • 通过 NATS 调用服务  │      │ • BigCache 缓存          │ │
│  │ • 5秒超时             │      │ • NATS Micro 服务端点     │ │
│  └──────────────────────┘      └──────────────────────────┘ │
└─────────────────────────────────────────────────────────────┘
                      │                    │
                      └────────┬───────────┘
                               │
                               ▼
                    ┌────────────────────┐
                    │    NATS Server     │
                    └────────────────────┘
```

### 服务端 (`internal/channelmapper/server/`)

**功能**:
- 集中式用户映射数据管理
- 内存存储 + BigCache 缓存（30分钟TTL）
- 提供 NATS Micro 服务接口

**数据模型**:
```go
type UserMapping struct {
    SystemUserID   string    // 系统唯一用户ID
    Channel        string    // 渠道: weixin/qqbot/feishu
    ChannelUserID  string    // 渠道用户ID
    OpenClawBotID  string    // OpenClaw Bot ID
    CreatedAt      time.Time
    UpdatedAt      time.Time
    Metadata       map[string]string
}
```

**服务端端点**:

| 端点 | 功能 | 请求 | 响应 |
|------|------|------|------|
| `channelmapper.user.lookup` | 查询用户映射 | `{"channel":"qq","channel_user_id":"xxx"}` | `{"found":true,"system_user_id":"xxx"}` |
| `channelmapper.user.bind` | 绑定用户映射 | `{"system_user_id":"xxx","channel":"qq","channel_user_id":"xxx"}` | `{"success":true}` |
| `channelmapper.user.unbind` | 解绑用户映射 | `{"channel":"qq","channel_user_id":"xxx"}` | `{"success":true}` |
| `channelmapper.user.list` | 列出租户映射 | `{"system_user_id":"xxx","page":1}` | `{"total":10,"mappings":[]}` |
| `channelmapper.user.get_or_create` | 获取或创建 | `{"channel":"qq","channel_user_id":"xxx"}` | `{"system_user_id":"xxx"}` |
| `channelmapper.openclaw.get_bot_id` | 获取 Bot ID | `{"channel":"qq","channel_user_id":"xxx"}` | `{"found":true,"openclaw_bot_id":"xxx"}` |
| `channelmapper.openclaw.set_bot_id` | 设置 Bot ID | `{"system_user_id":"xxx","openclaw_bot_id":"xxx"}` | `{"success":true}` |

### 客户端 (`internal/channelmapper/`)

**特点**:
- 纯客户端，不存储任何数据
- 所有操作通过 NATS 请求转发到服务端
- API 接口与服务端保持一致

**使用示例**:
```go
// 查询用户映射
mapping, found := channelMapper.Lookup("qq", "user123")

// 获取或创建系统用户ID
systemUserID := channelMapper.GetOrCreateSystemUserID("qq", "user123")

// 获取 OpenClaw Bot ID
botID, found := channelMapper.GetOpenClawBotID("qq", "user123")
```

### 部署模式

**模式1: 同进程部署（默认）**
```
应用进程
  ├─ ChannelMapper Client
  └─ ChannelMapper Server
```
- 客户端和服务端在同一个进程
- 适合单实例部署

**模式2: 分离部署（扩展）**
```
应用进程1          应用进程2          ChannelMapper Server
  │                  │                   │
  ├─ Client ────────┼─ Client ─────────▶│
                    │                   │
```
- 服务端独立部署
- 多个应用实例共享同一个服务端
- 适合多实例分布式部署

---

## QQ Bot 多租户管理

### 概述

QQ Bot 服务支持**动态多租户管理**，可在运行时动态绑定、解绑、暂停/恢复租户，无需重启服务。

### 租户生命周期

```
                bind (绑定)
                   │
                   ▼
            ┌─────────────┐
            │   Active    │◀──── resume (恢复)
            │  (正常服务)  │
            └──────┬──────┘
                   │
            pause (暂停)
                   │
                   ▼
            ┌─────────────┐
            │   Paused    │
            │  (暂停服务)  │
            └──────┬──────┘
                   │
            unbind (解绑)
                   │
                   ▼
                 (删除)
```

### 租户状态

| 状态 | 说明 | 可接收消息 |
|------|------|-----------|
| **Active** | 正常服务 | ✅ 是 |
| **Paused** | 暂停服务（维护中） | ❌ 否，返回503 |
| **Disabled** | 已禁用 | ❌ 否 |

### 租户结构

```go
type Tenant struct {
    UserID          string         // 租户ID
    AppID           string         // QQ Bot AppID
    AppSecret       string         // QQ Bot AppSecret
    Token           string         // 回调验证Token
    Status          TenantStatus   // active/paused/disabled
    
    // BotGo 客户端
    API             openapi.OpenAPI
    TokenSource     oauth2.TokenSource
    
    // 生命周期控制（独立Token刷新）
    ctx             context.Context
    cancelFunc      context.CancelFunc
    
    // 路由信息
    routePath       string
    routeRegistered bool
}
```

### NATS Micro 服务端点

#### 1. 绑定租户

**Subject**: `qqbot.tenant.bind`

**功能**: 动态添加新租户，自动注册 HTTP 路由和启动 Token 刷新

**请求**:
```json
{
  "user_id": "tenant001",
  "app_id": "102456789",
  "app_secret": "your-app-secret",
  "token": "your-token",
  "enabled": true
}
```

**响应**:
```json
{
  "success": true,
  "user_id": "tenant001",
  "route_path": "/qqbot/tenant001",
  "created_at": "2024-03-14T11:20:00Z"
}
```

**示例**:
```bash
nats req qqbot.tenant.bind '{
  "user_id": "new_tenant",
  "app_id": "102456789",
  "app_secret": "xxx",
  "token": "xxx"
}'
```

#### 2. 解绑租户

**Subject**: `qqbot.tenant.unbind`

**功能**: 移除租户，停止 Token 刷新，注销 HTTP 路由

**请求**:
```json
{
  "user_id": "tenant001"
}
```

**响应**:
```json
{
  "success": true
}
```

#### 3. 暂停租户

**Subject**: `qqbot.tenant.pause`

**功能**: 暂停服务，不接收消息，但不解绑

**请求**:
```json
{
  "user_id": "tenant001",
  "reason": "系统维护中"
}
```

**响应**:
```json
{
  "success": true,
  "paused_at": "2024-03-14T12:00:00Z"
}
```

**效果**:
- HTTP 请求返回 `503 Service Unavailable`
- 消息被拒绝，日志记录原因

#### 4. 恢复租户

**Subject**: `qqbot.tenant.resume`

**功能**: 恢复暂停的租户服务

**请求**:
```json
{
  "user_id": "tenant001"
}
```

**响应**:
```json
{
  "success": true,
  "resumed_at": "2024-03-14T12:30:00Z"
}
```

#### 5. 查询租户状态

**Subject**: `qqbot.tenant.status`

**功能**: 获取租户的详细状态信息

**请求**:
```json
{
  "user_id": "tenant001"
}
```

**响应**:
```json
{
  "success": true,
  "user_id": "tenant001",
  "status": "active",
  "enabled": true,
  "created_at": "2024-03-14T11:20:00Z",
  "updated_at": "2024-03-14T12:30:00Z",
  "route_path": "/qqbot/tenant001",
  "can_receive_msg": true
}
```

#### 6. 列出租户

**Subject**: `qqbot.tenant.list`

**功能**: 获取所有租户列表和统计信息

**请求**: `{}` (空对象)

**响应**:
```json
{
  "success": true,
  "total": 3,
  "active_count": 2,
  "paused_count": 1,
  "tenants": [
    {
      "user_id": "tenant001",
      "app_id": "102456789",
      "status": "active",
      "enabled": true,
      "route_path": "/qqbot/tenant001",
      "can_receive_msg": true
    },
    {
      "user_id": "tenant002",
      "app_id": "102987654",
      "status": "paused",
      "enabled": true,
      "route_path": "/qqbot/tenant002",
      "can_receive_msg": false,
      "paused_reason": "系统维护中"
    }
  ]
}
```

### HTTP 路由动态管理

**绑定后自动生成路由**:
```
绑定租户: tenant001
生成路由: POST /qqbot/tenant001

绑定租户: tenant002
生成路由: POST /qqbot/tenant002
```

**QQ 平台配置**:
每个租户需要在 QQ 开放平台配置对应的 Webhook URL:
```
https://your-server.com/qqbot/tenant001
https://your-server.com/qqbot/tenant002
```

### Token 刷新机制

**独立生命周期**:
```go
// 为每个租户创建独立 context
tenantCtx, cancel := context.WithCancel(s.ctx)

// 启动独立的 Token 刷新协程
token.StartRefreshAccessToken(tenantCtx, tokenSource)

// 解绑时调用 cancel，停止该租户的 Token 刷新
cancel()
```

**优势**:
- ✅ 租户 A 的 Token 刷新不影响租户 B
- ✅ 解绑租户立即停止其 Token 刷新协程
- ✅ 避免内存泄漏和无效刷新

### 完整使用流程

#### 场景: 为新客户绑定 QQ Bot

```bash
# 1. 绑定租户
nats req qqbot.tenant.bind '{
  "user_id": "customer_a",
  "app_id": "102456789",
  "app_secret": "secret_a",
  "token": "token_a"
}'

# 2. 查看状态
nats req qqbot.tenant.status '{"user_id":"customer_a"}'

# 3. 在 QQ 开放平台配置 Webhook
# URL: https://your-server.com/qqbot/customer_a

# 4. 开始使用...

# 5. 需要维护时暂停
nats req qqbot.tenant.pause '{
  "user_id": "customer_a",
  "reason": "系统升级维护"
}'

# 6. 维护完成恢复
nats req qqbot.tenant.resume '{"user_id":"customer_a"}'

# 7. 客户退订时解绑
nats req qqbot.tenant.unbind '{"user_id":"customer_a"}'
```

### 配置文件热更新

**支持静态配置 + 动态绑定**:
```yaml
# config.yaml (静态配置)
qqbot:
  enabled: true
  users:
    - user_id: admin
      app_id: xxx
      app_secret: xxx
```

**配置变更时**:
1. 加载静态配置的租户
2. 保留动态绑定的租户
3. 移除配置中删除的租户

---

*文档生成时间: 2025-03-14*  
*适用版本: yh-msg-gateway v1.1.0*  
*最后更新: 2025-03-14*  
*模块路径: github.com/risy007/yh-msg-gateway*
