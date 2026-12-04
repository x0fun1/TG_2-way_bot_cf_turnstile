# Telegram 双向聊天机器人

用 Rust 实现的 Telegram 双向聊天机器人。用户在私聊里发消息，管理员在对应的话题中回复。机器人支持 Cloudflare Turnstile 新人验证，转发文本、图片、相册和其他受支持的媒体，并同步 Telegram 支持的回复、引用和编辑。

## Docker Compose 部署

1. 在 Telegram 创建机器人，并取得 Bot Token。 [BotFather](https://t.me/BotFather)
2. 在 Telegram 超级群组中启用话题，将机器人设为管理员并授予管理话题的权限。在群里发送 `/getid` 获取群组 ID，在机器人私聊中发送 `/getid` 获取个人用户 ID。
3. 在本仓库的本地检出目录复制并编辑 [.env.example](.env.example)。

```bash
cp .env.example .env
```

| 环境变量 | 用途 |
| --- | --- |
| `BOT_TOKEN` | BotFather 发放的机器人 Token |
| `FORUM_GROUP_ID` | 用于接收消息的话题群组 ID |
| `ADMIN_IDS` | 管理员的 Telegram 用户 ID，多个 ID 用逗号分隔 |

模板默认启用新人验证和临时封禁自助解封。启用任一功能时，在启动前配置下方的 [Cloudflare Turnstile](#配置-cloudflare-turnstile)。如果部署不需要网页验证，将 `VERIFICATION_ENABLED` 和 `AUTO_UNBLOCK_ENABLED` 都设为 `false`。

```bash
docker compose config --quiet
docker compose pull
docker compose up -d --no-build
```

Compose 使用 `x0fun1/tg-2way-bot:latest`。SQLite 数据库默认保存在 `./data/bot.db`，升级时沿用原部署目录里的 `./data`。修改 `.env` 后再次运行 `docker compose up -d --no-build`，让容器重新加载配置。需要用当前检出的 Rust 源码构建时，运行 `docker compose up -d --build`。

镜像更新使用上面的 `pull` 和 `up` 命令，也可以用 [Watchtower 模板](watchtower/README.md) 定期拉取。

## 配置 Cloudflare Turnstile

在 Cloudflare 的 Turnstile 组件中添加验证页的主机名，例如 `verify.example.com`。然后在部署目录的 `.env` 填入同一个组件的配置。 [Cloudflare 组件管理](https://developers.cloudflare.com/turnstile/get-started/widget-management/dashboard/)

| 环境变量 | 填写内容 |
| --- | --- |
| `TURNSTILE_PUBLIC_URL` | 公网 HTTPS 根地址，例如 `https://verify.example.com`。机器人会自动添加 `/verify/` 路径。 |
| `TURNSTILE_SITE_KEY` | 组件的 Site Key，用于加载网页验证。 |
| `TURNSTILE_SECRET_KEY` | 同一组件的 Secret Key，用于服务端核验。 |

通过 HTTPS 反向代理或 Cloudflare Tunnel，将公网地址下的 `/verify/` 请求连同完整路径转发到机器人。Compose 默认将验证服务映射到宿主机的 `127.0.0.1:8080`。例如宿主机运行 Caddy 时，可以这样配置。

```caddyfile
verify.example.com {
    reverse_proxy /verify/* 127.0.0.1:8080
}
```

如果 Compose 中的映射为 `127.0.0.1:8082:8080`，宿主机上的代理应连接 `127.0.0.1:8082`。`TURNSTILE_LISTEN_ADDR` 对应映射右侧的容器端口，设为 `0.0.0.0:8080`。

启动后，用一个新 Telegram 账号向机器人发消息。点击「开始验证」，完成网页验证后点「返回 Telegram 确认」。机器人核对发起验证的账号，再转发最多 5 条暂存消息。验证链接的默认有效期为 300 秒，可用 `VERIFICATION_TIMEOUT` 设置。

## 收发消息与管理

通过验证的用户可以在机器人私聊中发消息。`ADMIN_IDS` 中的管理员可以在对应话题里回复，机器人会把回复转回用户私聊。私聊中可用 `/start` 查看欢迎信息、`/help` 查看帮助、`/getid` 查看用户 ID。

| 操作 | 效果 |
| --- | --- |
| `/panel` | 打开管理面板，管理用户、黑名单和可选功能 |
| 用户卡片上的「封禁」或「解封」 | 永久封禁或解除封禁，操作后按钮会原地切换 |
| 在用户话题中发送 `/block` | 永久封禁该话题关联的用户 |
| 在话题外发送 `/block <用户ID> [原因]` | 临时封禁指定用户 |
| `/unblock <用户ID>` | 解除指定用户的封禁 |
| `/blacklist`、`/stats`、`/view_filtered` | 查看黑名单、统计和数据库中已有的历史拦截记录 |

设置 `AUTO_UNBLOCK_ENABLED=true` 后，临时封禁的用户可通过 Turnstile 自助解封。永久封禁由管理员解除。删除用户话题后，机器人在该用户下次发送待转发的消息、发现话题已不存在时重置验证。启用新人验证时，会在用户重新确认后创建新话题并补发消息。关闭话题时，机器人会在遇到关闭状态时尝试重新打开。

机器人默认对非管理员私聊按用户限制每分钟 30 条消息，可用 `MAX_MESSAGES_PER_MINUTE` 调整。首次超限会提示并丢弃该条消息，继续超限会永久封禁。

## 可选功能

### 知识库自动回复

在 `/panel` 的「知识库」中查看现有条目，可用 `/kb_add 标题 | 内容` 添加、`/kb_edit ID 标题 | 内容` 编辑。在「AI 模型设置」中选择 Gemini 或 OpenAI 及对应模型，并在 `.env` 配置 `GEMINI_API_KEY` 或 `OPENAI_API_KEY`。需要自定义 API 地址时使用对应的 `GEMINI_BASE_URL` 或 `OPENAI_BASE_URL`。

在「知识库自动回复」中开启功能后，机器人会在私聊文本成功转发后尝试用知识库回答，生成的回复也会发到用户话题。Turnstile 验证和消息限速独立运行。

### RSS 订阅

管理员可在 `/panel` 的「RSS 订阅」中启停轮询，也可在私聊使用 `/rss_enable` 或 `/rss_disable`。使用 `/rss_add_user <用户ID>` 和 `/rss_rm_user <用户ID>` 管理授权。管理员和授权用户可在私聊使用 `/rss_add <链接>`、`/rss_list`、`/rss_remove <链接或编号>` 管理订阅。订阅源支持关键词过滤，页脚和链接预览按用户设置。

默认轮询间隔为 300 秒。管理员可以用 `/rss_interval <秒数>` 调整，最小为 30 秒。设置保存在 `./data/rss_settings.json`，订阅默认保存在 `./data/rss_subscriptions.json`。`RSS_ENABLED`、`RSS_CHECK_INTERVAL`、`RSS_AUTHORIZED_USER_IDS` 和 `RSS_DATA_FILE` 用于初始化尚未保存的设置。

### 网络测试

网络测试管理员可在私聊用 `/addserver` 按提示添加 SSH 测试服务器，用 `/adduser <用户ID>` 和 `/rmuser <用户ID>` 管理授权。管理员和授权用户可以用 `/ping` 和 `/nexttrace` 从配置好的服务器发起诊断。路由追踪需要在测试服务器上安装 NextTrace。

服务保存服务器信息和授权到 `./data/network_test_config.json`。新部署以 `ADMIN_IDS` 初始化网络测试管理员名单，已有部署读取保存的名单。

## 构建与发布

本地可从仓库根目录运行 Rust 测试。

```bash
cargo test --manifest-path rust-core/Cargo.toml --locked
```

GitHub 的 **Actions → Docker Image CI → Run workflow** 可手动运行 Rust 检查、镜像构建和容器测试。选择 `main` 并勾选 `publish` 可发起发布，工作流也配置了 `main` 推送触发。发布任务构建 `linux/amd64` 和 `linux/arm64` 镜像，并推送到 `x0fun1/tg-2way-bot:latest`。 [工作流配置](.github/workflows/docker-publish.yml)

在 **Settings → Secrets and variables → Actions** 保存名为 `DOCKERHUB_TOKEN` 的仓库密钥，值为具有写入权限的 Docker Hub 访问令牌。 [Docker Hub 令牌文档](https://docs.docker.com/security/access-tokens/)

## 许可证

本项目采用 MIT 许可协议。 [许可证和版权声明](LICENSE)
