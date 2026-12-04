# 使用 Watchtower 更新镜像

[Compose 模板](docker-compose.yml) 使用 `x0fun1/tg-2way-bot:latest`。Watchtower 每小时检查 `TG-Antiharassment-Bot` 容器的镜像更新。自定义容器名时，在模板中同时修改 `container_name` 和 Watchtower 命令里的监控名称。

将模板复制到现有部署的 `.env` 和 `data` 所在目录，保存为 `docker-compose.watchtower.yml`。按现有部署设置 Turnstile 的宿主机端口映射，再在该目录启动。 [主部署文档](../README.md#docker-compose-部署) · [Turnstile 配置](../README.md#配置-cloudflare-turnstile)

```bash
docker compose -f docker-compose.watchtower.yml config --quiet
docker compose -f docker-compose.watchtower.yml up -d
```

## Telegram 更新通知

需要更新通知时，在同一目录的 `.env` 中启用 `WATCHTOWER_NOTIFICATIONS=shoutrrr`，并在 `WATCHTOWER_NOTIFICATION_URL` 中配置通知机器人的 Token 和收件会话 ID。然后再次执行上述启动命令。 [环境变量模板](../.env.example)
