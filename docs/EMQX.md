# broker-host broker 运维记录（EMQX 5.8.9 + Let's Encrypt）

本插件当前生产 broker 就是这台机器。下面是把它从零配起来做过的每一步，重装或迁移时照抄。

## 1. 主机事实

| 项 | 值 |
|---|---|
| 主机 | `broker-host`（198.51.100.20），Ubuntu 24.04，x86_64，4C / 3.8G（已加 2G swap） |
| IP 与域名 | `mqtt.example.com` → 198.51.100.20 |
| 端口 | 仅 **8883**（TLS）对外；18083 Dashboard 绑 `127.0.0.1`；1883 / 8083 / 8084 已关闭 |
| 账号 | `node-a`、`node-b`（内置库，随机 48 位十六进制口令） |

## 2. 安装 EMQX

```bash
mkdir -p /etc/apt/keyrings
curl -sSL -H 'User-Agent: Mozilla/5.0' https://packages.emqx.com/emqx/emqx/gpgkey \
  | gpg --dearmor -o /etc/apt/keyrings/emqx_emqx-archive-keyring.gpg
echo 'deb [signed-by=/etc/apt/keyrings/emqx_emqx-archive-keyring.gpg] https://packagecloud.io/emqx/emqx/ubuntu/ noble main' \
  > /etc/apt/sources.list.d/emqx.list
apt-get update && apt-get install -y emqx certbot
systemctl enable --now emqx
```

> `packages.emqx.com`（不是 `.net`）可达；它解析到 packagecloud。`assets.emqx.com` 需要浏览器 UA。

## 3. 证书

nginx 已在 80/443 上跑业务站点，所以单独加一个只做 ACME 的 server 块，不动现有站点：

```nginx
# /etc/nginx/sites-enabled/mqtt-acme
server {
    listen 80; listen [::]:80;
    server_name mqtt.example.com;
    location /.well-known/acme-challenge/ { root /var/www/acme; }
    location / { return 404; }
}
```

```bash
mkdir -p /var/www/acme/.well-known/acme-challenge
nginx -t && systemctl reload nginx
certbot certonly --webroot -w /var/www/acme -d mqtt.example.com \
  --non-interactive --agree-tos --register-unsafely-without-email
```

续期：certbot 已自动挂 systemd timer；续期后需要把新证书同步给 EMQX 并重载：

```bash
# 续期钩子建议（未自动安装，需要时加 /etc/letsencrypt/renewal-hooks/deploy/emqx.sh）
cp /etc/letsencrypt/live/mqtt.example.com/fullchain.pem /etc/emqx/certs/
cp /etc/letsencrypt/live/mqtt.example.com/privkey.pem  /etc/emqx/certs/
chown emqx:emqx /etc/emqx/certs/*.pem && chmod 640 /etc/emqx/certs/privkey.pem
emqx restart
```

## 4. EMQX 配置（追加到 `/etc/emqx/emqx.conf`）

```hocon
dashboard.listeners.http.bind = "127.0.0.1:18083"

listeners.tcp.default.enable = false
listeners.ws.default.enable = false
listeners.wss.default.enable = false
listeners.ssl.default {
  bind = "0.0.0.0:8883"
  ssl_options {
    certfile = "/etc/emqx/certs/fullchain.pem"
    keyfile  = "/etc/emqx/certs/privkey.pem"
    verify   = verify_none
  }
}

mqtt {
  max_packet_size = 1MB
  retain_available = true
  max_mqueue_len = 5000
  max_inflight = 32
}

authentication = [
  { mechanism = password_based, backend = built_in_database, user_id_type = username, enable = true }
]

authorization {
  no_match = deny
  deny_action = ignore
  sources = [ { type = file, enable = true, path = "/etc/emqx/acl.conf" } ]
}
```

## 5. ACL（`/etc/emqx/acl.conf`）

```erlang
{allow, all, subscribe, ["dsh/v1/${username}/#", "dsh/v1/+/status", "dsh/v1/group/#"]}.
{allow, all, publish, ["dsh/v1/+/inbox/#", "dsh/v1/+/receipt/#", "dsh/v1/+/spawn", "dsh/v1/${username}/status", "dsh/v1/${username}/events/#"]}.
{deny, all}.
```

效果：每节点只能读自己的命名空间；`status` 全网可读；**越权订阅在 SUBACK 阶段就被拒**（0x87），比 mosquitto 更严格。

> 改完 `acl.conf` 只跑 `emqx ctl authz cache-clean all` **不够**，实测要 `systemctl restart emqx` 才生效。判断方法：用另一个账号往目标主题发一条，看订阅端能否收到——被拒时发布端不报错，只是静默丢包。

## 6. 建账号（无 API key 时的做法）

Dashboard 的 `/api/v5/status` 看似接受 Basic，但业务接口需要 API key。可先用 login 拿 JWT：

```bash
TOKEN=$(curl -s -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"public"}' \
  http://127.0.0.1:18083/api/v5/login | python3 -c 'import json,sys;print(json.load(sys.stdin)["token"])')

curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"user_id":"node-a","password":"<随机>","is_superuser":false}' \
  http://127.0.0.1:18083/api/v5/authentication/password_based:built_in_database/users
```

Dashboard 改密码用 CLI（API 的 change_pwd 在 5.8 上返回 400）：

```bash
emqx ctl admins passwd admin '<新口令>'
```

## 7. 验收命令

```bash
# 从任意节点
openssl s_client -connect mqtt.example.com:8883 -servername mqtt.example.com </dev/null 2>/dev/null | openssl x509 -noout -subject -dates
# 插件冒烟（会读 .dev/broker-accounts.json）
node test/mqtt-smoke.mjs      # 期望 6/6
```

## 8. 已知待办

- 证书续期钩子尚未安装（上面给了脚本），到期 2027-03-01。
- ACL 允许任何已认证节点向任意 `inbox` 发布；「谁能发给谁」目前靠插件侧 `allowFrom`，后续可把允许表生成成 ACL 行做双写。
- Dashboard 已绑 127.0.0.1 + 改密；如需远程管理走 SSH 隧道。
