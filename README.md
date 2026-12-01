# 🖼️ BOE E1s Home Dashboard

> 专为 **21.5" 1920×1080 横屏类纸护眼画屏 / 家用副屏** 打造的极轻量家庭信息与运维中控看板。

将闲置的电子画屏、便携屏或普通 1080P 显示器，通过一块几十元的低功耗电视盒子 / 开发板，改造成兼具 **高颜值电子相框** 与 **家庭智能中枢 + 服务运维监控** 的常驻信息面板。

---

## ✨ 核心特性

- **左 55% · 杂志风画框美学区**
  - 对接 **Immich** 指定精选相册，支持自动按相册名称匹配、仅筛选横图、双图层平滑淡入淡出轮播；
  - 后端流式代理 `preview` 缩略图并缓存，不暴露 API Key，低配 1G/2G 电视盒子连续运行不卡顿、不 OOM；
  - 叠加极简大字号时钟、日期与实时天气 / 湿度 / PM2.5（支持 Home Assistant 天气实体或免 Key 的 Open-Meteo 自动兜底）。
- **右 45% · 四大极简信息卡片**
  1. **服务与域名监控**：对接 **UptimeRobot 免费只读 API**，并支持额外配置内网 HTTP 探测；展示响应延迟与 8 格实时心跳条，任一服务中断时整卡红标高亮提醒；
  2. **全屋能源与设备（Home Assistant）**：实时总功率（W）、今日用电量（kWh）及最多 4 台高频家电状态胶囊，支持自定义阈值预警高亮；
  3. **多节点硬件负载（Beszel）**：对接轻量级监控 **Beszel Hub**，一屏展示 NAS 与云端 VPS 的 CPU、内存、磁盘、温度、负载与实时网络速率；
  4. **待办与周期提醒**：同步 **Home Assistant 本地待办（Local To-do）**，并支持在配置文件中自定义任意到期日自动计算倒计时（车辆年检、滤芯更换、域名续费等）。
- **日夜双主题护眼 & 防残影**
  - 白天默认 **暖白类纸杂志风**（契合雾面类纸屏观感），`22:30` 自动切换 **纯黑暗夜护眼风**；
  - 每 10 分钟对画面微移 `±2px` 防止 LCD 残影，每日凌晨 `04:00` 自动重载释放浏览器内存。
- **极致轻量与单源故障隔离**
  - Python FastAPI 聚合后端 + 纯原生 HTML/CSS/JS 前端（零前端构建依赖），ARM64 / AMD64 容器内存占用 **< 40 MB**；
  - 五路数据源异步独立轮询与缓存，任意上游离线仅降级对应卡片，绝不导致页面白屏。

---

## 🏗️ 系统架构

```text
UptimeRobot API ──┐
Home Assistant  ──┼──▶ [ boe-dashboard 容器 (:8099) ] ──▶ HDMI 终端 / 浏览器 (1920×1080)
Beszel Hub      ──┤       · 定时并行拉取 & 内存缓存
Immich 相册     ──┤       · Immich 预览图安全代理
Open-Meteo 天气 ──┘       · 密钥仅存本地 config.yaml
```

---

## 🚀 快速部署（Docker Compose / QNAP NAS）

本项目通过 GitHub Actions 自动构建 `linux/arm64` 与 `linux/amd64` 多架构镜像至 GHCR，NAS 无需本地编译，拉取即用。

### 1. 准备本地配置文件

在宿主机创建数据目录（以 QNAP NAS 为例：`/share/Container/boe-dashboard/`），复制 [`config.example.yaml`](./config.example.yaml) 并重命名为 `config.yaml`，按注释填入你自己的密钥和地址。

> ⚠️ **隐私与安全建议**：真实 `config.yaml` 仅保存于本地宿主机并通过只读挂载进容器，**切勿提交到公开代码仓库**；如需通过域名公网远程查看，强烈建议在入口层（如 Cloudflare Access）开启身份验证，防止私人相册与家庭实时功耗信息暴露。

### 2. 使用 Docker Compose 启动

```yaml
services:
  boe-dashboard:
    image: ghcr.io/carlcit/boe-dashboard:latest
    container_name: boe-dashboard
    restart: unless-stopped
    network_mode: host
    environment:
      - TZ=Asia/Shanghai
      - CONFIG_PATH=/app/config.yaml
    volumes:
      - /share/Container/boe-dashboard/config.yaml:/app/config.yaml:ro
```

启动后访问：`http://<你的NAS内网IP>:8099`

### 3. 一键查找 Home Assistant 实体 ID

如果不清楚家里电表、新风、净水器或待办在 Home Assistant 中的精确 `entity_id`，容器启动后直接浏览器访问：

```text
http://<你的NAS内网IP>:8099/api/discover/ha
```

后端会自动筛选出相关的功耗、传感器、天气与 `todo.*` 实体清单，直接复制填入 `config.yaml` 并重启容器即可生效。

---

## ⚙️ 主要配置项说明（`config.yaml`）

| 配置区块 | 作用说明 |
| :--- | :--- |
| `ui` | 设置日夜自动切换时间段（如 `night_start: "22:30"`、`night_end: "07:00"`） |
| `refresh` | 分别控制高频（HA/Beszel）、中频（UptimeRobot）、低频（Immich/天气）轮询间隔 |
| `weather` | 默认城市名称与经纬度（当未配置 HA 天气实体时自动使用 Open-Meteo 免费数据） |
| `monitoring` | 填入 UptimeRobot 只读 API Key，并可按需追加 `local_monitors` 内网 HTTP 探测列表 |
| `home_assistant` | 填入 HA 内网地址、长期访问令牌、电表/待办实体 ID 及最多 4 个设备卡片配置 |
| `beszel` | 填入 Beszel Hub 地址与登录邮箱/密码，自动展示所有在线节点硬件负载 |
| `immich` | 填入 Immich 地址、只读 API Key 及相册名称（自动匹配相册 ID；若未建相册则自动回退展示收藏照片） |
| `countdowns` | 支持填写目标日期 `date: "YYYY-MM-DD"` 自动倒计时，或固定提醒徽章 `badge` |

---

## 🖥️ 显示端推荐搭配（低成本上墙）

- **硬件终端**：二手晶晨 S905L3 / S905L3A 电视盒子（2GB RAM，Android TV 9 或 Armbian），体积小、功耗约 3W、无锂电池隐患，可直接隐形固定在画屏背面；
- **全屏 Kiosk 软件**：Android 端推荐 **Fully Kiosk Browser**（支持接入 Home Assistant 远程控制亮/灭屏与定时刷新）；Linux 端可使用 Chromium `--kiosk` 模式；
- **自动开关屏**：建议在 Home Assistant 中配置定时自动化，夜间 `23:30` 自动息屏或联动智能插座断电，早晨 `07:30` 自动唤醒。

---

## 📄 开源许可

MIT License
