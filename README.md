# 🖼️ BOE E1s Home Dashboard

> 专为 **21.5" 1920×1080 横屏类纸护眼画屏 / 家用副屏** 打造的极轻量家庭信息与运维中控看板。

将闲置的电子画屏、便携屏或普通 1080P 显示器，通过一块几十元的低功耗电视盒子 / 开发板，改造成兼具 **高颜值电子相框** 与 **家庭智能中枢 + 服务运维监控** 的常驻信息面板。

---

## ✨ 核心特性

- **左 42% · 精确 `3:4` 竖版画框美学区（适配手机竖拍照片）**
  - 在 1920×1080 屏幕上左侧比例精确对齐 `3:4`（约 `776×1032`），手机竖拍照片零裁切原汁原味呈现；遇到横版照片时自动启用「同图柔光高斯模糊底 + 居中装裱展示」，横竖通吃永不切头；
  - 对接 **Immich** 指定精选相册，支持按名称自动匹配、双图层平滑淡入淡出轮播与 `preview` 缩略图安全代理；
  - 底部紧凑叠加极简大字号时钟、日期与实时天气 / 湿度 / PM2.5（不遮挡竖版人像主体）。
- **右 58% · 四大舒展信息卡片**
  1. **服务与域名监控**：对接 **UptimeRobot 免费只读 API** + 可选内网 HTTP 探测；正常时克制柔和，中断时整卡红标高亮提醒；
  2. **全屋能源与设备（Home Assistant）**：实时总功率（W）、昨日用电量（kWh）、上月电费参考及 4 台高频家电状态胶囊（支持自定义阈值预警）；
  3. **服务器与网络（Beszel + UniFi Controller）**：上半区展示 NAS 与云端 VPS 的 CPU、内存、磁盘、真实温度与负载；下半区对接本地 UniFi Controller API，横排展示网关、PoE 交换机（含实时供电瓦数）与无线 AP（含连网终端数）；
  4. **待办与二十四节气物候卡**：有待办时同步 **Home Assistant 本地待办**；无待办时自动切换极简杂志风 **二十四节气物候短句 + 年度进度条**，右侧常驻周期倒计时提醒。
- **全天三段式护眼节律 & 防残影**
  - `07:00 ~ 19:59`：**暖白类纸杂志风**；
  - `20:00 ~ 22:59`：**低蓝光暗夜模式**（保持完整双栏信息，柔和降亮）；
  - `23:00 ~ 06:59`：**纯黑极简助眠休息屏**（隐藏全部卡片与照片，仅大字提醒早睡 + 展示 **明日天气预报与最高/最低温及穿衣/带伞提示**）；
  - 右上角隐藏悬浮条支持一键预览日间 / 暗夜 / 助眠三种模式；内置防 LCD 残影微移与每日 `04:00` 自动重载防内存泄漏。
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
      - CONFIG_PATH=/config/config.yaml
    volumes:
      - /share/Container/boe-dashboard:/config:ro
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
