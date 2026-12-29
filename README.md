# 科研资源管理器 · SLURM Dashboard

用浏览器查看 Slurm 集群、作业和历史核时，也可以浏览本机与集群文件、预览 Markdown、查看日志并在两端传输文件。界面主要使用中文。

**v21 是源码发行版。** Windows Host 负责网页和长期历史，Linux Agent 在 Slurm 作业内采样。两端通过 SSH 隧道通信。旧版的单机启动脚本不再适用。首次运行只启动本地界面，集群管理和远程访问默认关闭。没有连接 Agent 时，集群视图没有实时数据。

[English quick start](#english-quick-start) · [部署指南](docs/DEPLOYMENT.md) · [环境变量示例](.env.example)

## 界面演示

[观看五段操作录屏（MP4，无声，中文字幕）](docs/media/v21-walkthrough.mp4) · [节点详情](docs/media/v21-node.png) · [核时统计](docs/media/v21-usage.png) · [Markdown 预览](docs/media/v21-files.png)

https://github.com/user-attachments/assets/e6bb3079-25a7-490b-9341-3ec7c1a75747


[![节点详情：左侧卡片列出示例节点的分配资源，右侧折线分别显示 CPU 和内存的历史采样。](https://raw.githubusercontent.com/Finanfund/SLURM-Dashboard-Release/main/docs/media/v21-node.png)](docs/media/v21-node.png)

录屏使用 **v21 公开版前端和合成数据**，没有连接真实的 Slurm 集群。先打开后端状态，看看 Windows Host 从哪个 Linux Agent 接收采样；再点开一个节点，对照已分配的 CPU 核数与实际占用曲线。后半段在已归档作业里搜索样例名、切换用户比较每日和累计核时，最后在文件管理器里直接读一份示例运行手册。画面里的用户、作业和文件都是虚构的；演示不提交作业，也不读写个人文件。

## 在 Windows 上启动

在解压后的项目根目录打开 PowerShell，使用 Python 3.11 或 3.12。以下示例使用 3.12。

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[windows]"
.\scripts\run_windows.ps1
```

打开 [http://127.0.0.1:8080](http://127.0.0.1:8080)，用终端首次显示的随机密码登录。如果端口已占用，可运行 `.\scripts\run_windows.ps1 -Port 18080` 并改用相应地址。启动脚本默认将本机凭据、历史和缓存存放在 `.runtime/dev-data/`。请妥善保管该目录，分享源码时不要打包它。

如需 Markdown 转 PDF，另行运行 `.\scripts\install_playwright.ps1`。网页依赖已随源码附带，使用界面无需 Node.js。

## 项目结构

| 路径 | 主要职责 |
| --- | --- |
| [windows_host](src/slurm_dashboard/windows_host) | FastAPI、WebSocket、身份验证、SSH、文件传输、历史归档和 PDF |
| [web](src/slurm_dashboard/windows_host/web) | HTML 模板、JavaScript、CSS 和本地前端依赖 |
| [cluster_agent](src/slurm_dashboard/cluster_agent) | Slurm 查询、节点探针、作业操作、文件服务、数据暂存和作业续期 |
| [shared](src/slurm_dashboard/shared) | 两端共用的数据模型、传输协议和作业标识解析 |
| [packaging](packaging) 和 [scripts](scripts) | Windows 打包、Linux 离线包构建和清单校验 |
| [tests](tests) | 协议、持久化、前端行为、文件边界和两端接口测试 |

## 接入自己的集群

仓库里的主机、用户名、节点和分区都是示例。先按[部署指南](docs/DEPLOYMENT.md)调整节点清单、SSH 和文件访问范围，再构建 Agent。连接后，页面上的作业和文件操作会以配置的账户实际执行。请只在获准使用的环境中启用这些功能。

## English quick start

This source release pairs a Windows web host with a Linux agent running inside a Slurm allocation. The host owns the UI, SSH connection and historical database. The agent samples nodes, buffers events and handles cluster operations. The UI is primarily in Chinese.

Run the three PowerShell commands above with Python 3.12, then sign in at `http://127.0.0.1:8080` using the generated first-run password. Local mode starts without a cluster. To connect a site, adapt the sample partition catalog and SSH settings, supply a Linux runtime, and build an agent bundle. See [deployment notes](docs/DEPLOYMENT.md#site-adaptation-checklist). No credentials, live data, runtime binaries or configured cluster are included.

## 许可证

项目代码采用 [MIT](LICENSE) 许可证。第三方前端库、字体和相关代码保留各自的许可证，详见[第三方组件清单](src/slurm_dashboard/windows_host/web/static/vendor/THIRD_PARTY_LICENSES.md)。
