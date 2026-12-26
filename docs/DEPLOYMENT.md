# 从本地界面接入 Slurm

先按 [README](../README.md) 在 Windows 上启动。只查看界面或开发本地功能时，可以跳过集群部署。源码包不包含可执行程序、Python 运行时、浏览器、用户数据库或站点配置。

## 1. 确认两端的运行条件

- Windows Host 使用 Windows OpenSSH 的 `ssh.exe` 和 `scp.exe`。在本机配置好认证和主机密钥，确认允许通过登录节点访问分配到的计算节点。
- Agent 需要 Linux、Slurm 命令行和计算节点本地的 `/var/tmp/$UID/slurm-dashboard-local/`。请先确认站点允许常驻采样作业、SSH 转发和节点探测。部分指标依赖 cgroup、GPU 工具和进程读取权限。
- 计算节点上连接登录节点的默认别名为 `mgmt`。按实际站点配置别名，或检查 [Agent 参数](../src/slurm_dashboard/cluster_agent/cli.py) 中的 `--login-host`。Host 登录地址单独设置。
- 确认节点内部网络的访问范围。Agent 默认监听 `0.0.0.0:28765`，只应允许所需的内部连接。请勿把 Agent、SSH 转发端口或本地管理页面直接暴露在公网。

## 2. 替换示例站点

修改 [cluster_lifecycle.py](../src/slurm_dashboard/windows_host/cluster_lifecycle.py) 中的 `_LIFECYCLE_LAUNCH_OPTIONS` 和 `_RECOVERY_PARTITION_PRIORITY`。前者每行包含分区、时限上限、节点列表和可选时限，后者决定故障恢复时的候选顺序。页面从 Host 获取清单。若调整首选项，也应更新 [配置默认值](../src/slurm_dashboard/windows_host/config.py) 和 [模板备用选项](../src/slurm_dashboard/windows_host/web/templates/index.html)。

初次接入时请核对申请的内存和时限。示例控制器申请 64 GiB 内存，默认允许续期，可在连接前关闭自动续期并选择短时限。检查 [supervisor.py](../src/slurm_dashboard/windows_host/supervisor.py) 中的 `AgentJobConfig`，按站点规则修改提交参数。

按日统计核时使用 UTC+8 日界。其他时区需同步调整 [history_usage.py](../src/slurm_dashboard/windows_host/history_usage.py) 和 [usage_stats.js](../src/slurm_dashboard/windows_host/web/static/js/usage_stats.js)。

## 3. 构建离线 Agent

在 Windows 项目根目录执行。构建脚本使用项目内的 uv、Python 3.12 和 Linux x86-64 依赖锁。请自行准备可信的 Linux CPython 3.12 运行时归档，其顶层目录下应有 `bin/python3`。下面的归档名称仅作示例。

```powershell
.\scripts\bootstrap_windows.ps1
.\scripts\build_cluster_bundle.ps1 -ReleaseId demo-v1 -RuntimeArchive .\runtime\cluster\python-linux-x86_64.tar.gz
```

构建生成 `dist/cluster/demo-v1.tar.gz` 和 `demo-v1.deployment.json`。请将两者放在一起。构建不会提交作业。重复构建请用新的 release ID。需要 Windows 独立程序时，完成上述步骤再运行 `.\scripts\build_windows.ps1`，它会嵌入最近构建的 Agent 和用于 PDF 渲染的浏览器。

## 4. 指定连接参数

[.env.example](../.env.example) 是变量清单，程序读取进程环境。请在本地替换以下示例，不要将真实值写回仓库。文件根目录应指向自己获准读写的专用子目录。分区、节点、时限三者必须在第 2 步的清单内。

```powershell
$env:DASHBOARD_LIFECYCLE_SSH_HOST = "login.example.invalid"
$env:DASHBOARD_LIFECYCLE_SSH_USER = "example"
$env:DASHBOARD_AGENT_FILE_ROOT = "/home/example"
$env:DASHBOARD_LIFECYCLE_DEFAULT_PARTITION = "servicelow"
$env:DASHBOARD_LIFECYCLE_DEFAULT_NODE = "svc01"
$env:DASHBOARD_LIFECYCLE_DEFAULT_WALLTIME = "0-01:00:00"
$env:DASHBOARD_AGENT_DEPLOYMENT_FILE = (Resolve-Path .\dist\cluster\demo-v1.deployment.json).Path
$env:DASHBOARD_CLUSTER_LIFECYCLE_ENABLED = "1"
.\scripts\run_windows.ps1
```

Host 会拒绝示例主机、账号和文件根目录。托管模式下保持 `DASHBOARD_AGENT_ENABLED=0`，该开关用于手动接入一个已运行的 Agent。首次在界面里发起连接可能创建真实 Slurm 作业。请检查所选分区、节点和用量限制。断开 Host 连接后，Agent 可能仍在采样并占用配额。

## 数据流与检查

Agent 将带序号的采样事件写入节点端 Outbox。Host 经 SSH 隧道读取事件，将已收到和已持久化的进度分别确认。长期历史由 Host 保存。部署时应保留节点本地的未确认事件，先检查同步状态再清理旧数据。不要将其他用户的凭据、生命周期文件或历史数据库放入新实例。

开发测试需要 `dev` 和 `cluster` 依赖，部分 JavaScript 测试需要 Node.js。部分测试依赖 Linux 或可选的旧版归档。

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[windows,cluster,dev]"
.\.venv\Scripts\python.exe -m pytest -q
```

## Site adaptation checklist

1. Start the Windows Host locally. Keep remote access off while configuring the deployment.
2. Set site-specific partitions, node lists, allowed walltimes, memory requests and recovery order in `windows_host/cluster_lifecycle.py` and `supervisor.py`. Check the compute-to-login SSH alias, node-local storage and access rules.
3. Build the Linux agent from a trusted x86-64 CPython 3.12 runtime. Keep the archive and deployment JSON together. The optional Windows build embeds the most recent bundle.
4. Set the environment variables above with your own SSH destination, restricted file root and catalog entries. The examples are deliberately unusable. Keep secrets and state outside source control.
5. Check allocation limits before connecting. A managed connection can submit and renew jobs. Disconnecting the Host can leave sampling active.
