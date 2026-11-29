# Linux 一行命令安装与管理

适用 Ubuntu 24.04、Debian 12/13，x86_64（AMD64），Python 3.11+ 和 systemd。先通过 SSH 登录服务器，以下命令在服务器终端执行。

## 安装最新版

```bash
curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 https://github.com/yushengsheng/xiaojun-bn/releases/latest/download/install-linux.sh -o install-linux.sh && sudo bash install-linux.sh 26483
```

只改最后的面板端口，范围 1024–65535，不能与内部端口 18880 相同。首次安装必须指定端口；安装器自动识别公网 IPv4 并申请 HTTPS 证书，不需要在命令里填写程序密码。

安全组和防火墙需放行 **TCP 80** 和面板端口；保留 TCP 80 供自动续证。内部端口不对公网开放。多出口、使用域名或公网地址识别失败时，在末尾追加 `--host 你的公网IP或域名`。

没有 curl 时先运行 `sudo apt-get update && sudo apt-get install -y curl`。sudo 询问的是系统密码，与程序密码不同。

## 安装指定版本

```bash
curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 https://github.com/yushengsheng/xiaojun-bn/releases/latest/download/install-linux.sh -o install-linux.sh && sudo bash install-linux.sh 26483 --version v1.1.91
```

修改端口和版本号即可。版本必须已经正式发布且包含 Linux 自动安装包；支持 v1.1.90 首次安装。下载后校验发行包和文件哈希；不存在或不兼容的版本不会覆盖现有程序。已有安装时拒绝降级和更改原端口。

## 第一次打开设置密码

安装成功后，终端给出专用 HTTPS 初始化链接。**第一次用该完整链接打开面板**，初始化码会自动填入，在页面设置至少 8 位的程序密码即可。

初始化链接用于防止其他人抢先设置密码，不要转发；设置成功后初始化码失效。以后访问普通面板地址并输入密码。更新无需重新指定端口或设置密码；服务器重启或升级后需要重新解锁。

安装不会添加交易所账号或自动开始交易。关闭浏览器不会停止服务器任务。

## 一行更新到最新版

```bash
curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 https://github.com/yushengsheng/xiaojun-bn/releases/latest/download/install-linux.sh -o install-linux.sh && sudo bash install-linux.sh --update
```

无需版本、IP、端口或密码。保留原账号、密码、端口、配置、证书及恢复记录；已经最新则跳过且不重启，未安装则提示先安装。指定某个更新版本可追加 `--version v1.1.91`，仍拒绝降级。

交易、查询、撤单和清理任务全部空闲后才可更新。忙碌、状态不明、安装不完整或有自定义服务/源码改动时拒绝覆盖。准备完成后短暂停网页入口并再次核对空闲，切换失败自动回退；不会自动开始或重跑交易。更新至少需 1 GiB 可用空间，旧版本和私有部署备份保留。

## 一行卸载

```bash
curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 https://github.com/yushengsheng/xiaojun-bn/releases/latest/download/install-linux.sh -o install-linux.sh && sudo bash install-linux.sh --uninstall
```

适用于含卸载管理器的 v1.1.91 及后续版本；旧版本先更新。卸载同样要求任务空闲、安装可验证；不关闭其他程序，不删除共享系统依赖。

旧源码、账号、密钥、密码配置、证书和恢复记录移入仅 root 可访问的 `/var/backups/xiaojun-exchange/uninstalled-<时间戳>/` 私有备份，不会直接丢弃。相关目录必须位于同一文件系统才能完整移动和回滚，否则在停止服务前拒绝操作。备份含敏感资料，需妥善保管。

**卸载后重装是全新初始化：重新指定端口，第一次打开重新设置密码。** 旧账号和恢复记录留在备份，不自动导入新安装。备份不是垃圾文件，不自动清理；恢复旧资料仍需对应密钥和原密码。

## 高级用法及故障提示

- 自备证书：追加 `--host 地址 --tls-cert 完整证书路径 --tls-key 私钥路径`，由原工具续期，不要求本安装器占用 TCP 80。
- `--check` 仅预检；`--backend-port` 可选内部端口。更新不能更改已有面板端口或地址。
- 保留旧的 `公网IP 端口 '密码'` 和 `--password` 用法。仅明确指定新密码时验证旧密码并改密；`--password ''` 保留密码，不是清空密码。普通 `--update` 不改密码。
- 端口占用时另选端口，不关闭原服务。证书失败时检查公网地址及 TCP 80 可达性。
- 遇到未完成安装、升级、改密或卸载标记，保留现场与备份，先检查服务；勿删除账号、密钥或账本后强行重装。
- GitHub 源码提交不等于正式发行，安装和更新仅使用已发布 Release。

查看运行服务：

```bash
sudo systemctl status xiaojun-exchange-worker xiaojun-exchange-web xiaojun-exchange-nginx --no-pager
```

详见 [Linux 运行说明](linux_exchange/README.md)。
