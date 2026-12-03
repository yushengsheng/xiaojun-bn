# HANDOFF

> 2026-12-03 · v1.1.94发布进行中

- 用户最新明确授权更新GitHub并发布新版，当前任务覆盖提交、推送和正式Release；不包含用户服务器操作或自动升级已安装客户端。
- 原项目main与origin/main起点43a231c。最新正式版v1.1.93，v1.1.94本地/远端均未使用。全部前轮优化、测试与记录应一起保留并发布。
- 已完整读取RELEASE.md、RELEASE_GUARDRAILS.md；只能由同一标签触发唯一release-windows-exe.yml，Windows/Linux全部六资产一起发布。失败按仓库同标签恢复规则处理。
- 当前独立复核进行中，发布说明已更新；下一步冻结最终工作树，执行python3 tools/run_full_regression.py。先前优化验收不能代替本次最终发布门禁。
- 临时工作位于项目内测试文件夹/release-20261203；只复制版本源码、测试及已校验的代理程序，不复制账号、密钥、运行数据。短临时目录避免Unix socket路径过长。
- TODO.md为当前进度，CHANGELOG.md记录最终门禁、提交、工作流、资产与清理证据。原资金路径和清理规则保持，未执行真实交易。
