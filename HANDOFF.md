# HANDOFF

> 2026-12-03 · v1.1.94发布进行中

- 用户最新明确授权更新GitHub并发布新版，当前任务覆盖提交、推送和正式Release；不包含用户服务器操作或自动升级已安装客户端。
- 原项目main与origin/main起点43a231c。最新正式版v1.1.93，v1.1.94本地/远端均未使用。全部前轮优化、测试与记录应一起保留并发布。
- 已完整读取RELEASE.md、RELEASE_GUARDRAILS.md；只能由同一标签触发唯一release-windows-exe.yml，Windows/Linux全部六资产一起发布。失败按仓库同标签恢复规则处理。
- 独立复核与本次最终完整门禁已通过：792项、四审计、GUI/代理自检，REGRESSION OK，199.42秒；198份交付文件与验收树一致。28项改动已提交推送为cc509022eb32089e5e97b1dec31bbbea42f525e5，v1.1.94标签指向该提交。
- 首次源码CI 47087034731 Windows因三个测试的日志句柄未关闭导致临时目录删除失败，macOS通过；首次发布47087379055已取消，且API确认Release v1.1.94不存在。只修正tests/test_linux_redaction_lifecycle.py测试清理顺序，完成独立复核和全门禁后推送修复，删除失败标签并按同版本规则重建。不能跳过检查、换版本或手工上传。失败日志和运行信息保留于任务目录。
- Windows核验脚本由audit_platform准备，Linux只读核验脚本verify_linux_assets.py由audit_runtime准备，均只在任务目录操作，不运行/安装下载产物。
- 临时工作位于项目内测试文件夹/release-20261203；只复制版本源码、测试及已校验的代理程序，不复制账号、密钥、运行数据。短临时目录避免Unix socket路径过长。
- TODO.md为当前进度，CHANGELOG.md记录最终门禁、提交、工作流、资产与清理证据。原资金路径和清理规则保持，未执行真实交易。
