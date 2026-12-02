# 架构导航

本项目有桌面交易所页、桌面链上页和 Linux 交易所服务三个入口。共享业务规则、执行与持久化；窗口生命周期和服务生命周期由各自宿主负责。这里按修改任务说明入口和归属，避免从大文件逐层猜测调用关系。

## 正常调用链

```mermaid
flowchart TD
    Desktop[小军bn.py] --> App[exchange_app.App]
    App --> Exchange[共享交易所控制与批次执行]
    Web[linux_exchange.web] --> IPC[本机 Unix socket]
    IPC --> Service[worker.Service.dispatch]
    Service --> Runtime[runtime.HeadlessExchange.execute]
    Runtime --> Exchange
    Exchange --> Strategy[exchange_strategy / exchange_stocks]
    Strategy --> Client[exchange_binance_client]
    App --> Page[page_onchain.OnchainTransferPage]
    Page --> Runner[onchain_transfer_runner]
    Runner --> Relay[onchain_relay_runner]
    Runner --> EVM[api_clients.EvmClient]
    Relay --> EVM
    Client --> Journal[operation_journal / 交易所恢复核对]
    Relay --> WalletStore[RelayWalletFileStore / RelayWalletRecord]
```

链上 runner 协调转账执行；中转恢复资料由 `RelayWalletFileStore` / `RelayWalletRecord` 保存。`EvmClient` 负责签名、提交和查询，不能把提交回执视为资金业务完成。

## 修改任务与权威模块

| 要修改的内容 | 首先查看 | 边界 |
| --- | --- | --- |
| 桌面启动、单实例、主窗口 | `小军bn.py`、`exchange_app.py`、`exchange_app_base.py` | `App` 组合 mixin，base 负责窗口与退出；业务模块不从 base 借用依赖 |
| Linux 请求、身份与执行入口 | `linux_exchange/web.py`、`ipc.py`、`worker.py`、`runtime.py` | web 不持有交易凭据；worker 管认证和命令身份，runtime 调共享业务；Unix 服务端仅在 `serve()` 构造 |
| 交易设置的含义与验证 | `exchange_constants.py`、`exchange_settings.py` | 默认值/选项和解析各有一处定义；桌面变量与 Linux schema 使用同一来源 |
| 设置到策略参数的映射 | `exchange_strategy_factory.py` | `TradeSettingsSnapshot` 固定任务参数；单账号、批量入口保留各自账号、回调和运行上下文 |
| 任务调度、停止与清理 | `exchange_controller.py`、`exchange_app_batch.py` | 并发、停止事件、清理完成与后台线程判定沿用既有实现；不要在平台入口另写一套 |
| 通知、拒绝和确认 | `exchange_interaction.py`、`worker.ServiceInteraction` | 共享方法通过当前实例路由；桌面默认当前模块的 `messagebox`，Linux 显式注入，不修改全局 Tk 函数 |
| 现货/合约/分仓/理财 | `exchange_strategy.py`、`exchange_binance_client.py` | 批次组织与单账号策略分开；API 的未知结果进入既有恢复核对 |
| 股票交易 | `exchange_app_stocks.py`、`exchange_stocks.py` | 股票协议、成交与清理规则独立，复用同一宿主交互边界 |
| 链上页面组合与执行 | `page_onchain.py`、`page_onchain_base.py`、`onchain_transfer_runner.py` | base 负责页面和宿主能力；导入、查询、钱包和执行 mixin 直接引用依赖归属模块 |
| 中转提交、确认和回收 | `onchain_relay_runner.py`、`onchain_relay_wallets.py` | `_RelayBatchItem` 声明单轮内存状态，`RelayWalletRecord` 保存恢复资料，两者不要混用 |
| 配置、加密与原子保存 | `app_paths.py`、`stores.py`、`secure_config.py`、`secret_box.py` | 加密配置统一用 `_save_authenticated_config`；快照恢复仍保留主文件/备份及既有错误语义 |
| 交易所操作账本和多文件事务 | `operation_journal.py`、`config_transaction.py` | 请求身份、提交前记录和恢复核对不能由界面层替代 |

## 宿主交互的约束

Linux 的 `ServiceInteraction` 持有本服务的日志入口和线程本地请求上下文。请求线程中，错误/警告拒绝当前操作；后台线程只记录日志。确认仅接受当前线程的已确认标志，`dispatch()` 在成功和异常后都复位。注入在 runtime 构造之前完成，初始化阶段也不会意外打开桌面弹窗。

桌面的默认交互直接使用当前调用模块的 `messagebox`，保留窗口 parent、返回值及现有测试的替换入口。新增共享执行路径必须走实例交互，不能重新全局替换 Tk 函数。

## 状态与兼容

- `_RelayBatchItem` 的八个私有瞬态字段只描述本轮提交、确认和费用汇总，保留原名和默认值；不进入构造参数、repr 或相等比较。字段反射及 `dataclasses.asdict()` 现在会包含它们，不能把 `asdict(item)` 直接作为持久化载荷。它们不是持久化恢复字段，不允许作为重新付款的依据。
- `app_paths.py` 是路径定义来源。Linux 独立 worker 在加载业务模块前通过 `bootstrap.configure_data_directory()` 配置路径，不能在同一解释器加载桌面后再重定向路径。
- 桌面双配置保存沿用失败回滚：原主文件缺失时从已有备份读取快照，读取失败在任何保存前中止。它尚未采用 Linux `config_transaction` 的跨文件事务日志；不能将普通保存描述为断电事务保证。
- `exchange_app_base.py` 与 `page_onchain_base.py` 暂保留历史导出，供旧导入路径兼容；新业务调用方直接导入权威模块。只有核实外部兼容要求并完成调用方迁移后，才能删除这些门面导出。
- 当前共享 mixin 仍包含桌面展示方法，Linux 用已有 Value/ViewState 适配；尚未把全部 UI 与执行类拆开。`exchange_binance_client` 和 `exchange_funds_recovery` 的延迟导入关系也仍保留。本轮没有用新增分层替代这些未经验证的边界。

## 展示层批量更新

- `exchange_app_accounts` 的选择变量仍是账号是否参与任务的唯一来源。导入、加载、全选/取消全选只暂缓派生的表头文字刷新，作用域结束（含异常）后同步重算；逐账号变量、行更新、去重、保存调度和提示不变，不维护第二份选中数量。
- `shared_utils` 按目标日志控件收集消息，沿用同一个主线程 UI bridge 刷新。链上运行/报错日志使用各自的有序缓冲，但共用已有文本渲染、脱敏、高亮、裁剪和滚动逻辑；磁盘记录仍逐条立即写入，分类与三天保留规则不变。
- UI bridge 是刷新节拍的权威来源，普通回调不合并、不丢弃，按原顺序执行。移除没有读者的队列阈值标志；保留队列调用参数兼容，以及 `task_progress` 实际使用的批量阈值与任务线程数，不将两者混同。
- Windows/macOS 使用同一套桌面实现；Linux 继续使用现有 Value/ViewState 与 timer pump，不新增 Tk 控件或链上功能。展示契约由 `tests/test_presentation_batches.py` 保护。

## 验证入口

依赖方向、无桌面组合导入、实例交互、页面方法归属、瞬态字段和加密快照由 `tests/test_architecture_boundaries.py`、`test_exchange_interaction.py`、`test_onchain_architecture.py` 保护。资金与恢复行为继续使用既有真实签名和加密账本测试，仅替换网络边界。

完整本地门禁为 `python3 tools/run_full_regression.py`，成功必须输出 `REGRESSION OK`。源码验证、各平台原生验收和发行包发布是不同结果；本地重构不自动更新运行中的进程或旧安装包。
