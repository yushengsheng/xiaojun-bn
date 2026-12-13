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
| 交易所限流 | `exchange_binance_client.SharedRateLimitGate` | 任务入口读取等待设置，同一控制器只共享单调时钟截止点，任务和账号保留各自停止事件。公开查询、校时和签名请求都要遵守等待。Linux 运行版本由 `app_version` 提供，网页启动时读取 |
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

- 桌面与 Linux 导入都由 `ExchangeAppAccountsMixin._new_import_accounts` 解析并按原顺序去重。桌面插入即确定行号，删除后重新编号。每行只持有自己注册的三个 Tcl 监听句柄，移除、清空和正常关闭时由注册方解除。Linux 仍由 `replace_accounts` 校验并成组保存凭据和开关。
- 链上三种模式共用 `_rows_and_key` 和 `_row_renderer`，整表与局部更新从同一来源读取列值和状态。共同地址的展示校验结果只在一次同步绘制期间有效，切换凭证或地址后重新计算。全选仅更新勾选列并清除单行焦点，草稿独立勾选。付款、重试及回收不使用绘制结果。
- `exchange_app_accounts` 的选择变量仍是账号是否参与任务的唯一来源。导入、加载、全选/取消全选只暂缓派生的表头文字刷新，作用域结束（含异常）后同步重算；逐账号变量、行更新、去重、保存调度和提示不变，不维护第二份选中数量。
- `shared_utils` 按目标日志控件收集消息，沿用同一个主线程 UI bridge 刷新。链上运行/报错日志使用各自的有序缓冲，但共用已有文本渲染、脱敏、高亮、裁剪和滚动逻辑；磁盘记录仍逐条立即写入，分类与三天保留规则不变。
- UI bridge 是刷新节拍的权威来源，普通回调不合并、不丢弃，按原顺序执行。移除没有读者的队列阈值标志；保留队列调用参数兼容，以及 `task_progress` 实际使用的批量阈值与任务线程数，不将两者混同。
- Windows/macOS 使用同一套桌面实现；Linux 继续使用现有 Value/ViewState 与 timer pump，不新增 Tk 控件或链上功能。展示契约由 `tests/test_presentation_batches.py` 保护。

## 派生进度与批次边界

链上 `row_status`、查询状态及回收状态仍由各自原方法逐项维护。`shared_utils.flush_queued_ui_renders` 按原顺序执行每条回调，页面通过 `_ui_render_batch()` 将同一刷新批次内已经触发的派生进度文字重算收敛到末尾一次；`task_progress` 仅保存嵌套深度和待刷新标记，不保存第二份成功/失败计数。

开始、重置和结束仍立即更新显示，结束会清除批次待刷新标记，防止嵌套刷新结束后覆盖完成文字。批次外的线程数阈值、延迟和普通回调顺序保持原规则；底层业务提交、恢复、行投影和事件均不合并。`tests/test_task_progress_batches.py` 覆盖真实页面入口、Tcl 变量、嵌套刷新与异常释放。

交易所汇总的权威来源仍是 `_current_batch_summary`：账号结果、逐币金额、理财数量在原锁内立即写入，检查点仍同步调用。各记录入口共用已有金额归一化方法，汇总文字在已有 UI bridge 节拍到达时才从当前批次计算，不维护第二份汇总计数或跨批次快照。完成时立即显示最终结果并保留原失败重试列表；晚到的刷新只读取当前批次，不能用旧快照覆盖完成结果。`tests/test_batch_summary_updates.py` 覆盖全部汇总类别、多线程生产、金额覆盖、结束和下一批次衔接。

## 资源交接与关闭

余额查询创建的客户端在交付前由查询线程负责；携带 `on_discard` 的 UI 回调入队后，由队列负责执行前的丢弃清理，开始执行后由回调负责接管或关闭。App接管成功后沿用原替换/关闭入口。停止桥、关闭竞态、已取出的批次及批次作用域异常均释放尚未执行的资源回调；普通回调仍按原FIFO执行。清理在队列锁之外进行，不另建待接管客户端表。`tests/test_ui_resource_lifecycle.py` 使用真实客户端，仅替代HTTP传输，并覆盖接管前后异常。

交易所控制器与链上页面仍各自管理原有托管线程集合，启动失败时撤销本次注册并原样抛出异常。Linux `Service` 按账号列表及其修订号重建脱敏索引，在成功锁定、销毁账号或关闭后释放。索引按首字符和长度筛选，逐字匹配，从左向右、同位置长串优先。构建、使用和清理共用私有锁，避免晚到日志回填旧实例。忙碌任务和失败操作继续保留原索引。缓存释放不等于语言运行时的安全内存擦除。

## Linux 持续运行状态

- 默认状态接口与事件流始终返回完整表格。新面板通过 `compact=1` 请求按连接复用表格，首帧、重连及版本变化时仍返回完整账号和资产。日志序号与表格版本独立。浏览器只在同一服务实例、同一表格版本内复用，否则重新请求完整状态。退出时清理两张表和签名。
- `HeadlessExchange.panel_tables` 在生成展示数据前读取版本，确保读取期间的更改会触发下一次更新。账号重建、开关、网络、状态、任务活动标记及资产写入负责更新版本，行数覆盖清空操作。新增展示字段或写入口时必须同步覆盖版本更新。表格修订号与日志脱敏索引分开，状态变化无需重建凭据索引。
- `HeadlessExchange` 的定时器堆维护截止时间、顺序、回调与参数，待执行令牌集合决定任务能否入选本轮 ready 快照。令牌在取消或提取到期任务时移除；对已完成/未知令牌的取消不保留历史记录。同轮 ready 快照、最小延迟与回调异常处理保持既有语义，由 `tests/test_linux_timers.py` 覆盖共享账号保存的真实自取消链。
- Linux 批量选择在每次请求内构造一次有效账号 ID 集合，逐行校验全部完成后再沿用原保存及回滚；网页全选每次只计算一次目标选择值。不缓存跨请求的账号身份，公共 `selected_accounts` 契约保留。
- 网页资产表从每次状态快照的五个显示字段生成内容签名；相同显示内容和顺序保留现有 DOM，有变化才重建。该签名仅是展示投影，`state.assets` 仍是结果来源；退出时同时清空 DOM 与签名。`tests/test_linux_frontend.py` 在真实浏览器检查更新、删除、排序、空态、会话隔离与未变快照零 DOM 变更。

## 构建依赖的边界

`tools/pyinstaller_common_args.py` 仍为 Windows 打包参数的共同来源。移除逐包 `collect-all` 清单，原生扩展与CA由现有标准 hook 负责；显式声明动态导入的EVM入口、`eth_account`/`eth_utils`运行数据和cytoolz版本元数据，并从requests、cryptography、eth-account、PySocks四个功能根递归保留分发元数据及许可证/NOTICE，避免另维护间接依赖清单。助记词字典、KZG数据及动态加密后端仍保留；构建工具setuptools及Pydantic可选Rich调试器不进入产物。本程序仅加载预编译库，不执行CFFI编译或schema调试。Linux源码包与依赖锁保持原规则。

`selftest_basic_checks` 在真实产物中验证证书/版本资源、助记词导入、legacy/EIP1559签名恢复及AES后端互读。代理候选只接受文件；端口绑定权限错误由绑定点明确标记，自检不能根据错误文本把可执行文件启动失败当成环境跳过。源代码测试通过不能替代包内动态资源及代理启动验收。

## 验证入口

依赖方向、无桌面组合导入、实例交互、页面方法归属、瞬态字段和加密快照由 `tests/test_architecture_boundaries.py`、`test_exchange_interaction.py`、`test_onchain_architecture.py` 保护。资金与恢复行为继续使用既有真实签名和加密账本测试，仅替换网络边界。

完整本地门禁为 `python3 tools/run_full_regression.py`，成功必须输出 `REGRESSION OK`。源码验证、各平台原生验收和发行包发布是不同结果；本地重构不自动更新运行中的进程或旧安装包。
