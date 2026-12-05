# 注册与发现：Provider 地址从哪里来

[调用链总览](index.md) · [English](../../en/architecture/registry.md)

## 模块职责

注册与发现按 Java 接口查找 Provider 地址：从 ZooKeeper 的接口级 `providers` 节点或 Nacos Naming 获取实例，转换为调用方可用的端点，并接收地址变化通知。它负责**发现地址**，不保存业务调用的候选集合；候选的维护与选择由[服务 Driver](selection.md)负责。Java 方法定义由[元数据](metadata.md)处理，请求的发送由[传输](transport.md)处理。

## 查询与交接

业务调用找不到服务 Driver 时，`DubboClient.QueryInternalAsync` 通过 `DubboClient.DiscoverProvidersAsync` → `ProviderDiscovery.GetProviderEndPointsAsync` 查询 Provider。发现层返回后端无关的 `ProviderRegistrySnapshot`：可用端点、明确空快照，或暂时不可用/无效请求等状态。只有 `Available` 快照交给新 Driver；从新发现的端点选择前，会重新检查元数据约束，包括 HTTP/JSON 的重载限制，本次快照被并发的较新发现覆盖时也要重检；没有端点时不会发送请求。已有 Driver 但没有端点时，调用会主动重新发现。Driver 有候选但执行器不可用是选择阶段的问题，不属于重新发现的条件。

元数据读取 Java 方法定义前，也可能通过 `GetProviderEndPointsForMetadataAsync` 查找 Provider。这条路径复用地址发现，但不会创建业务调用的 Driver。`ProviderDiscovery` 按服务名用惰性任务保证同一在途查询只启动一次，完成后移除在途记录；它不维护第二份可调用节点列表。瞬时失败保留既有 Driver 候选；确认空快照才清空已有候选。

| 来源 | 地址如何取得 | 变化如何通知 |
| --- | --- | --- |
| ZooKeeper | `ZooKeeperProviderRegistry` 读取接口 `providers` 路径下的 `dubbo://`、`tri://` 子节点并规范化端点；只收录 host 能解析为 IP 地址的记录，不做 DNS 解析。 | 适配器用共享 watcher 将一次性 children watch 转成服务级快照失效通知。空的 `providers` 目录同样安装 watch；目录尚未创建时直接在 `providers` 路径安装存在性 watch，无需列举接口父目录。 |
| Nacos Naming | `NacosProviderRegistry` 按接口及分组查询实例，只使用健康、已启用的实例。 | 通过 `MyNacos` 的 Naming 订阅产生同一种服务级失效通知。 |

空快照、暂时不可用、无效请求和权限错误由状态区分。ZooKeeper 子节点全部被过滤时是空端点快照；缺少端口或端口为零的 URL 逐项忽略，避免异常注册数据使其他健康节点的快照也不可用；SDK/连接异常不伪装成空结果。ZooKeeper 路径校验、SDK 的 `ArgumentException`/`BadArguments` 和 Nacos 无效参数映射为无效请求；无效的 ZooKeeper 完整路径会在注册路由或读取之前被拒绝；ZooKeeper 的 `NoAuth`/`AuthFailed` 与 Nacos 的 `NO_RIGHT` 映射为权限错误。

## 变化与状态更新

ZooKeeper 与 Nacos 的事件都被转换为服务级快照失效通知。发现层在收到通知后重新读取完整快照；通知若与初始读取并发，会排队等待当前读取结束（包括读取抛异常）再触发刷新，避免同步订阅回调重入查询，也避免被在途查询合并吞掉。若服务已有 Driver，或首次快照仍在应用中，就重新发现并更新候选及序号，防止通知后再装入旧的首次快照；若只有元数据缓存，就刷新该缓存；Driver、在途应用和元数据缓存都没有时，不因通知创建 Driver。变化通知不会重放业务请求。

`Available` 快照更新 Driver；注册中心刷新也会刷新缓存元数据，即使 Driver 未变化或通知快照已被较新发现覆盖，因为业务调用可能已安装新 Provider，而签名缓存仍来自旧 Provider；元数据自身的独立订阅也处理仅元数据变化的情况；确认 `Empty` 时清空已有 Driver 候选并刷新缓存元数据；`Unavailable` 等失败状态只记录，不清空候选。ZooKeeper 断线或会话过期仍由原连接 watcher 处理；会话恢复后按服务重新读取并安装 watches。

发现层为每次完成的快照分配本地序号，与后端 revision 分开；客户端按服务串行执行序号比较和 Driver 更新，创建或释放 Driver 时不占用全局应用状态表锁；只有可用快照（`Available` 或 `Empty`）推进应用序号，失败刷新不会压过尚未应用的重叠成功结果；较晚恢复执行的旧调用也不能覆盖较新的权威端点。序号记录仅在发现和应用操作重叠期间保留，最后一个调用结束后删除，取消和异常同样清理。单次业务查询最多发现三次，仍未稳定时返回错误；达到预算后也不会应用旧快照。恢复重载同一时刻只允许一个任务执行，刷新抛异常时也会释放标志，使下一次恢复信号能够重试。单个服务刷新抛异常时记录错误，继续刷新剩余服务。

为兼容现有调用方，业务查询遇到 `Empty` 仍保留 `GetSeviceProviderEndPoints fail` / `no provider` 错误文案；发现本身已经成功，只是没有 Provider。

元数据解析要求非空的 `Available` 快照。`Empty` 被视为可恢复的发现失败，Provider 短暂消失不会写入永久 Telnet 负缓存，也不会被误报为 Provider 版本过低。

## 发现重试配置

`DubboClientConf` 为两个注册中心提供以下快照重试配置：

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `ProviderDiscoveryMaxAttempts` | `3` | 完整快照尝试次数，含首次读取；设为 `1` 可关闭重试。 |
| `ProviderDiscoveryBaseDelay` | `100 ms` | 首次重试的指数退避基准。 |
| `ProviderDiscoveryMaxDelay` | `2 s` | 加入抖动之前的指数退避上限。 |
| `ProviderDiscoveryJitterRatio` | `0.2` | 对称抖动比例，合法范围 `0..1`；`0` 表示不加抖动。 |

只有 `Unavailable` 才重试。适配器抛出的未预期异常会转成 `Unavailable`，消耗同一尝试预算；释放异常仍以 `ObjectDisposedException` 传播。默认两次等待分别为 80–120 ms、160–240 ms；达到退避上限后加抖动最多可为 2.4 s。允许零等待；负等待、非正尝试次数、非有限或越界的抖动比例，会在获取注册中心连接之前被拒绝。为兼容各运行时，计入最大正抖动后的延迟须小于 `Int32.MaxValue` 毫秒。释放发现组件会取消重试退避等待；单个调用方的取消不会中止共享查询。

当较新的快照持续抢先应用时，单次业务查询最多重新发现三次，每次发现各有上述尝试预算，默认这种情况下最多尝试九次完整快照。这与 SDK 单次操作超时分开计算，一次快照还可能包含多个 SDK 读取，因此增加尝试次数会放大首查延迟。二进制 Triple 沿用包含发现阶段的整次调用期限，限制调用方等待；其他调用仍受 SDK 超时约束。发现重试不重放业务请求。

ZooKeeper 读取传入 `retryTime: 0`，避免与 `MyZookeeper` 再叠一层重试。watch 修复是独立的订阅操作：遇到不可用快照后，最多额外尝试一组带 watcher 的 Exists/children 读取，不做内部重试，读取成功时返回修复快照（包括确认的空快照），避免丢弃修复时已读到的新状态。断连或修复也失败时保留服务映射；首次刷新或修复中的权限失败会停止立即重试，但保留待恢复 watch 记录，直到 `Available` 或 `Empty` 读取成功。适配器同时订阅共享客户端的默认会话事件和节点 watcher 事件：断连、认证失败或会话过期会把所有活跃服务标记为待恢复，收到 `SyncConnected` 后重新读取待恢复服务。跨越会话变化的旧读取不能清除新恢复标记。注册中心恢复回调异步排队，避免在共享查询工厂内部同步重入。连接观察者与 SDK 节点 watcher 都通过弱引用持有适配器，避免共享连接阻止客户端终结回收；释放适配器只移除自己的监听；ZooKeeper 持续不可达时无法保证装上 watch，后续发现也会重新安装。

`ProviderRegistrySnapshot.Revision` 是可选后端信息，与应用顺序使用的本地序号独立。当前 ZooKeeper/Nacos 适配器不填它：ZooKeeper 的窄接口不返回与 children 列表原子对应的 revision，此处 Naming 也没有等价版本。后端有可靠版本时可以提供，不影响现有顺序保护。

## 订阅与连接生命周期

服务既无在途发现/应用操作，也无缓存 Driver 或元数据时，释放 ZooKeeper 路由与待恢复 watch 记录；发现/应用结束和 Driver 淘汰都会触发清理。取消一个调用不会移除其他调用或尚未结束的共享读取仍需使用的订阅。元数据查询启动时在清理保护锁内逐次登记活跃查询，防止依据旧检查执行的清理删除刚取得的元数据订阅；共享查询的启动和等待均在锁外执行。SDK 的一次性 watch 仍可能稍后投递事件，已释放的路由会忽略该事件，后续查询会重新注册。

Nacos Naming 订阅由 `NacosProviderRegistry` 持有；适配器释放时只移除自身订阅。发现组件释放后，在途读取即使完成也不会发布端点。元数据 Manager 的 Nacos Config 订阅独立管理。ZooKeeper 的共享 watch adapter 路由服务目录事件；释放时停止投递变化通知，连接状态事件仍转交原连接 watcher。

`MultiMyZookeeperStorage` 和 `MultiMyNacosStorage` 按地址复用底层连接并维护引用计数；元数据中心地址相同时也可复用注册连接。客户端关闭时释放自己持有的连接引用，不关闭其他客户端仍在使用的共享连接。

## 源码入口

| 文件 | 职责 |
| --- | --- |
| [`DubboClient.cs`](../../../Clients/DubboClient.cs) | 协调业务调用与元数据查询的发现、结果交接、变化后的 Driver/元数据刷新及生命周期。 |
| [`ProviderDiscovery.cs`](../../../Registry/ProviderDiscovery.cs) | 后端无关快照协调、在途查询复用和变化后刷新交接。 |
| [`ProviderRegistryAdapter.cs`](../../../Registry/ProviderRegistryAdapter.cs) | ZooKeeper/Nacos Provider 查询、规范化快照、变化失效通知和订阅生命周期。 |
| [`DubboClientZookeeperWatcher.cs`](../../../Clients/DubboClientZookeeperWatcher.cs) | ZooKeeper 连接断线、恢复和会话过期的连接状态处理。 |
| [`MyZookeeper.cs`](../../../Registry/MyZookeeper.cs) / [`MyNacos.cs`](../../../Registry/MyNacos.cs) | 注册中心 SDK 查询、连接重试及 Nacos Naming 通知。 |
| [`MultiMyZookeeperStorage.cs`](../../../Registry/MultiMyZookeeperStorage.cs) / [`MultiMyNacosStorage.cs`](../../../Registry/MultiMyNacosStorage.cs) | 按地址复用连接并管理引用计数。 |
