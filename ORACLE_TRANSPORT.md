# 家庭链路上的连接恢复

基于上游 [Meow v0.33.3](https://github.com/meow-rs/meow-rs/tree/v0.33.3)。本仓库的设备包使用原生 Rust Tsubasa，保留 AnyTLS 和 Hysteria 2。

## 设备包

主分支的设备构建可以在 Actions 中手动触发，相关源码更新时也会执行。选择匹配 CPU 和操作系统的压缩包，用随附的 SHA256SUMS 校验，解压后运行 `./meow -v` 核对提交号。Windows 使用 `.\meow.exe`。

| 设备 | 包名结尾 | 可用传输 |
|---|---|---|
| ARM64 Linux 路由器 | `aarch64-unknown-linux-musl` | Tsubasa FakeTCP、Tsubasa UDP、HY2、AnyTLS |
| x86_64 Linux NAS 或 PC | `x86_64-unknown-linux-musl` | 同上 |
| Apple Silicon 或 Intel Mac | `aarch64-apple-darwin` 或 `x86_64-apple-darwin` | Tsubasa UDP、HY2、AnyTLS |
| Windows x64 | `x86_64-pc-windows-msvc` | Tsubasa UDP、HY2、AnyTLS |

用 `./meow -t -d . -f tsubasa-loopback.yaml` 离线验证配置解析。示例仅连接本机测试端口，运行时请使用自己的私有配置。用 `./meow -d . -f config.yaml` 启动客户端。Windows 使用 TUN 时保留同目录的 wintun.dll。

## Tsubasa

新版保持 `type: tsubasa`，默认在双方启用 FEC 和选择确认时协商 R1。决策日志中的 `packet_fec=true` 表示已经启用整包修复。旧节点沿用原配置。要恢复原分组方式，在双方的新程序上设置 `packet-fec: false`。安装包中 `examples/` 提供仅监听本机的旧客户端入口示例，使用前替换占位值和证书。

两端的承载必须一致。使用 Linux FakeTCP 节点时选择 `carrier: faketcp` 和 IPv4，进程需要原始套接字权限，默认规则管理还需网络管理权限及 iptables。只有 PPPoE 需要时才按实际网卡设置 `receive-interface`。macOS 和 Windows 直接连服务器时，使用 HY2 或 AnyTLS，或配合专门的 Tsubasa UDP 服务端。走家庭透明代理时由网关负责 FakeTCP。

普通会话可用 `handshake-paths: 2` 让两次握手择优，只在胜出的会话发送业务。设置 `adaptive-rate: true`，并按实际发送方向配置 `max-rate`（bit/s）。`probe-interval: 600` 允许空闲时每十分钟探测，游戏会话建议设为 0。小数据报可以设置 `udp-copies: 4` 和 `udp-copy-max: 512`，四份都计入预算。

要跨进程重启保留学习记录，为每个客户端进程指定独立、可写的私有绝对路径 `TSUBASA_RATE_DIR`，原子更新的 `rates-v1.json` 会保存在该目录下。默认只在内存中学习。完整参数见源码中的 `crates/shoes-tsubasa/README.md` 或安装包中的 `TSUBASA.md`。

## AnyTLS

在需要优化的 AnyTLS 出站节点里设置 `handshake-race-delay-ms`。省略、设为 0 或 null 时关闭。单位为毫秒，允许 0 到 5000 的整数，最大值对应 Meow 的 5 秒拨号时限。

家庭到 Oracle 的正常往返时间约 165 至 245 ms，TCP 和 TLS 1.3 握手通常需要两个往返。建议先用 500 ms，让正常握手有时间完成。只有直连代理服务器的新连接在此时间后仍未完成 TLS 握手，才允许另建一条连接。每个进程最多额外占用两条并发连接，避免同一页面的大量资源同时触发重试。

两次拨号使用相同的校验策略。任一完整 TLS 握手成功后，另一条连接释放。AnyTLS 认证、目标地址和业务数据都只发送一次。已有连接池、链式拨号和已建立的流不参与竞争。关闭这个选项即可恢复原有拨号策略。

### 按连接质量复用

在支持 AnyTLS v2 的节点上，可以设置 `pool-open-limit-ms`。省略、设为 0 或 null 时关闭，关闭复用时也不采样。非零取值上限为 3000 毫秒，与复用连接已有的 SYN 超时一致。家庭线路的初始试验值为 600 毫秒，约为平常往返时间上沿的 2.5 倍，给短时排队和服务端拨号留出余量。

使用现有 SYN 到同一流首次成功 SYNACK 的时间，计时从开流入队前开始。它包含本地排队和部分服务端至目标的连接耗时，不能直接当成线路 RTT。业务不等待确认，不新增控制帧、定时任务、套接字或数据包处理。常规心跳、重复确认和上次租用的迟到回包均不影响当前记录。旧版对端未确认时不扣分。

在流正常结束归还连接时，达到阈值或 v2 对端在阈值内没有发来确认，记为一次慢样本。早于阈值结束且没有收到确认的流不计分。第一次慢样本让连接排在正常连接之后。已有健康备用时连续两次慢就淘汰，缺少备用时等到连续三次，以降低重新建立 TCP 和 TLS 的代价。正常样本会清零计数。同一档内按归还时间从新到旧复用，空闲清理也优先保留健康连接。不会主动中断正在传输的流或重放请求。

## Hysteria 2

启用 Salamander 时，发送端用 1452 字节 UDP 载荷预算减去已有的 8 字节封装开销。QUIC 的上限为 1444 字节，外层加上 IPv4 和 UDP 头后为 1480 字节，适配家中 PPPoE。保留路径 MTU 探测。前置代理提供更小的上限时先收窄预算，再扣封装开销。若剩余空间不足 1200 字节，无法容纳 QUIC Initial，直接返回配置错误。
