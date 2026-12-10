# PTY Session Handoff Validator

终端服务滚动升级时，把一条活的 PTY 会话从旧控制进程交给新控制进程。项目使用 Python 标准库实现一套可运行的交接协议和验收器：真实创建 Linux PTY、派生 Guest、通过 `SCM_RIGHTS` 传递主端描述符，并校验字节序列、窗口尺寸、前台进程组、信号连续性、延迟、吞吐和内存上限。

## 核心结论

- 每条会话同一时刻只有一个活动控制世代；旧进程完成提交后关闭自己的主端引用，后续输入、resize 和控制命令被世代围栏拒绝。
- 输出使用全局单调字节偏移；已从主端读取但未确认的分块随快照转移，新进程只重放未确认区间，客户端按偏移去重并连续拼装。
- 仍在内核 PTY 队列中的输出字节不进入用户态重放缓冲区，由新主端直接读取，因此不会重复或缺失。
- 输入维护 `accepted_offset`、`written_offset` 和待写 `bytearray`；部分写按已写字节推进，交接时只恢复未写尾部，避免向 PTY 重复注入按键。
- 窗口、会话 ID、前台进程组和信号路由由同一个 PTY 内核对象保留；交接不主动发送 `SIGHUP`/`SIGTERM`，也不重复设置相同窗口。
- 所有用户态缓冲都有字节数和对象数上限；背压通过暂停读取主端传导到内核 PTY 队列和 Guest。
- 实测交接通常为毫秒级；严格验收包含独立两进程实验室和前台子进程组信号场景。

## 目录

```text
pty_handoff_validator/
  sequence.py       # 单调偏移、有界分块队列、客户端去重重组、输入账本
  state.py          # WindowSize、TerminalState、有界控制事件环
  limits.py         # 字节/分块/事件/SLO 预算
  framing.py        # 长度前缀 JSON 帧和 SCM_RIGHTS FD 收发
  pty_core.py       # PTY 打开、ioctl、控制终端派生、进程清理
  session.py        # TerminalSession 状态机、中继线程、冻结/快照/恢复
  handoff.py        # socketpair 交接和跨进程 Unix 套接字交接协议
  guest.py          # 确定性 stream/echo/control/foreground-job Guest
  lab_worker.py     # 独立旧/新 Worker 进程
  process_lab.py    # 两进程真实 PTY 端到端实验室
  benchmark.py      # 序列、交接、输入延迟和 PTY 吞吐基准
  scenarios.py      # 端到端验收场景
  acceptance.py     # 汇总检查并写 JSON 报告
  cli.py            # acceptance / lab / benchmark 命令
tests/              # unittest 测试，无第三方依赖
run_checks.sh       # 编译、全部测试、严格验收
```

## 交接顺序

1. 旧 Worker 持有 PTY 主端、中继线程、输出队列、输入账本和终端状态。
2. 编排器让新 Worker 监听独立 Unix 控制套接字，并用一次性 token 认证。
3. 旧 Worker 将状态切到 `freeze`，停止中继轮询并 join 中继线程；此时仍可让内核保留已产生的字节。
4. 旧 Worker 查询内核当前窗口和前台组，导出最终快照：
   - `output_next_offset` 与未确认输出分块；
   - `input_accepted_offset/written_offset` 与未写输入尾部；
   - PTY 名称、Guest PID、会话 PID、前台 PGID、窗口和控制事件。
5. 旧 Worker 在同一控制帧中通过 `SCM_RIGHTS` 发送主端 FD。
6. 新 Worker 收到 FD 后验证它是终端、恢复队列和账本、查询内核状态，返回 `handoff-ready`。
7. 旧 Worker 收到 ready 后才关闭自己的主端 FD并标记 `handed_off`。由于新 FD 仍打开同一个 PTY 主端，不会触发主端关闭导致的 SIGHUP。
8. 新 Worker 先按原偏移重放未确认输出（客户端去重），恢复待写输入，再启动中继线程，进入唯一 `active` 世代。

`handoff_in_process()` 使用 `socketpair` 执行相同的 FD 传递和提交顺序，便于确定性并发测试；`process_lab.py` 则启动两个独立 Python Worker 进程完成完整跨进程路径。

## 字节与确认语义

输出方向的偏移以“从 PTY 主端读取的总字节数”为准，而不是以客户端接收为准：

- 已被客户端连续 ACK 的分块从 `ChunkQueue` 删除，不需要重放。
- 未 ACK 分块进入快照并由新进程重放；同一 `start` 的帧在 `ByteReassembler` 中只贡献一次连续字节。
- 旧进程冻结后尚未从主端读取的字节留在内核队列，新进程从同一 PTY 读取，序号自然接续。

输入方向的偏移以客户端提交的累计字节为准：

- `InputLedger.accept()` 只接受连续区间；重复区间按已接受数据裁剪或忽略。
- `InputLedger.pump()` 处理非阻塞 `write()` 和 `EAGAIN`，按实际写入推进 `written_offset`。
- 快照中的 `pending_b64` 只包含尚未写入 PTY 的尾部；新进程不会重写已进入内核输入队列的字节。

因此协议允许至少一次重传，但客户端最终看到的是按偏移连续的完整字节序列。

## 窗口、进程组和信号

- `TIOCSWINSZ` 直接作用于共享 PTY；内核向当前前台进程组发送 `SIGWINCH`，不经过旧或新 Worker 转发。
- 交接快照记录 `rows/cols/xpixels/ypixels` 和 `TIOCGPGRP`；新进程只在查询到的内核状态不一致时重新设置，避免相同尺寸重复触发信号。
- Guest 的前台任务可以是独立子进程组。验收场景 `run_foreground_job_handoff_scenario()` 让子进程安装 `SIGWINCH/SIGINT/SIGHUP` 处理器，在切换前后分别 resize 和发送 `Ctrl-C`，断言同一子 PGID 收到全部事件且没有 `SIGHUP`。
- 旧进程在交接后不再调用 `resize()`、`submit_input()` 或任何 PTY 控制接口；这些调用抛出 `LeaseFencedError`。

## 内存上限

默认预算可通过 `Limits` 调整：

| 状态 | 默认上限 |
| --- | ---: |
| 未确认输出载荷 | 4 MiB |
| 输出分块数 | 4096 |
| 待写输入载荷 | 1 MiB |
| 输入分块/提交次数 | 1024 |
| 控制事件环 | 256 |
| 控制帧 | 8 MiB |
| 交接 deadline | 2.0 s |
| 交互写入等待 | 20 ms |

输出队列接近上限时，中继暂停读取主端；PTY 内核队列填满后反压 Guest。控制事件使用 `deque(maxlen=...)`，重组间隙也有字节上限。报告中的 `memory` 字段给出实际载荷、分块数和估算跟踪字节。

## 运行

```bash
./run_checks.sh
```

该命令执行：

```bash
python3 -m compileall -q pty_handoff_validator tests
python3 -m unittest discover -s tests -v
python3 -m pty_handoff_validator acceptance --strict \
  --output artifacts/pty-handoff-report.json
```

单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 -m pty_handoff_validator acceptance --quick
python3 -m pty_handoff_validator lab --output artifacts/process-lab-report.json
python3 -m pty_handoff_validator benchmark --output artifacts/pty-handoff-benchmark.json
```

最近一次严格报告写入 `artifacts/pty-handoff-report.json`；其中每个检查包含 `ok`、错误和详细指标。当前环境为 Linux/WSL2 + Python 3.14，仅使用标准库和本机 PTY，不依赖第三方包。

## 验收覆盖

- 500 条确定性输出记录在交接后逐字节相等，重放字节被去重。
- 逐帧 ACK 场景中，冻结时未确认队列为 0，新进程不重放已确认输出，19,200 字节仍完整一致。
- Echo Guest 的前后两批输入经旧/新进程写入并原样回显，最终字节序列相等。
- Cooked 模式下 Guest 自身作为前台组，切换前后收到 5 次 `SIGWINCH` 和 2 次 `SIGINT`，无 `SIGHUP`。
- 派生前台子进程组在切换后保持同一 PGID，并收到切换前后的窗口和中断信号。
- 两个独立 Worker 进程通过 Unix socket 和 `SCM_RIGHTS` 交接同一 `/dev/pts/N`、同一 Guest PID/PGID，900 条记录精确一致。
- 队列、输入账本、重组间隙和控制事件环的硬上限均被强制执行。
- 基准测量交接 P99、输入提交 P99 和真实 PTY 吞吐；严格门槛为交接不超过 2 秒、输入 P99 不超过 20ms、吞吐不低于 20 MiB/s。

## 生产集成要点

将 `TerminalSession` 的 `publisher` 替换为实际客户端/WebSocket 帧发送器，并将客户端 ACK 接入 `ack_output()`；把 `submit_input()` 接到终端输入消息；把控制面 resize 路由到当前 `active` 世代。滚动升级编排器应先启动新 Worker 并取得交接地址/token，再调用旧 Worker 的 `perform_source_handoff()`；旧进程收到提交结果后停止服务并退出，新进程成为唯一控制者。网络传输仍应保留帧序号、ACK 和重传，因为 FD 交接只保证内核 PTY 所有权，不替代客户端字节确认协议。
