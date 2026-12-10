# 稀疏文件树归档

SEA v1 用一个小端二进制卷交接本地目录树。归档记录普通文件的逻辑长度和实际数据段，提取时通过截断和定位写入恢复空洞，卷内硬链接共享同一个设备号和 inode。文件权限、属主和时间戳由提取环境决定。

```sh
python3 -B -m sparse_extent_archive pack --manifest manifest.json --payload payload.bin --output handoff.sea
python3 -B -m sparse_extent_archive verify handoff.sea
python3 -B -m sparse_extent_archive extract handoff.sea --output restored
```

清单是 UTF-8 JSON 数组，条目按完整路径的 UTF-8 字节严格递增，父目录先声明。以下例子的载荷正好是 5 字节，前 3 字节写在偏移 8，后 2 字节写在偏移 1048576。

```json
[
  {"type":"dir","path":"data"},
  {"type":"file","path":"data/item","size":33554432,"extents":[[8,3],[1048576,2]]},
  {"type":"link","path":"data/shared","target":"data/item"}
]
```

`--payload -` 和 `verify -`、`extract -` 从标准输入分块读取，确认 EOF 后才成功。成功时 stdout 为 JSON 卷计数及摘要。失败时 stderr 给出类别，有解析位置时附上检测错误时的字节位置，退出状态非零。

## API 与上限

`encode(manifest, source, writer)` 接受二进制文件对象，输出可分块写入。调用者负责丢弃失败时的部分输出。相邻输出字节在内存中合并后再交给写入器：单次写请求不超过当前 `window`（默认 64 KiB，收紧窗口时随之变小），为合并而额外保留的待写字节始终少于两个窗口（默认即少于 128 KiB），且只有这一份内存副本，不在私有磁盘上新增暂存文件；写入器返回正数短写时自动续写剩余字节。`verify(source)` 读取有界块并返回全卷摘要。`Decoder.feed(block)` 可接受任意切块，`finish()` 确认 EOF。成功或失败后调用 `reset()` 开始新会话，主动放弃时调用 `abort()`。自定义 `sink_factory` 须每轮创建独立暂存对象，并在 `abort()` 撤销暂存。`verified_file()` 表示当前文件通过逐记录校验，结果暂定，调用方在 `finish()` 成功后才能使用全卷结果。`pack` 和 `extract` 负责文件系统事务。

提取端同样在内存中合并写入：仅当相邻数据段首尾相接时才合并到同一缓冲，遇逻辑洞（哪怕只隔一个字节）必定先冲刷再定位，因此不会向未声明为数据的范围写入任何字节，显式存放的零仍按数据处理。恢复文件的单次写请求不超过 `window`，保留的待写数据同样少于两个窗口。

| `Limits` 字段 | 默认值 |
| --- | --- |
| `entries` / `extents` | 4096 条目 / 16384 段 |
| `path_bytes` / `depth` | 1024 UTF-8 字节 / 16 层 |
| `file_size` / `logical` | 单文件 1 GiB / 全卷唯一文件合计 4 GiB |
| `payload` / `archive` | 64 MiB 实际载荷 / 80 MiB 归档 |
| `manifest` / `nesting` | 4 MiB JSON / 8 层容器 |
| `window` / `metadata` | 64 KiB 载荷窗口 / 8 MiB 元数据预算 |
| `seconds` | 单卷 60 秒 |

API 通过 `Limits` 收紧限制，CLI 对应 `--max-字段名`，例如 `--max-file-size 1048576`。元数据预算约束结构计数及路径成本，Python 运行时的实际内存由峰值 RSS 另行实测。API 接受基于 `time.monotonic()` 的绝对期限，在读写和解析边界检查。调用方提供的阻塞操作须由其进程监督器限制，CLI 自带观察进程监督包含 EOF 在内的阻塞 I/O。

## 原子发布和重试

使用支持本地 `flock`、原子重命名、常规文件与目录 `fsync`、稀疏文件及硬链接的 POSIX 文件系统。调用方控制目标父目录，避免其他程序不经协调地改变父目录及其内容。归档器以父目录为锁粒度，忙时立即返回 `busy`。`.sea-v1-` 前缀留给本组件使用，目标同名的未发布私有暂存只能在持锁时回收。提取时所有归档路径写入新建的私有树，独占创建检测目标文件系统折叠后的名称冲突。

归档临时件完成正式校验和文件同步后替换已有普通归档文件。提取同步文件及目录后一次重命名发布，目标路径必须缺席，已有空目录或符号链接同样拒绝。重命名后还会同步目标父目录。重命名前的强杀保持旧归档或目标缺席，重跑可恢复。重命名后父目录同步失败时返回 `commit_uncertain`，请用正式校验或检查发布树确认状态。中断测试在进程层验证发布前 SIGKILL，断电持久性依赖本地文件系统及存储设备的同步语义。

## 离线验证

```sh
python3 -B -m unittest discover -s tests
python3 -B tools/verify_baseline.py --report-dir /tmp/sea-evidence
```

基线编译、运行全套测试，并以两个进程执行固定种子的密集和长洞工作负载。每轮每进程处理八个卷，包含打包、验证、提取及同步，一轮预热后测量三轮。控制器在计时外独立核对归档、提取树和 inode。偶数编号样本使用四段首尾相接的密集布局（起点 5、16,389、32,773、49,157，每段 16 KiB），奇数编号样本保持 32 MiB 长洞布局。报告包含完整子进程日志及实际平台，最后一行为 `systems-baseline-v1` JSON。

报告还以同一套计数插桩在同一进程内对照 `tests/frozen` 中的冻结版与当前实现：计数发生在被测操作实际调用的边界（归档写入器、各恢复文件句柄），夹具本身不合并请求。默认窗口且写入端接受完整请求时，冻结版每卷打包约 200 次以上写、每个恢复文件逐段写；当前实现单卷打包不超过 33 次写请求，密集卷全部恢复文件合计不超过 32 次、长洞卷不超过 64 次，单次请求不超过 64 KiB。指定报告目录时额外保存报告和摘要。Linux 作者运行和 Mac 目标回执分别记录。格式细节见 [FORMAT.md](FORMAT.md)。
