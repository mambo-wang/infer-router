# vLLM + LMCache + 自建 Router 实现三级前缀缓存感知路由

一个 745-token 的请求第二次抵达推理集群。问的还是同一个问题。第一次来的时候，它被路由到了一个对它一无所知的副本——GPU 从零算完整个 prefill，TTFT 1.6 秒。这一次，router 在它出发前就知道了：这段前缀的 KV cache，在副本 a 的 GPU 显存里、在 a 的 DRAM 里、在 a 的 SSD 里，各存着一份。它被送去了 a，0.26 秒拿到第一个 token。

这篇文章记录我们把这件事做通的全过程：三级缓存各自怎么存前缀、router 怎么知道「谁有什么」、以及每一级命中到底省了多少时间。所有数字来自一次真实的两副本部署，不是推演。

> 版本锚点：LMCache v0.5.7（server/coordinator 镜像 `lmcache-phoenix:v0.5.7-phx1-nixl`），vLLM 0.31.0。硬件：两台 Tesla T4 16GB，Qwen2.5-3B-Instruct，fp16。

## 1. 三级缓存，三种脾气

先看 router 要打交道的三层存储。它们都在 LMCache 的体系里，但性格完全不同。

**L0 是 GPU 显存里的 prefix cache**。vLLM 引擎自己管理：请求的 KV 按 16-token 的 block 切分，block 的 hash 链式相接，下一个请求来了先查这棵 hash 树，命中就跳过对应 block 的 prefill 计算。它最快——数据就在计算单元旁边——但容量最小（T4 16GB，模型占掉 7GB 后所剩无几），且生命周期完全由 vLLM scheduler 摆布，说驱逐就驱逐。

**L1 是主机 DRAM**。LMCache server 进程分配的 8GB pinned memory，按 256-token 的 chunk 组织，LRU 驱逐。它比 GPU 慢（要走 PCIe），但容量大、跨请求持久——GPU 里的 cache 随调度波动，DRAM 里的不会。

**L2 是 SSD 文件**。`fs_native` adapter 直接把 chunk 写进本地文件系统，60GB 上限，同样 LRU。最慢，但断电不丢——这个特性是第 4 节实验的前提。

| 层级 | 介质 | 容量（本次部署） | 组织粒度 | 谁管理 |
|---|---|---|---|---|
| L0 | GPU HBM | ~9GB（模型余量） | 16-token block | vLLM scheduler |
| L1 | pinned DRAM | 8GB | 256-token chunk | LMCache server |
| L2 | SSD 文件 | 60GB | 256-token chunk | LMCache server |

记住这张表的关键是最后一列：**三层分属两个管理者**。L0 归 vLLM，L1/L2 归 LMCache。这个分裂决定了后面所有架构选择——router 想感知全部三层，就得同时对接两套体系的数据源。

## 2. router 的难题：缓存是副本本地的

两副本部署里，每个副本有自己的 L0、自己节点的 L1/L2。请求带着重复前缀来时，理想情况是送到「缓存最全」的那个副本；送错了，要么对端重算，要么跨节点搬 KV——都浪费。

但「谁有什么缓存」这个信息，天然是分散的：vLLM 的 prefix cache 状态在引擎进程内存里，LMCache 的 chunk 位置在各节点 server 里。router 要做感知路由，第一步是把这些分散的状态汇聚到自己面前。

我们的答案是两条数据源，分别对接两个体系：

![三级前缀缓存感知路由架构](article-par-arch.png)

图 1｜两条数据源：vLLM 的 KVEvent 流提供 L0，LMCache coordinator 的 key directory 提供 L1/L2，router 汇聚后本地计分。

**L1/L2 的数据源是 coordinator 的 key directory**。每个 LMCache server 启动时带 `--coordinator-event-reporting`，之后每次 chunk 存取都向 coordinator 上报事件；coordinator 维护一张 `chunk_hash → [(instance_id, tier)]` 的全局表。router 拿到请求后，把 prompt tokenize 成 token 序列，调 `POST /directory/lookup`，coordinator 用 blake3 前缀链哈希算出每个 256-token chunk 的 key，返回各 chunk 在哪些实例的哪一层。

**L0 的数据源是 vLLM 的 KVEvent 流**。vLLM 0.31 支持 `--kv-events-config`，引擎把 block 级缓存事件（`BlockStored`/`BlockRemoved`/`AllBlocksCleared`）通过 ZMQ PUB 广播出来。router 订阅两个副本的事件流，在本地维护一棵 block 前缀 trie。

两条源汇到 router，路由决策变成一道本地算术题：

```
score(replica) = L0_blocks × 4 + L1_chunks × 2 + L2_chunks × 1
```

权重反映访问速度：L0 直读免 prefill 最快，L1 走 PCIe 次之，L2 走 SATA 再次。全 miss 时 round-robin 兜底。

## 3. 环境搭建：前缀感知相关的开关

整套栈跑在 K8s 的 `par-test` namespace 里，六个 pod。下面只展开与前缀感知直接相关的配置，完整的 manifest 见附录。

**coordinator**——directory 的家：

```bash
lmcache coordinator --host 0.0.0.0 --port 41100
```

它本身零配置，复杂度都在 server 侧。

**LMCache server**（两个节点各一个）——前缀感知的三个关键开关：

```bash
lmcache server \
  --host 0.0.0.0 --port 41101 \
  --l1-size-gb 8.0 \
  --eviction-policy LRU \
  --chunk-size 256 \
  --coordinator-url http://172.53.200.66:41100 \
  --coordinator-event-reporting \
  --instance-id par-server-a \
  --l2-adapter '{"type":"fs_native","base_path":"/var/lib/gpustack/cache/par-test/l2","max_capacity_gb":60,"eviction":{"eviction_policy":"LRU"}}'
```

`--coordinator-event-reporting` 是整条 L1/L2 感知链路的总开关，**默认关闭**。我们接手集群时上面已有一套 LMCache fleet，directory 却一直是空的，排查半天发现就是这个 flag 没开——server 不上报，coordinator 的 directory 就只是个空壳。

`--instance-id` 显式固定实例 ID。默认值是随机 UUID，server 重启就变；而 directory 里的 placement 绑定 instance_id，ID 一变，重启前写入的 L2 placement 就再也匹配不上。固定 ID 是「L2 感知跨重启存活」的前提。

`--chunk-size 256` 决定 L1/L2 的 chunk 粒度，router 查询 directory 时必须用同样的参数参与 hash 计算，否则 key 对不上。

**vLLM 副本**（两个节点各一个）——L0 感知 + KV 通道：

```bash
vllm serve /home/linseer/offline/model/Qwen2.5-3B-Instruct \
  --max-model-len 8192 \
  --served-model-name qwen2.5-3b \
  --kv-transfer-config '{"kv_connector":"LMCacheMPConnector","kv_role":"kv_both","kv_connector_extra_config":{"lmcache.mp.host":"tcp://172.53.200.66","lmcache.mp.port":41101,"lmcache.mp.mp_transfer_mode":"auto"}}' \
  --kv-events-config '{"enable_kv_cache_events":true,"publisher":"zmq","endpoint":"tcp://*:41115"}'
```

`--kv-transfer-config` 把 vLLM 接到本节点的 LMCache server：`kv_role: kv_both` 表示既存又取，`mp_transfer_mode: auto` 让传输层自选（同节点走 CUDA IPC，跨节点走网络）。

`--kv-events-config` 是 L0 感知的开关，这里埋着本次调试最大的坑：**endpoint 必须写 `tcp://*:41115`，不能写 `tcp://172.53.200.66:41115`**。vLLM 的 ZmqEventPublisher 判断 bind 还是 connect 的逻辑是看 endpoint 里有没有 `*` 或 `::`——写具体 IP 时它去 connect 这个地址，connect 一个没人监听的端口不报错，事件就这么静默消失了。我们盯着「publisher 线程已启动」的日志查了两个小时，最后在 `/proc/net/tcp` 里确认 41115 根本没监听才定位到。

**router**——纯 Python，约 300 行，跑在 vllm 镜像里（复用它的 transformers/zmq/msgspec）。核心流程：收到请求 → tokenizer 过 chat template 得到 token 序列 → 并行查 L0 trie（本地）与 directory lookup（HTTP）→ 加权计分 → 转发到胜者。

还有一个容易忽略的细节：**tokenize 必须过 chat template**。router 最初直接 tokenize 裸 prompt，directory lookup 全部 miss——因为 vLLM 服务端实际处理的是 chat template 包装后的完整序列（`<|im_start|>system...<|im_end|>\n<|im_start|>user...`），hash 链从第一个 token 就分叉了。两边 tokenization 差一个 token，整条链全对不上。

## 4. 验证 L1/L2 感知：把 L1 关掉，看路由还认不认

三级里 L1/L2 的感知先做、先验证。方法是用「L1 易失、L2 持久」的特性制造一个天然实验：

第一步，向副本 a 直接发一个 745-token 的长 prompt。请求完成后，directory 里出现 3 个 chunk 的 placement，L1 和 L2 各一份——server 存 chunk 时先写 L1 再异步落 L2，两层的记录都在。

第二步，重启 server-a。DRAM 断电即空，SSD 文件还在。重启后查 directory：L1 placement 消失（coordinator 的 fence 机制在实例重连时清掉旧 L1 记录），**L2 placement 原样保留**。这正是我们要的状态：这段前缀现在「只在 L2」。

第三步，通过 router 重发同一 prompt。router 的 lookup 返回 `{a: {l1: 0, l2: 3}, b: {l1: 0, l2: 0}}`，计分 a=3、b=0，路由到 a。请求到达后，a 的 connector 从 L2 读回 KV 回填 L1，TTFT 0.503 秒——对比 cold 的 1.624 秒，3.2 倍加速。

第四步，再发一次。这次 L1 已被回填，`{a: {l1: 3, l2: 3}}`，TTFT 降到 0.262 秒，6.2 倍。

![TTFT 对比](article-par-ttft.png)

图 2｜同一 745-token prompt 的 TTFT：cold 全量 prefill，L2/L1 命中逐级加速。L0 数字来自共享前缀场景的另一次测量。

这组数字里有个值得停留的细节：L2 命中（0.503s）明显慢于 L1 命中（0.262s），差距不只是 SSD 读速——L2 命中后还要把数据从 SSD 搬进 DRAM 再走 PCIe 上 GPU，多一跳；而 L1 命中直接 DRAM → GPU。层级间的搬运成本，体现在 TTFT 里。

## 5. 验证 L0 感知：让 GPU 自己开口

L1/L2 的感知靠 coordinator，L0 的感知得另想办法——v0.5.7 的 directory 只记录 LMCache 管理的层，vLLM 的 GPU prefix cache 对它不可见。

选择 vLLM 的 KVEvent 流而不是别的方案，是被环境逼出来的务实决策。生产级 vllm-router 的 cache-aware 路由消费的是 Redis pubsub，但 vLLM 0.31 的 KVEventsConfig 只支持 zmq publisher——总线不匹配；给 vllm-router 补 zmq subscriber 意味着改它的源码、重建镜像，而集群是离线的。反过来，在 router 里加一个 ZMQ SUB 线程，复用 vllm 镜像里现成的 zmq/msgspec 库，一天就能做完。

实现上有三个关键点。

**解码要用 typed decode**。vLLM 的 publisher 用 msgspec 的 array_like 模式编码，struct 序列化成数组而非字典——router 最初用普通 dict decode，收到的是一串数字，什么都解析不出来。正确姿势是 `msgspec.msgpack.Decoder(KVEventBatch)`，直接用 vLLM 自己的类做类型化解码。

**token 匹配绕开 hash 链**。`BlockStored` 事件带 `block_hashes` 和 `parent_block_hash`，但 vLLM 的 block hash 掺了进程的 `PYTHONHASHSEED`，router 进程算不出同样的 hash。好在事件还带 `token_ids`——每个 block 自己的 16 个 token。router 按 session 缓冲 token、拼出完整前缀，插入一棵 block 前缀 trie；查询时拿请求的 token 序列沿 trie 走，数出命中的 block 数。完全绕开 hash，天然跨进程。

**驱逐是 best-effort**。`BlockRemoved` 事件只带 hash 不带 token，无法映射回 trie 里的节点。我们接受这个近似：trie 只增不减（`AllBlocksCleared` 时清空），L0 计数可能偏高。对路由来说，把一个「其实已驱逐」的 block 计成命中，代价是路由过去后从 L1 回填——仍是快路径，可接受。

验证用了一个共享前缀场景：prompt 主体是 30 遍重复的同一句话，745 tokens。第一次请求 fallback 到 b，2.2 秒；第二次同一 prompt，router 的 L0 trie 报 `b: {l0: 44, l1: 2, l2: 2}`——44 个 block 命中（745/16 ≈ 46，扣除头部独特部分），`last_mode: "l0"`，路由回 b，0.331 秒。

再用一个全独特 prompt 交叉验证：随机拼凑、无重复 block 的 745 tokens。第二次请求 L0 只报 1——恰好是 chat template 的第一个 block（所有请求共享 `<|im_start|system` 开头），L1/L2 报 3。分层计数精确到了「哪一层、命中几个」的粒度。

## 6. 这套验证证明了什么，没证明什么

**证明了的**：三级缓存的位置信息可以被独立采集（KVEvent 流 + directory lookup）并在 router 本地汇聚；分层加权计分在两副本场景下能把重复前缀请求稳定送到缓存最全的副本；L2 命中 3.2x、L1 命中 6.2x、L0 命中 4.9x 的 TTFT 加速真实存在。

**没证明的**：高并发下的收益。所有测量都是单请求串行——并发请求会引入调度排队、KV 搬运带宽争抢，加速比会变化，方向不变但数字不能外推。多副本（>2）下的计分稳定性、L0 trie 在长时间运行后的膨胀速度、router 本身的故障切换，都还是空白。

**边界条件**：L0 trie 不处理 `BlockRemoved`，长期运行会积累陈旧条目；directory lookup 是每请求一次 HTTP（p50 4.6ms，32k token 时 27ms），高 QPS 下 coordinator 会成为热点。

## 7. Kafka 事件总线：多副本 router

第 6 节的边界条件里留了一个尾巴：pull 模式下每个请求都要查一次 coordinator（p50 3.6ms，32k token 时 27ms），高 QPS 下 coordinator 会成为热点，而且它一挂 router 就退化成盲路由。coordinator 原生不支持「推给 router」——它的事件入口只有 HTTP `POST /events`（server 上报用），没有任何订阅者机制。

调研发现 LMCache 0.5.7 原生支持第二种事件通道：`--coordinator-event-transport kafka`。server 把同样的 `CacheEventsRequest` JSON（`{"batches": [...]}`，带 `instance_id`、`incarnation`、`event_type`、`tier`、每个 chunk 的 `chunk_hash_hex` 和 `token_ids`）发到 Kafka topic（默认 `lmcache-cache-events`），coordinator 从 topic 消费。这改变了拓扑的根本假设：**事件流从单播变成广播**，任何消费者都能拿到全量——这条流本身就是 router 需要的全部信息，现在 router 可以直接订阅。

```
LMCache server ──publish──▶ Kafka topic ──┬──▶ coordinator (group: lmcache-coordinator)
          (lmcache-cache-events)           ├──▶ router-1 (group: infer-router-<pod-1>)
                                            └──▶ router-2 (group: infer-router-<pod-2>)
```

关键机制是 **consumer group 隔离**：Kafka 的消费组语义保证每个组各自拿到全量消息。coordinator 用自己的组，每个 router 副本用独立组（默认 `infer-router-<POD_NAME>`），互不干扰。

![Kafka 事件总线：多副本 router](article-par-kafka.png)

图 3｜server 发布事件到 topic，coordinator 与每个 router 副本独立消费组全量消费——索引一致，决策一致。

### 7.1 离线集群的 Kafka 从哪来

测试集群无外网，没有现成 Kafka。完整路径：

1. **镜像**：Windows 本机无 docker，写纯 Python 脚本直连 Docker Hub registry API（匿名 token → manifest → 逐 blob 下载 → 组装 docker-load 格式 tar），拉下 `apache/kafka:3.9.0`（218MB），scp 上传，`docker load` 后推到内网 Harbor（`ai/kafka:3.9.0`）。
2. **Python 客户端**：Windows `pip download confluent-kafka --platform manylinux2014_x86_64 --python-version 3.12` 下载 wheel（自带 librdkafka，无系统依赖），上传后 `pip install --target` 到 hostPath 目录，pod 用 `PYTHONPATH` 挂载。server 镜像无 pip，t4-98 节点连 pip3 都没有——用 `python3 -m zipfile -e` 直接解压。
3. **Broker 部署**：KRaft 单节点（免 ZooKeeper），hostNetwork。三个坑：`KAFKA_LISTENERS` 的 CONTROLLER 条目必须写节点 IP 不能写 `0.0.0.0`（StorageTool 校验 advertised 地址不可路由直接拒绝启动）；hostPath 数据目录要 initContainer 以 root `chown 1000:1000`（容器以 appuser 运行）；无 StorageClass 时 PVC 永远 Pending，直接用 hostPath。

### 7.2 改动清单

server/coordinator/router 三方各自加参数，代码零修改（router 只是把 lookup 调用换成 Kafka consumer 线程）：

| 组件 | 改动 |
|---|---|
| server | `--coordinator-event-transport kafka --coordinator-kafka-bootstrap-servers 172.53.200.66:9092`（`--coordinator-url` 仍指真 coordinator，注册/lookup 不变） |
| coordinator | `--event-transport kafka --kafka-bootstrap-servers 172.53.200.66:9092` |
| router | consumer group 默认 `infer-router-<POD_NAME>` |

### 7.3 验证结果

双副本 router（linseer + t4-98 各一个，podAntiAffinity 强制分节点——hostNetwork 下两副本抢 41120 端口）：

**索引一致性**：两副本各自消费 topic，`batches_seen=26, entries_seen=22` 完全一致，`instances={'par-server-a': 0, 'par-server-b': 2}` 与 coordinator directory 同步。

**路由决策一致性**：同一 prompt 分别打到两个 router，两边都决策 `mode=l1, hits={l1: 2, l2: 2}`，路由到同一副本——多副本没有引入决策分歧。

**缓存命中 E2E**：cold 0.811s → warm 0.337s（L1 命中，`src=local`），路由决策全程零 RPC。

**多消费者并存**：`lmcache-coordinator`、`infer-router-<pod-1>`、`infer-router-<pod-2>` 三个消费组同时消费同一 topic，互不干扰。

### 7.4 边界与适用性

本地索引与 coordinator directory 一样是最终一致的：事件流异步，路由看到的是「最近状态」。新副本上线时靠 `auto.offset.reset=earliest` 回放 retained 历史（24h）重建索引；L0 trie 无法回放（vLLM 无 dump API），靠增量事件积累，期间路由自然偏向 L1/L2 命中的副本——加权计分天然容忍这种不完整。broker 是新的单点，生产环境做 HA（KRaft 多节点）。

## 8. 收尾三问

对照下面三个问题检查一下：

1. 为什么 L2 placement 能在 server 重启后存活，而 L1 不能？——L2 是 SSD 文件天然持久，L1 是 DRAM 断电即空；coordinator 的 fence 机制只清 L1 记录，且前提是 instance_id 固定。
2. router 感知 L0 为什么不能像 L1/L2 那样查 directory？——directory 只记 LMCache 管理的层，GPU prefix cache 归 vLLM，事件体系互不相通，只能从 KVEvent 流自己采。
3. tokenize 为什么必须过 chat template？——vLLM 服务端 hash 的是 template 包装后的完整序列，裸 prompt 的 hash 链从第一个 token 就分叉，lookup 全 miss。

第 7 节兑现了这个方向：Kafka 事件总线下 N 个 router 副本索引一致、决策一致，路由快路径零 RPC，coordinator 保留控制面角色。

---

## 附录

### A. 环境与版本

- LMCache v0.5.7（`172.53.200.66:30003/ai/lmcache-phoenix:v0.5.7-phx1-nixl`）
- vLLM 0.31.0 + LMCache adapter 0.5.7（`library/vllm-lmcache:0.31.0-cu13-lmc054-mc0314-router-lmc057v2`）
- 模型：Qwen2.5-3B-Instruct，fp16，max-model-len 8192
- 硬件：Tesla T4 16GB × 2（172.53.200.66 / 172.53.3.98），hostNetwork + hostIPC
- K8s namespace `par-test`，6 pod：coordinator + 2 server + 2 vllm + router

### B. 端口分配

| 组件 | 节点 | 端口 | 用途 |
|---|---|---|---|
| coordinator | 200.66 | 41100 | directory API |
| lmcache-server-a | 200.66 | 41101 (MQ) / 41102 (HTTP) / 41103 (P2P) | L1+L2 |
| lmcache-server-b | t4-98 | 41104 (MQ) / 41105 (HTTP) / 41106 (P2P) | L1+L2 |
| vllm-a | 200.66 | 41110 (API) / 41115 (KVEvent PUB) | 推理 |
| vllm-b | t4-98 | 41111 (API) / 41116 (KVEvent PUB) | 推理 |
| par-router | 200.66 | 41120 | 路由入口（L0 trie + L1/L2 本地索引） |
| kafka | 200.66 | 9092 / 9093 | broker（PLAINTEXT）/ controller（KRaft） |
| par-router (kafka 副本) | t4-98 | 41120 | 多副本 router 第二实例 |

### C. 部署坑速查

1. vLLM pod 必须开 `hostIPC`——CUDA IPC 句柄传递要求 vLLM 与 server 共享 /dev/shm，否则 server 端 `cudaIpcOpenMemHandle` 报 mapping failed。
2. LMCache server 需要 `privileged: true` + `runtimeClassName: nvidia`。
3. 0.5.4 adapter 与 0.5.7 server 的 IPC 序列化不兼容（`missing field 'type'`），adapter 与 server 必须同版本。
4. LMCache server 重启后 vLLM 的 ZMQ 连接不自动重连，必须重启 vLLM pod。
5. `--kv-events-config` 的 endpoint 写 `tcp://*:port` 才 bind；写具体 IP 变 connect，静默失败。
6. KVEvent 用 msgspec array_like 编码，必须 typed decode（`Decoder(KVEventBatch)`）。
7. vLLM served model 名（`qwen2.5-3b`）与模型路径是两个东西，`/tokenize` 端点用前者。
8. Kafka `KAFKA_LISTENERS` 的 CONTROLLER 必须写节点 IP（`0.0.0.0` 会被 StorageTool 判为不可路由拒绝启动）；broker 数据目录需 root `chown 1000:1000`。
9. hostNetwork router 多副本每节点只能一个（41120 端口冲突），用 podAntiAffinity 强制分节点；改 Deployment 配置后旧 ReplicaSet 的 pod 占着端口会让滚动更新死锁，删旧 RS 解锁。
10. hostNetwork pod 的 hostname 是宿主机名，区分副本要用 `POD_NAME`（fieldRef metadata.name）做 consumer group 后缀。

### D. 术语表

- **TTFT**：Time To First Token，首 token 延迟。
- **prefix cache / APC**：vLLM 的 GPU 内前缀缓存，按 block hash 链组织。
- **KVEvent**：vLLM 0.31 的缓存事件流，ZMQ PUB 广播 block 级存取。
- **key directory**：LMCache coordinator 维护的 chunk → placement 全局索引。
- **placement**：某 chunk 在某实例某层的存在记录，`(instance_id, tier, backend)`。
- **fence / incarnation**：coordinator 用实例代数识别重启，重连时清旧 L1 记录、保 L2。
- **chunk**：LMCache 的 L1/L2 存储粒度，默认 256 token。
- **block**：vLLM 的 L0 存储粒度，Qwen2.5 默认 16 token。
