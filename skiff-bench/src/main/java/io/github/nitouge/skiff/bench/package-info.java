/**
 * JMH基准测试 (不发布/不进入CI)：单节点Raft log append延迟、两种存储引擎（RocksDB与自研LSM）
 * 上的KV put/get延迟对比。（集群吞吐/复制基准为后续延伸，尚未实现。）
 */
package io.github.nitouge.skiff.bench;
