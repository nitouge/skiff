/**
 * 自研的LSM-tree（log-structured merge tree）{@link io.github.nitouge.skiff.storage.StorageEngine}：WAL、基于跳表的MemTable、
 * SSTable、全量compaction、bloom filter、MANIFEST（记录存活SSTable）、range tombstone。完全不依赖RocksDB。
 *
 * <p><b>所有类平铺在本包、不再细分子包</b>：本包是一道<b>封装边界</b>。对外入口只有
 * {@link io.github.nitouge.skiff.storage.lsm.LsmStorageEngine} 与 {@link io.github.nitouge.skiff.storage.lsm.LsmStorageEngineFactory}
 * 两个public类；其余（MemTable、SsTableReader/Writer、Wal、Manifest、各InternalIterator等）
 * 为 <b>package-private</b>，靠"同包可见"互相协作、对外一律隐藏。若把它们拆进子包，这些跨包协作的成员将被迫
 * 改成 {@code public}、把内部实现暴露出去，<b>反而削弱封装</b>。
 *
 * <p>真正的"接口/实现/场景"解耦在<b>模块层</b>完成、而非包层：接口是 {@code skiff-storage-api} 的
 * {@link io.github.nitouge.skiff.storage.StorageEngine} SPI，实现是本模块与 {@code skiff-storage-rocksdb}，两者跑同一套
 * 引擎无关契约、配置翻转即可切换（Raft代码零改动）。包内确需多态之处（迭代器）已用 {@code InternalIterator} 接口承载。
 */
package io.github.nitouge.skiff.storage.lsm;
