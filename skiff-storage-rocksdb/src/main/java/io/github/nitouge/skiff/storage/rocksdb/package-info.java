/**
 * 基于RocksDB (rocksdbjni) 实现的 {@link io.github.nitouge.skiff.storage.StorageEngine}。
 * column family包括 {@code raft-log} / {@code raft-meta} / {@code kv-data}，checkpoint通过JNI硬链接实现。
 */
package io.github.nitouge.skiff.storage.rocksdb;
