package io.github.nitouge.skiff.storage.rocksdb;

import io.github.nitouge.skiff.common.metrics.Metrics;
import io.github.nitouge.skiff.common.metrics.NoOpMetrics;
import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.KeyValueIterator;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.WriteBatch;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * {@link StorageEngine} 实现，基于rocksdbjni。三个column family（{@code raft-log} /
 * {@code raft-meta} / {@code kv-data}）+ default。所有写入默认 {@code sync=true}（WAL fsync），以满足
 * “ack前先持久化”的Raft持久性要求（性能层面的细化——log-IO线程批处理、按需sync）。
 *
 * <p>所有原生RocksObject（DB/Options/CF handles/WriteBatch/Iterator…）都显式关闭；{@link #open} 失败时
 * 也会释放已分配的native资源，避免泄漏。Windows注意：需要MSVC redistributable；数据目录宜短；删除/替换
 * 在用目录前先 {@link #close()}。<b>单线程使用</b>（RaftNode调度线程/测试driver线程）。
 */
public final class RocksDbStorageEngine implements StorageEngine {

    private static final Logger log = LoggerFactory.getLogger(RocksDbStorageEngine.class);

    private static final List<String> REQUIRED_CFS = List.of("raft-log", "raft-meta", "kv-data");

    static {
        RocksDB.loadLibrary();
    }

    private final Map<String, RocksColumnFamilyHandle> cfByName = new LinkedHashMap<>();
    private RocksDB db;
    private DBOptions dbOptions;
    private ColumnFamilyOptions cfOptions;
    private WriteOptions writeOptions;
    private Metrics metrics = NoOpMetrics.INSTANCE; // 存储级可观测性（经StorageEngine SPI注入）

    /** 注入指标实现。默认NoOp。经 {@link StorageEngine} SPI由装配层统一注入（无instanceof）。 */
    @Override
    public void setMetrics(Metrics m) {
        this.metrics = m == null ? NoOpMetrics.INSTANCE : m;
    }

    @Override
    public void open(StorageOptions options) {
        if (db != null) {
            throw new IllegalStateException("engine already open");
        }
        try {
            Files.createDirectories(options.dir());
        } catch (IOException e) {
            throw new StorageException("cannot create data dir " + options.dir(), e);
        }
        String path = options.dir().toString();
        try {
            this.cfOptions = new ColumnFamilyOptions();
            this.dbOptions = new DBOptions()
                    .setCreateIfMissing(options.createIfMissing())
                    .setCreateMissingColumnFamilies(true);
            this.writeOptions = new WriteOptions().setSync(true);

            // 要打开的CF集合：default ∪已存在的（重开时）∪我们需要的（缺失则由createMissing创建）。
            Set<String> names = new LinkedHashSet<>();
            names.add(new String(RocksDB.DEFAULT_COLUMN_FAMILY, StandardCharsets.UTF_8));
            for (byte[] existing : listExistingColumnFamilies(path)) {
                names.add(new String(existing, StandardCharsets.UTF_8));
            }
            names.addAll(REQUIRED_CFS);

            List<String> orderedNames = new ArrayList<>(names);
            List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
            for (String name : orderedNames) {
                descriptors.add(new ColumnFamilyDescriptor(name.getBytes(StandardCharsets.UTF_8), cfOptions));
            }
            List<org.rocksdb.ColumnFamilyHandle> handles = new ArrayList<>();
            this.db = RocksDB.open(dbOptions, path, descriptors, handles);
            for (int i = 0; i < orderedNames.size(); i++) {
                String name = orderedNames.get(i);
                cfByName.put(name, new RocksColumnFamilyHandle(name, handles.get(i)));
            }
            log.info("RocksDbStorageEngine opened at {} (cfs={})", path, cfByName.keySet());
        } catch (RocksDBException e) {
            close(); // null-safe：释放已分配的native options/handles，避免泄漏
            throw new StorageException("cannot open rocksdb at " + path, e);
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    private static List<byte[]> listExistingColumnFamilies(String path) {
        try (Options probe = new Options()) {
            return RocksDB.listColumnFamilies(probe, path);
        } catch (RocksDBException e) {
            return List.of(); // 全新DB：尚无CF
        }
    }

    // null-safe且可重入：也被open()失败路径调用来清理半构造状态，故每个native资源都判空后关闭。
    @Override
    public void close() {
        for (RocksColumnFamilyHandle h : cfByName.values()) {
            h.handle().close();
        }
        cfByName.clear();
        if (db != null) {
            db.close();
            db = null;
        }
        if (writeOptions != null) {
            writeOptions.close();
            writeOptions = null;
        }
        if (dbOptions != null) {
            dbOptions.close();
            dbOptions = null;
        }
        if (cfOptions != null) {
            cfOptions.close();
            cfOptions = null;
        }
        log.info("RocksDbStorageEngine closed");
    }

    @Override
    public void flush(boolean waitForFlush) {
        ensureOpen();
        try (FlushOptions fo = new FlushOptions().setWaitForFlush(waitForFlush)) {
            db.flush(fo, new ArrayList<>(handles()));
            metrics.counter("rocksdb.flush.total");
            log.debug("RocksDbStorageEngine flush (wait={})", waitForFlush);
        } catch (RocksDBException e) {
            throw new StorageException("flush failed", e);
        }
    }

    @Override
    public ColumnFamilyHandle defaultColumnFamily() {
        return columnFamily(new String(RocksDB.DEFAULT_COLUMN_FAMILY, StandardCharsets.UTF_8));
    }

    @Override
    public ColumnFamilyHandle createColumnFamily(String name) {
        ensureOpen();
        if (cfByName.containsKey(name)) {
            return cfByName.get(name);
        }
        try {
            org.rocksdb.ColumnFamilyHandle h = db.createColumnFamily(
                    new ColumnFamilyDescriptor(name.getBytes(StandardCharsets.UTF_8), cfOptions)
            );
            RocksColumnFamilyHandle wrapped = new RocksColumnFamilyHandle(name, h);
            cfByName.put(name, wrapped);
            log.info("RocksDbStorageEngine created column family '{}'", name);
            return wrapped;
        } catch (RocksDBException e) {
            throw new StorageException("createColumnFamily " + name + " failed", e);
        }
    }

    @Override
    public ColumnFamilyHandle columnFamily(String name) {
        ColumnFamilyHandle cf = cfByName.get(name);
        if (cf == null) {
            throw new IllegalArgumentException("unknown column family: " + name);
        }
        return cf;
    }

    @Override
    public byte[] get(ColumnFamilyHandle cf, byte[] key) {
        ensureOpen();
        try {
            metrics.counter("rocksdb.get.total");
            return db.get(handle(cf), key);
        } catch (RocksDBException e) {
            throw new StorageException("get failed", e);
        }
    }

    @Override
    public void put(ColumnFamilyHandle cf, byte[] key, byte[] value) {
        ensureOpen();
        try {
            metrics.counter("rocksdb.put.total");
            db.put(handle(cf), writeOptions, key, value);
        } catch (RocksDBException e) {
            throw new StorageException("put failed", e);
        }
    }

    @Override
    public void delete(ColumnFamilyHandle cf, byte[] key) {
        ensureOpen();
        try {
            db.delete(handle(cf), writeOptions, key);
        } catch (RocksDBException e) {
            throw new StorageException("delete failed", e);
        }
    }

    /** 删除[begin, end) 半开区间（end 不含）；映射到RocksDB的范围墓碑（range tombstone）。 */
    @Override
    public void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive) {
        ensureOpen();
        try {
            db.deleteRange(handle(cf), writeOptions, beginInclusive, endExclusive);
        } catch (RocksDBException e) {
            throw new StorageException("deleteRange failed", e);
        }
    }

    @Override
    public WriteBatch newWriteBatch() {
        return new RocksWriteBatch();
    }

    @Override
    public void write(WriteBatch batch) {
        ensureOpen();
        try {
            metrics.counter("rocksdb.write_batch.total");
            db.write(writeOptions, ((RocksWriteBatch) batch).raw());
        } catch (RocksDBException e) {
            throw new StorageException("write batch failed", e);
        }
    }

    @Override
    public KeyValueIterator newIterator(ColumnFamilyHandle cf) {
        ensureOpen();
        return new RocksKeyValueIterator(db.newIterator(handle(cf)));
    }

    @Override
    public void checkpoint(Path targetDir) {
        ensureOpen();
        try (Checkpoint cp = Checkpoint.create(db)) {
            Files.createDirectories(targetDir.getParent());
            cp.createCheckpoint(targetDir.toString());
            log.info("RocksDbStorageEngine checkpoint created at {}", targetDir);
        } catch (RocksDBException | IOException e) {
            throw new StorageException("checkpoint to " + targetDir + " failed", e);
        }
    }

    private void ensureOpen() {
        if (db == null) {
            throw new IllegalStateException("engine not open");
        }
    }

    private List<org.rocksdb.ColumnFamilyHandle> handles() {
        List<org.rocksdb.ColumnFamilyHandle> hs = new ArrayList<>();
        for (RocksColumnFamilyHandle h : cfByName.values()) {
            hs.add(h.handle());
        }
        return hs;
    }

    private static org.rocksdb.ColumnFamilyHandle handle(ColumnFamilyHandle cf) {
        return ((RocksColumnFamilyHandle) cf).handle();
    }
}
