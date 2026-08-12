package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.common.metrics.Metrics;
import io.github.nitouge.skiff.common.metrics.NoOpMetrics;
import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.KeyValueIterator;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.StorageException;
import io.github.nitouge.skiff.storage.StorageOptions;
import io.github.nitouge.skiff.storage.WriteBatch;
import io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * 自研LSM的 {@link StorageEngine} 实现——与RocksDB跑同一套引擎无关契约，配置翻转、Raft代码零改动。
 *
 * <p>结构：WAL（崩溃原子 + 撕裂尾部恢复）→ 跳表MemTable → flush成L0 SSTable → SSTable过多则<b>全量compaction</b>
 * 归并为一张紧凑表（去重 + 丢死键 + 丢范围墓碑）。MANIFEST记录存活SSTable + nextFileNumber + nextSequence。读路径
 * 跨MemTable + 各SSTable归并（点查取最高seq、范围墓碑跨层比较；bloom跳过整表读）。多列族用单核心 + storageKey
 * 前缀（跨CF batch原子）。<b>单线程使用</b>；写先WAL fsync再改内存。
 *
 * <p>取舍：compaction为全量归并（非增量leveled）——简单、正确、天然可丢一切死键/墓碑；惰性归并迭代器的双向定位用物化实现。
 *
 * <p>flush触发策略（{@link FlushPolicy}）由调用方注入；本引擎不维护任何后台线程/计时器，调度权由上层（如RaftNode调度线程）经 {@link #onTick()} 行使。
 */
public final class LsmStorageEngine implements StorageEngine {

    private static final Logger log = LoggerFactory.getLogger(LsmStorageEngine.class);

    private static final List<String> REQUIRED_CFS = List.of("default", "raft-log", "raft-meta", "kv-data");
    private static final String WAL_FILE = "wal.log";
    private static final int BITS_PER_KEY = 10; // bloom ~1% FPR
    private static final int COMPACTION_TRIGGER = 4; // SSTable数超过即全量compaction

    /** 一张在线SSTable：文件号 + reader。 */
    private record Sst(long fileNumber, SsTableReader reader) {
    }

    /** 列族名 → 列族句柄的注册表；多列族共享单核心，靠storageKey前缀隔离。 */
    private final Map<String, LsmColumnFamilyHandle> cfByName = new LinkedHashMap<>();

    /** 在线SSTable列表（新→旧序）：读路径从前往后扫描，第一处命中即最新版本。 */
    private final List<Sst> ssTables = new ArrayList<>();

    /** 数据目录：WAL/MANIFEST/SSTable均位于其下。 */
    private Path dir;

    /** 当前活跃跳表MemTable：所有写先落入此处，flush后清空。 */
    private MemTable memTable;

    /** Write-Ahead Log：写先append并fsync，崩溃后据此重放恢复MemTable。 */
    private Wal wal;

    /** 下一个分配给entry的序列号；单调递增，确保读路径判定版本新旧。 */
    private long nextSeq;

    /** 下一个可用的SSTable文件号；MANIFEST持久化，重启后恢复。 */
    private long nextFileNumber;

    /** flush触发策略（注入）：决定何时将MemTable刷为SSTable，本引擎不维护后台线程/计时器。 */
    private final FlushPolicy flushPolicy;

    /** 指标门面（默认NoOp）：flush/compaction可观测性，由装配层经SPI统一注入。 */
    private Metrics metrics = NoOpMetrics.INSTANCE;

    /** open状态：false期间拒绝所有I/O操作，仅open完成才接受写入（保证崩溃恢复语义）。 */
    private boolean open;

    /**
     * @param flushPolicy 决定何时触发flush（{@link FlushPolicy}）；{@link #onTick()} 由上层调用，
     *                    策略负责判断当前MemTable是否应被刷写。引擎不维护任何后台线程或计时器。
     */
    public LsmStorageEngine(FlushPolicy flushPolicy) {
        if (flushPolicy == null) {
            throw new NullPointerException("no flush policy");
        }
        this.flushPolicy = flushPolicy;
    }

    /** 注入指标实现。默认NoOp。经 {@link StorageEngine} SPI由装配层统一注入（无instanceof）。 */
    @Override
    public void setMetrics(Metrics m) {
        this.metrics = m == null ? NoOpMetrics.INSTANCE : m;
    }

    @Override
    public void open(StorageOptions options) {
        if (open) {
            throw new IllegalStateException("engine already open");
        }
        Path d = options.dir();
        Path manifestFile = d.resolve(Manifest.FILE);
        if (!options.createIfMissing() && !Files.exists(manifestFile) && !Files.exists(d.resolve(WAL_FILE))) {
            throw new StorageException("no LSM database at " + d + " and createIfMissing=false");
        }
        try {
            Files.createDirectories(d);
        } catch (IOException e) {
            throw new StorageException("cannot create data dir " + d, e);
        }
        this.dir = d;
        for (String name : REQUIRED_CFS) {
            cfByName.put(name, new LsmColumnFamilyHandle(name));
        }
        Manifest m = Manifest.read(manifestFile);
        this.nextFileNumber = m.nextFileNumber();
        for (long f : m.sstableFiles()) { // 旧→新
            ssTables.add(0, new Sst(f, openReader(d.resolve(Manifest.sstableName(f))))); // 插到前 → 新在前
        }
        deleteOrphanSstables(m.sstableFiles()); // 清理崩溃残留（未登记进MANIFEST的.sst）
        this.memTable = new MemTable();
        long walMax = Wal.replay(d.resolve(WAL_FILE), this::applyToMemTable);
        this.nextSeq = Math.max(m.nextSequence(), walMax + 1);
        this.wal = new Wal(d.resolve(WAL_FILE));
        // 持久化wal.log的目录项：POSIX上fsync(file) 只持久化内容、不持久化目录项，而wal.append只fsync内容。
        // 若全新库在首次flush（首次经SSTable/MANIFEST触发 dir fsync）之前掉电，已ack的写可能随"未持久的目录项"
        // 一起消失。在置open=true（任何ack写之前）前同步目录，与SSTable/MANIFEST的创建路径一致（Windows上为
        // no-op，该平台持久性依赖有序元数据，见Fsync注释）。
        Fsync.syncDir(d);
        this.open = true;
        log.info("LsmStorageEngine opened at {} (sstables={}, walReplayed={}, nextSeq={})",
                d, ssTables.size(), walMax, nextSeq);
    }

    @Override
    public void close() {
        // 关闭时flush：确保所有数据落盘，避免下次启动时重放WAL
        if (open && memTable != null && !memTable.isEmpty()) {
            flushMemTable();
        }
        if (wal != null) {
            wal.close();
            wal = null;
        }
        for (Sst s : ssTables) {
            // best-effort：某个reader的close抛异常不得中断循环，否则后续reader泄漏文件句柄
            // （与maybeCompact的失败路径一致；Windows上泄漏句柄还会锁住.sst文件妨碍清理）。
            try {
                reader(s).close();
            } catch (RuntimeException ignore) {
                // 已在关闭路径上，尽力关掉其余reader；不让单个close失败掩盖或阻断整体关闭。
            }
        }
        ssTables.clear();
        cfByName.clear();
        memTable = null;
        open = false;
        log.info("LsmStorageEngine closed at {}", dir);
    }

    /** flush MemTable → 一张新L0 SSTable（SPI flush；{@code waitForFlush} 在本同步实现中无意义）。 */
    @Override
    public void flush(boolean waitForFlush) {
        ensureOpen();
        flushMemTable();
    }

    @Override
    public ColumnFamilyHandle defaultColumnFamily() {
        return columnFamily("default");
    }

    @Override
    public ColumnFamilyHandle createColumnFamily(String name) {
        ensureOpen();
        return cfByName.computeIfAbsent(name, LsmColumnFamilyHandle::new);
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
        byte[] sk = cast(cf).storageKey(key);
        // 跨层聚合：点查取最高seq（新→旧，第一处命中即最高）；范围墓碑取跨层最大seq。
        Lookup point = memTable.pointGet(sk, InternalKey.MAX_SEQUENCE);
        long rangeMax = memTable.maxRangeTombstoneSeq(sk, InternalKey.MAX_SEQUENCE);
        for (Sst s : ssTables) {
            if (!point.found()) { // 点查命中即停（新→旧第一处即最高seq）
                Lookup l = reader(s).get(sk, InternalKey.MAX_SEQUENCE);
                if (l.found()) {
                    point = l;
                }
            }
            // 范围墓碑须遍历全部层：覆盖该点的范围墓碑与命中点查的版本可能不在同一层，故取各层范围墓碑最高seq再与点查seq比较。
            rangeMax = Math.max(rangeMax, reader(s).maxRangeTombstoneSeq(sk, InternalKey.MAX_SEQUENCE));
        }
        long pointSeq = point.found() ? point.seq() : -1;
        if (rangeMax > pointSeq) {
            return null; // 被更高seq的范围墓碑删除
        }
        if (!point.found() || point.deleted()) {
            return null;
        }
        return point.value();
    }

    @Override
    public void put(ColumnFamilyHandle cf, byte[] key, byte[] value) {
        applyMutations(List.of(LsmMutation.put(nextSeq, cast(cf).storageKey(key), value.clone())));
    }

    @Override
    public void delete(ColumnFamilyHandle cf, byte[] key) {
        applyMutations(List.of(LsmMutation.delete(nextSeq, cast(cf).storageKey(key))));
    }

    @Override
    public void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive) {
        LsmColumnFamilyHandle h = cast(cf);
        applyMutations(List.of(LsmMutation.rangeDelete(
                        nextSeq,
                        h.storageKey(beginInclusive),
                        h.storageKey(endExclusive))
                )
        );
    }

    @Override
    public WriteBatch newWriteBatch() {
        return new LsmWriteBatch();
    }

    @Override
    public void write(WriteBatch batch) {
        ensureOpen();
        List<LsmWriteBatch.Staged> staged = ((LsmWriteBatch) batch).staged();
        List<LsmMutation> muts = new ArrayList<>(staged.size());
        long seq = nextSeq; // 批内连续递增seq；applyMutations会据最大seq推进nextSeq
        for (LsmWriteBatch.Staged s : staged) {
            byte[] a = s.cf().storageKey(s.a());
            byte[] b = s.type() == LsmMutation.RANGE_DELETE ? s.cf().storageKey(s.b()) : s.b();
            muts.add(new LsmMutation(s.type(), seq++, a, b));
        }
        applyMutations(muts);
    }

    @Override
    public KeyValueIterator newIterator(ColumnFamilyHandle cf) {
        ensureOpen();
        List<InternalIterator> sources = new ArrayList<>();
        List<RangeTombstone> tombstones = new ArrayList<>(memTable.rangeTombstones());
        sources.add(memTable.internalIterator());
        for (Sst s : ssTables) {
            sources.add(reader(s).internalIterator());
            tombstones.addAll(reader(s).rangeTombstones());
        }
        return new LsmCfIterator(sources, tombstones, cast(cf));
    }

    @Override
    public void checkpoint(Path targetDir) {
        ensureOpen();
        // 快照前flush：把MemTable落SSTable并重置WAL，避免checkpoint体积含WAL + WAL写入与复制冲突。
        // 功能上不必要（恢复靠MANIFEST加载SSTable + 回放WAL），但工程上更干净：WAL reset后checkpoint期间不再追加，
        // 目标目录的总字节也更小（SSTable不可变即可一致复制，WAL已清空）。
        if (!memTable.isEmpty()) {
            flushMemTable();
        }
        try {
            Files.createDirectories(targetDir);
            // 一致快照：当前MANIFEST + 其引用的SSTable + WAL（flush 后仅含本次 checkpoint 之后的新写）。
            // 重开targetDir 读MANIFEST加载SSTable + 回放WAL即恢复同一状态。SSTable不可变 → 复制即一致（生产可改硬链接）。
            copyIfExists(dir.resolve(Manifest.FILE), targetDir.resolve(Manifest.FILE));
            copyIfExists(dir.resolve(WAL_FILE), targetDir.resolve(WAL_FILE));
            for (Sst s : ssTables) {
                String name = Manifest.sstableName(s.fileNumber());
                copyIfExists(dir.resolve(name), targetDir.resolve(name));
            }
        } catch (IOException e) {
            throw new StorageException("checkpoint to " + targetDir + " failed", e);
        }
    }

    /**
     * 上层调度器的tick回调：检查 {@link FlushPolicy} 并在需要时执行flush。
     * 调用频率由上层决定（RaftNode心跳/应用定时任务均可）。
     *
     * <p>LSM不维护后台线程、不调用 {@code System.currentTimeMillis()}、不持有 {@link java.util.concurrent.ScheduledExecutorService}——
     * 调度权完全在调用方。该方法本身是无副作用的检查；真要flush才走 {@link #flushMemTable()}（含WAL重置 + MANIFEST更新 + 可能的compaction）。
     */
    public void onTick() {
        if (!open || memTable == null) {
            return;
        }
        if (flushPolicy.shouldFlush(memTable)) {
            flushMemTable();
        }
    }

    // ---- 内部 ----------------------------------------------------------------

    private void applyMutations(List<LsmMutation> muts) {
        ensureOpen();
        if (muts.isEmpty()) {
            return;
        }
        wal.append(muts); // 先WAL fsync（ack前持久）
        applyToMemTable(muts);
        long max = nextSeq - 1;
        for (LsmMutation m : muts) {
            max = Math.max(max, m.seq());
        }
        nextSeq = max + 1;
        if (flushPolicy.shouldFlush(memTable)) { // 大小触发在policy内部判定（TimeFlushPolicy同台生效）
            flushMemTable();
        }
    }

    private void applyToMemTable(List<LsmMutation> batch) {
        for (LsmMutation m : batch) {
            switch (m.type()) {
                case LsmMutation.PUT -> memTable.put(m.a(), m.seq(), m.b());
                case LsmMutation.DELETE -> memTable.delete(m.a(), m.seq());
                case LsmMutation.RANGE_DELETE -> memTable.deleteRange(m.a(), m.b(), m.seq());
                default -> throw new StorageException("unknown WAL mutation type " + m.type());
            }
        }
    }

    /** MemTable → 新L0 SSTable，登记进MANIFEST，重置WAL，换新MemTable；随后视情况compaction。 */
    private void flushMemTable() {
        if (memTable.isEmpty()) {
            return;
        }
        long t0 = System.nanoTime();
        long fileNum = nextFileNumber++;
        Path file = dir.resolve(Manifest.sstableName(fileNum));
        SsTableWriter.write(file, memTable.internalIterator(), memTable.rangeTombstones(), BITS_PER_KEY);
        long approxBytes = memTable.approximateBytes();
        ssTables.add(0, new Sst(fileNum, openReader(file))); // 新在前
        // 崩溃安全顺序：SSTable内容+目录项持久（SsTableWriter含dir fsync）→ MANIFEST内容+目录项持久
        // （Manifest.write含dir fsync）→ 再WAL重置。故掉电时”数据在WAL或MANIFEST引用的SSTable中”不变量成立。
        writeManifest();
        wal.reset();
        memTable = new MemTable();
        metrics.counter("lsm.flush.total");
        metrics.recordTime("lsm.flush.latency", System.nanoTime() - t0);
        log.debug("LsmStorageEngine flush memtable -> sstable#{} (~{} bytes, sstables now {})",
                fileNum, approxBytes, ssTables.size());
        maybeCompact();
    }

    /** SSTable过多 → 全量归并为一张紧凑表（去重 + 丢死键 + 丢范围墓碑），替换全部、删旧文件。 */
    private void maybeCompact() {
        if (ssTables.size() <= COMPACTION_TRIGGER) {
            return;
        }
        long t0 = System.nanoTime();
        List<InternalIterator> sources = new ArrayList<>();
        List<RangeTombstone> tombstones = new ArrayList<>();
        for (Sst s : ssTables) {
            sources.add(reader(s).internalIterator());
            tombstones.addAll(reader(s).rangeTombstones());
        }
        long fileNum = nextFileNumber++;
        Path file = dir.resolve(Manifest.sstableName(fileNum));
        // 全量compaction：其下再无更旧数据 → 死键与范围墓碑均可物理丢弃（tombstones传空）。
        SsTableWriter.write(file, new LsmCompactingIterator(sources, tombstones), List.of(), BITS_PER_KEY);

        List<Sst> old = new ArrayList<>(ssTables);
        ssTables.clear();
        try {
            ssTables.add(new Sst(fileNum, openReader(file)));
            writeManifest(); // 先登记新表（此刻MANIFEST只指向新表）
        } finally {
            // 无论成功还是上面抛出（reader open失败/MANIFEST写失败），old已不再被ssTables引用——必须关闭，
            // 否则其RandomAccessFile句柄泄漏（GC/Cleaner关闭不可靠，Windows上还会锁住.sst文件妨碍清理）。
            for (Sst s : old) {
                try {
                    reader(s).close();
                } catch (RuntimeException ignore) {
                    // best-effort：失败路径上保留首要异常，不让close失败将其掩盖。
                }
            }
        }
        for (Sst s : old) { // reader已全部关闭，再删旧文件（崩溃于此 → 旧文件成orphan，下次open清理）
            try {
                Files.deleteIfExists(dir.resolve(Manifest.sstableName(s.fileNumber())));
            } catch (IOException e) {
                throw new StorageException("delete old sstable failed", e);
            }
        }
        metrics.counter("lsm.compaction.total");
        metrics.recordTime("lsm.compaction.latency", System.nanoTime() - t0);
        log.info("LsmStorageEngine compaction: {} sstables -> 1 (sstable#{})", old.size(), fileNum);
    }

    private void writeManifest() {
        List<Long> files = new ArrayList<>(ssTables.size());
        for (int i = ssTables.size() - 1; i >= 0; i--) { // 旧→新
            files.add(ssTables.get(i).fileNumber());
        }
        new Manifest(nextFileNumber, nextSeq, files).write(dir.resolve(Manifest.FILE));
    }

    private void deleteOrphanSstables(List<Long> live) {
        Set<Long> liveSet = new LinkedHashSet<>(live);
        try (Stream<Path> files = Files.list(dir)) {
            for (Path p : files.toList()) {
                String name = p.getFileName().toString();
                if (name.endsWith(".sst")) {
                    try {
                        long num = Long.parseLong(name.substring(0, name.length() - 4));
                        if (!liveSet.contains(num)) {
                            Files.deleteIfExists(p);
                        }
                    } catch (NumberFormatException ignore) {
                        // 非标准命名（如.tmp 残留）：留给临时文件清理
                    }
                } else if (name.endsWith(".sst.tmp")) {
                    Files.deleteIfExists(p); // 未完成的SSTable写入残留
                }
            }
        } catch (IOException e) {
            throw new StorageException("orphan sstable scan failed", e);
        }
    }

    private static void copyIfExists(Path src, Path dst) throws IOException {
        if (Files.exists(src)) {
            Files.copy(src, dst);
        }
    }

    /**
     * 包一层 {@link SsTableReader} 构造以集中说明：reader是<b>长生命周期资源</b>，由引擎挂在 {@code ssTables} 上
     * 直至 {@link #close()} 或 {@link #maybeCompact()} 才释放。{@code AutoCloseable} 静态分析会误以为应该try-with-resources，
     * 但那会过早关掉读路径还在用的reader——所有reader创建点都经此helper，意图集中可见。
     */
    @SuppressWarnings("resource") // SsTableReader由调用方持有至close()/maybeCompact()，不在本helper内关闭
    private static SsTableReader openReader(Path file) {
        return new SsTableReader(file);
    }

    /**
     * 取出 {@link Sst} 持有的reader。存在的唯一目的是集中吞掉静态分析的"resource"误报——{@code s.reader()}
     * 返回的是引擎<b>已持有</b>的长生命周期资源（由 {@code ssTables} 拥有、close()/maybeCompact() 释放），
     * 不是新创建的、需要try-with-resources 的资源。所有读路径访问都经此helper，避免在每个使用点散落 {@code @SuppressWarnings}。
     */
    @SuppressWarnings("resource") // 返回已持有的长生命周期资源，非新创建；由 close()/maybeCompact() 释放
    private static SsTableReader reader(Sst s) {
        return s.reader();
    }

    private void ensureOpen() {
        if (!open) {
            throw new IllegalStateException("engine not open");
        }
    }

    private static LsmColumnFamilyHandle cast(ColumnFamilyHandle cf) {
        return (LsmColumnFamilyHandle) cf;
    }
}
