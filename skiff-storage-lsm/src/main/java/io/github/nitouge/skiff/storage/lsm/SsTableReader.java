package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.StorageException;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * 读取一张 {@link SsTableWriter} 写出的SSTable。打开时把footer/index/bloom/range-tombstone这些<b>小的meta</b>读入内存；
 * data块<b>按需</b>从文件读取并计数（{@link #blockReads()}，用于验证bloom减少磁盘读）。点查先过bloom，判“不在”即<b>不读任何data块</b>。
 */
final class SsTableReader implements AutoCloseable {

    private final Path file;
    private final RandomAccessFile raf;
    private final BloomFilter bloom;
    private final List<byte[]> blockLastKeys = new ArrayList<>(); // 每块最后internalKey（升序）
    private final List<long[]> blocks = new ArrayList<>(); // [offset, len]
    private final List<RangeTombstone> tombstones = new ArrayList<>();
    private long blockReads;

    SsTableReader(Path file) {
        this.file = file;
        RandomAccessFile r;
        try {
            r = new RandomAccessFile(file.toFile(), "r");
        } catch (IOException e) {
            throw new StorageException("cannot open SSTable " + file, e);
        }
        this.raf = r;
        try {
            long len = raf.length();
            raf.seek(len - SsTableWriter.FOOTER_LEN);
            long rangeOffset = raf.readLong();
            int rangeLen = raf.readInt();
            long bloomOffset = raf.readLong();
            int bloomLen = raf.readInt();
            long indexOffset = raf.readLong();
            int indexLen = raf.readInt();
            if (raf.readLong() != SsTableWriter.MAGIC) {
                throw new StorageException("bad SSTable magic in " + file);
            }
            parseRange(readAt(rangeOffset, rangeLen));
            byte[] bloomBytes = readAt(bloomOffset, bloomLen);
            this.bloom = BloomFilter.deserialize(bloomBytes, 0, bloomLen);
            parseIndex(readAt(indexOffset, indexLen));
        } catch (IOException | RuntimeException e) {
            // 解析失败（损坏/截断的SSTable，含bad-magic抛出的StorageException）：绝不泄漏已打开的文件句柄
            // （Windows上还会持有共享锁、妨碍后续清理）。先关raf，再按类型重抛。
            closeQuietly(raf);
            throw e instanceof RuntimeException re ? re : new StorageException("cannot open SSTable " + file, e);
        }
    }

    private static void closeQuietly(RandomAccessFile raf) {
        try {
            raf.close();
        } catch (IOException ignore) {
            // best-effort：已在构造失败路径上，保留原始异常。
        }
    }

    /**
     * 点查 {@code storageKey} 在 {@code snapshotSeq} 处可见的最新版本（仅限本表）。先过bloom，再二分定位候选块，
     * 块内线性扫描第一个 ≥ seek目标的internalKey：命中则返回（{@link Lookup} 区分VALUE/DELETION墓碑），
     * 否则 {@link Lookup#ABSENT}。同storageKey内按seq降序排列，故首个 ≥ 目标者即seq ≤ snapshotSeq的最新版本。
     */
    Lookup get(byte[] storageKey, long snapshotSeq) {
        if (!bloom.mightContain(storageKey)) {
            return Lookup.ABSENT; // bloom判定不在 → 跳过data块读取
        }
        byte[] target = InternalKey.seekTarget(storageKey, snapshotSeq);
        int blk = findBlock(target);
        if (blk < 0) {
            return Lookup.ABSENT;
        }
        byte[] block = readBlock(blk);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(block))) {
            while (in.available() > 0) {
                byte[] ik = readBytes(in);
                byte[] val = readBytes(in);
                int cmp = InternalKey.compare(ik, target);
                if (cmp >= 0) {
                    if (InternalKey.compareStorageKeys(InternalKey.storageKey(ik), storageKey) == 0) {
                        return new Lookup(true, InternalKey.type(ik) == InternalKey.DELETION, val, InternalKey.sequence(ik));
                    }
                    return Lookup.ABSENT; // 第一个≥target的键属于别的storageKey → 本表无该键的可见版本
                }
            }
        } catch (IOException e) {
            throw new StorageException("SSTable block scan failed in " + file, e);
        }
        return Lookup.ABSENT;
    }

    /** 覆盖 {@code storageKey} 且seq ≤ {@code snapshotSeq} 的范围墓碑中的最大seq；无则返回-1。 */
    long maxRangeTombstoneSeq(byte[] storageKey, long snapshotSeq) {
        long max = -1;
        for (RangeTombstone t : tombstones) {
            if (t.seq() <= snapshotSeq && t.seq() > max && t.covers(storageKey)) {
                max = t.seq();
            }
        }
        return max;
    }

    List<RangeTombstone> rangeTombstones() {
        return tombstones;
    }

    long blockReads() {
        return blockReads;
    }

    /** 按internal-key序产出全部记录（逐块读），供归并/compaction。 */
    InternalIterator internalIterator() {
        return new InternalIterator() {
            private int blockIdx = -1;
            private DataInputStream in;
            private byte[] ik;
            private byte[] val;

            {
                advance();
            }

            private void advance() {
                try {
                    while (true) {
                        if (in != null && in.available() > 0) {
                            ik = readBytes(in);
                            val = readBytes(in);
                            return;
                        }
                        blockIdx++;
                        if (blockIdx >= blocks.size()) {
                            ik = null;
                            val = null;
                            if (in != null) {
                                in.close();
                                in = null;
                            }
                            return;
                        }
                        if (in != null) {
                            in.close();
                        }
                        in = new DataInputStream(new ByteArrayInputStream(readBlock(blockIdx)));
                    }
                } catch (IOException e) {
                    throw new StorageException("SSTable iterate failed in " + file, e);
                }
            }

            @Override
            public boolean valid() {
                return ik != null;
            }

            @Override
            public byte[] internalKey() {
                return ik;
            }

            @Override
            public byte[] value() {
                return val;
            }

            @Override
            public void next() {
                advance();
            }
        };
    }

    @Override
    public void close() {
        try {
            raf.close();
        } catch (IOException e) {
            throw new StorageException("SSTable close failed " + file, e);
        }
    }

    // ---- 内部 ----------------------------------------------------------------

    private int findBlock(byte[] target) {
        // 二分找第一个blockLastKey >= target：块按internalKey升序、blockLastKeys是各块上界，
        // 故目标若存在只可能落在该块。返回-1 表示target大于所有块（不在本表）。
        int lo = 0;
        int hi = blockLastKeys.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (InternalKey.compare(blockLastKeys.get(mid), target) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo < blockLastKeys.size() ? lo : -1;
    }

    private byte[] readBlock(int idx) {
        long[] b = blocks.get(idx);
        blockReads++;
        try {
            return readAt(b[0], (int) b[1]);
        } catch (IOException e) {
            throw new StorageException("SSTable read block failed in " + file, e);
        }
    }

    private byte[] readAt(long offset, int len) throws IOException {
        byte[] buf = new byte[len];
        raf.seek(offset);
        raf.readFully(buf);
        return buf;
    }

    private void parseRange(byte[] bytes) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                byte[] begin = readBytes(in);
                byte[] end = readBytes(in);
                long seq = in.readLong();
                tombstones.add(new RangeTombstone(begin, end, seq));
            }
        }
    }

    private void parseIndex(byte[] bytes) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                blockLastKeys.add(readBytes(in));
                long offset = in.readLong();
                int len = in.readInt();
                blocks.add(new long[]{offset, len});
            }
        }
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int len = in.readInt();
        byte[] b = new byte[len];
        in.readFully(b);
        return b;
    }
}
