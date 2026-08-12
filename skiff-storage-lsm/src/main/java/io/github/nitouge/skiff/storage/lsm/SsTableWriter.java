package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.StorageException;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/**
 * 把一个有序的 (internalKey, value) 流 + 范围墓碑写成一张<b>SSTable</b>文件。
 *
 * <p>布局：{@code [data block]*[range-tombstone block][bloom block][index block][footer]}。data按~4KiB分块；
 * index每块一条 {@code (该块最后internalKey, offset, len)} 以便二分定位；bloom建在storageKey上以跳过整表读；
 * footer固定44字节，含各meta块offset/len与magic。整表在内存装配后<b>原子落盘</b>（写临时文件 → fsync →
 * 原子rename），故无需SSTable级撕裂检测（rename要么全成要么不变）。
 */
final class SsTableWriter {

    static final int BLOCK_SIZE = 4096;
    static final long MAGIC = 0x736B6966664C534DL; // "skiffLSM"
    static final int FOOTER_LEN = 44; // 3个meta块各 (offset long + len int) + magic long = 3*12 + 8

    private SsTableWriter() {
    }

    static void write(Path file, InternalIterator source, List<RangeTombstone> tombstones, int bitsPerKey) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        List<byte[]> indexKeys = new ArrayList<>();
        List<Long> indexOffsets = new ArrayList<>();
        List<Integer> indexLens = new ArrayList<>();
        List<byte[]> bloomKeys = new ArrayList<>();

        try {
            ByteArrayOutputStream blockBaos = new ByteArrayOutputStream();
            DataOutputStream blockOut = new DataOutputStream(blockBaos);
            byte[] lastIk = null;
            for (; source.valid(); source.next()) {
                byte[] ik = source.internalKey();
                byte[] val = source.value();
                writeBytes(blockOut, ik);
                writeBytes(blockOut, val);
                lastIk = ik;
                bloomKeys.add(InternalKey.storageKey(ik));
                // 写满entry后才判断边界，故单条entry不被拆分；块大小可略超BLOCK_SIZE
                if (blockBaos.size() >= BLOCK_SIZE) {
                    flushBlock(out, baos, blockBaos, lastIk, indexKeys, indexOffsets, indexLens);
                    blockBaos.reset();
                    lastIk = null;
                }
            }
            if (blockBaos.size() > 0) {
                flushBlock(out, baos, blockBaos, lastIk, indexKeys, indexOffsets, indexLens);
            }

            long rangeOffset = baos.size();
            out.writeInt(tombstones.size());
            for (RangeTombstone t : tombstones) {
                writeBytes(out, t.begin());
                writeBytes(out, t.end());
                out.writeLong(t.seq());
            }
            int rangeLen = baos.size() - (int) rangeOffset;

            long bloomOffset = baos.size();
            byte[] bloom = BloomFilter.build(bloomKeys, bloomKeys.size(), bitsPerKey).serialize();
            out.write(bloom);
            int bloomLen = bloom.length;

            long indexOffset = baos.size();
            out.writeInt(indexKeys.size());
            for (int i = 0; i < indexKeys.size(); i++) {
                writeBytes(out, indexKeys.get(i));
                out.writeLong(indexOffsets.get(i));
                out.writeInt(indexLens.get(i));
            }
            int indexLen = baos.size() - (int) indexOffset;

            out.writeLong(rangeOffset);
            out.writeInt(rangeLen);
            out.writeLong(bloomOffset);
            out.writeInt(bloomLen);
            out.writeLong(indexOffset);
            out.writeInt(indexLen);
            out.writeLong(MAGIC);
            out.flush();
        } catch (IOException e) {
            throw new StorageException("SSTable assemble failed for " + file, e);
        }
        writeAtomically(file, baos.toByteArray());
    }

    private static void flushBlock(DataOutputStream out, ByteArrayOutputStream baos,
                                   ByteArrayOutputStream block, byte[] lastIk,
                                   List<byte[]> indexKeys, List<Long> indexOffsets,
                                   List<Integer> indexLens) throws IOException {
        long offset = baos.size();
        byte[] bytes = block.toByteArray();
        out.write(bytes);
        indexKeys.add(lastIk);
        indexOffsets.add(offset);
        indexLens.add(bytes.length);
    }

    private static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
        out.writeInt(b.length);
        out.write(b);
    }

    private static void writeAtomically(Path file, byte[] data) {
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        try {
            try (FileOutputStream fos = new FileOutputStream(tmp.toFile())) {
                fos.write(data);
                fos.getFD().sync(); // 内容落盘后再rename
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            Fsync.syncDir(file.getParent()); // 持久化rename的目录项（否则掉电可能丢失新文件名）
        } catch (IOException e) {
            throw new StorageException("SSTable write failed for " + file, e);
        }
    }
}
