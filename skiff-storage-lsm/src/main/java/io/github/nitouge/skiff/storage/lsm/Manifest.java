package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.common.Crc32c;
import io.github.nitouge.skiff.storage.StorageException;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/**
 * MANIFEST：记录当前<b>存活的SSTable文件号</b>、下一个文件号、以及已落盘数据的nextSequence。它是引擎的
 * 权威元数据——重开时据它决定加载哪些SSTable（崩溃时残留的、未登记进MANIFEST的.sst文件被忽略）。
 * 原子写（临时文件 → fsync → 原子rename），故MANIFEST本身不会被写半截。
 *
 * <p>文件格式（v1）：
 * <pre>
 * +--------------------------------------------+
 * | Header (16B)                               |
 * |   magic (8B) | version (4B) | flags (4B)   |
 * +--------------------------------------------+
 * | Payload                                    |
 * |   nextFileNumber (8B)                      |
 * |   nextSequence   (8B)                      |
 * |   count          (4B)                      |
 * |   sstableFile[0..count-1] (8B each)        |
 * +--------------------------------------------+
 * | Footer (4B)                                |
 * |   crc32c(payload)                          |
 * +--------------------------------------------+
 * </pre>
 *
 * @param sstableFiles 升序 = 由旧到新（文件号递增）
 */
record Manifest(long nextFileNumber, long nextSequence, List<Long> sstableFiles) {

    /** Header固定长度：magic(8) + version(4) + flags(4) = 16字节。 */
    static final int HEADER_LEN = 16;
    /** Footer固定长度：crc32c(4) = 4字节。 */
    static final int FOOTER_LEN = 4;

    /**
     * MANIFEST 文件头。
     *
     * <pre>
     * +----------------------+----------------------+
     * | Magic (8B)           | Version (4B)         |
     * +----------------------+----------------------+
     * | Flags (4B, reserved)                        |
     * +--------------------------------------------+
     * </pre>
     */
    record ManifestHeader(long magic,
                                  int version,
                                  int flags) {

        /** "skiffMan" in ASCII (big-endian). */
        static final long MAGIC = 0x736B6966664D616EL;

        static final int VERSION = 1;

        /** 保留位，当前未使用。 */
        static final int FLAGS = 0;

        static final ManifestHeader DEFAULT =
                new ManifestHeader(MAGIC, VERSION, FLAGS);
    }

    static final String FILE = "MANIFEST";

    static Manifest empty() {
        return new Manifest(1, 0, new ArrayList<>());
    }

    /**
     * 从文件反序列化MANIFEST。文件不存在 → 返回空引擎（冷启动）。
     * 校验流程：magic → version → 读payload → 尾部CRC校验。
     */
    static Manifest read(Path file) {
        if (!Files.exists(file)) {
            return empty(); // 首次启动（冷启动），尚无MANIFEST：当作空引擎
        }
        try {
            byte[] raw = Files.readAllBytes(file);
            // 最小合法大小：header(16) + nextFile(8) + nextSeq(8) + count(4) + footer(4) = 40
            if (raw.length < HEADER_LEN + 20 + FOOTER_LEN) {
                throw new StorageException("MANIFEST too short: " + raw.length + " bytes in " + file);
            }
            ByteBuffer buf = ByteBuffer.wrap(raw);

            // ── Header ──
            long magic = buf.getLong();
            if (magic != ManifestHeader.MAGIC) {
                throw new StorageException("bad MANIFEST magic in " + file);
            }
            int version = buf.getInt();
            if (version != ManifestHeader.VERSION) {
                throw new StorageException("unsupported MANIFEST version " + version + " in " + file);
            }
            int flags = buf.getInt(); // 当前忽略，预留扩展
            // position 此刻 = HEADER_LEN (16)

            // ── Payload ──
            int payloadStart = buf.position();
            long nextFile = buf.getLong();
            long nextSeq = buf.getLong();
            int count = buf.getInt();
            if (count < 0 || HEADER_LEN + 20 + 8L * count + FOOTER_LEN > raw.length) {
                throw new StorageException("bad sstable count " + count + " in MANIFEST " + file);
            }
            List<Long> files = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                files.add(buf.getLong());
            }
            int payloadEnd = buf.position();

            // ── Footer: CRC32C ──
            int storedCrc = buf.getInt();
            int computedCrc = Crc32c.compute(raw, payloadStart, payloadEnd - payloadStart);
            if (storedCrc != computedCrc) {
                throw new StorageException("MANIFEST CRC mismatch in " + file
                        + " (stored=" + Integer.toHexString(storedCrc)
                        + ", computed=" + Integer.toHexString(computedCrc) + ")");
            }

            return new Manifest(nextFile, nextSeq, files);
        } catch (IOException e) {
            throw new StorageException("cannot read MANIFEST " + file, e);
        }
    }

    /**
     * 原子写入MANIFEST：序列化到临时文件 → fsync → 原子rename → 目录sync。
     */
    void write(Path file) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(baos)) {
            // ── Header ──
            ManifestHeader header = ManifestHeader.DEFAULT;
            out.writeLong(header.magic());
            out.writeInt(header.version());
            out.writeInt(header.flags());
            // ── Payload ──
            out.writeLong(nextFileNumber);
            out.writeLong(nextSequence);
            out.writeInt(sstableFiles.size());
            for (long f : sstableFiles) {
                out.writeLong(f);
            }
        } catch (IOException e) {
            throw new StorageException("MANIFEST serialize failed", e);
        }

        byte[] content = baos.toByteArray();
        // CRC覆盖payload部分（偏移HEADER_LEN到末尾）
        int crc = Crc32c.compute(content, HEADER_LEN, content.length - HEADER_LEN);

        Path tmp = file.resolveSibling(FILE + ".tmp");
        try {
            try (FileOutputStream fos = new FileOutputStream(tmp.toFile())) {
                fos.write(content);
                // ── Footer: CRC32C (big-endian 4B) ──
                fos.write((crc >>> 24) & 0xFF);
                fos.write((crc >>> 16) & 0xFF);
                fos.write((crc >>> 8) & 0xFF);
                fos.write(crc & 0xFF);
                fos.getFD().sync();
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            Fsync.syncDir(file.getParent()); // 持久化rename的目录项，使新MANIFEST在WAL重置前先持久
        } catch (IOException e) {
            throw new StorageException("MANIFEST write failed " + file, e);
        }
    }

    static String sstableName(long fileNumber) {
        return String.format("%06d.sst", fileNumber);
    }
}
