package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.common.Crc32c;
import io.github.nitouge.skiff.storage.StorageException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * 预写日志（WAL）：每个<b>批次（batch）</b>作为<b>一条记录</b>原子写入并fsync——崩溃原子的apply，
 * 据此实现（一批的多个变更要么全在、要么全不在）。
 *
 * <p>磁盘记录格式：{@code [payloadLen:int][crc32c:int][payload]}，{@code payload = [count:int]{type,seq,a,b}*}。
 * <b>撕裂尾部恢复（torn-tail recovery）</b>：回放时若header/payload不完整或CRC不符，即认定为崩溃时写到一半的尾部，
 * <b>就此停止并把文件截断到最后一条完好记录</b>（否则后续append接在垃圾之后，下次回放会在垃圾处提前停止而丢数据）。
 */
final class Wal implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Wal.class);

    private final RandomAccessFile raf;

    Wal(Path file) {
        try {
            this.raf = new RandomAccessFile(file.toFile(), "rw");
            raf.seek(raf.length()); // 追加位置
        } catch (IOException e) {
            throw new StorageException("cannot open WAL " + file, e);
        }
    }

    /** 原子追加一个批次并fsync。 */
    void append(List<LsmMutation> batch) {
        byte[] payload = serialize(batch);
        try {
            byte[] header = new byte[8];
            // header把两个int打包进一个long：高32位payloadLen、低32位crc；
            // 掩码避免crc作为int提升为long时被符号扩展污染高位。
            InternalKey.putLongBE(header, 0, ((long) payload.length << 32) | (Crc32c.compute(payload) & 0xFFFFFFFFL));
            raf.write(header);
            raf.write(payload);
            raf.getFD().sync(); // ack前先持久化
        } catch (IOException e) {
            throw new StorageException("WAL append failed", e);
        }
    }

    /** 清空WAL（flush到SSTable后调用：其内容已落入SSTable，可丢弃）。 */
    void reset() {
        try {
            raf.setLength(0);
            raf.seek(0);
            raf.getFD().sync();
        } catch (IOException e) {
            throw new StorageException("WAL reset failed", e);
        }
    }

    @Override
    public void close() {
        try {
            raf.close();
        } catch (IOException e) {
            throw new StorageException("WAL close failed", e);
        }
    }

    /**
     * 回放WAL：对每条完好记录回调 {@code apply}（批次内变更按序），在第一条撕裂/损坏记录处停止并截断尾部。
     * 返回见到的最大sequence（引擎据此续接nextSeq）。文件不存在 → 返回0。
     */
    static long replay(Path file, Consumer<List<LsmMutation>> apply) {
        if (!Files.exists(file)) {
            return 0;
        }
        long maxSeq = 0;
        try (RandomAccessFile r = new RandomAccessFile(file.toFile(), "rw")) {
            long len = r.length();
            long good = 0;
            while (r.getFilePointer() + 8 <= len) {
                byte[] header = new byte[8];
                r.readFully(header);
                long packed = InternalKey.getLongBE(header, 0);
                int payloadLen = (int) (packed >>> 32);
                int crc = (int) packed;
                if (payloadLen < 0 || r.getFilePointer() + payloadLen > len) {
                    log.warn("WAL replay: torn tail at offset {} (incomplete payload len={}), truncating", good, payloadLen);
                    break; // 撕裂：payload不完整
                }
                byte[] payload = new byte[payloadLen];
                r.readFully(payload);
                if (Crc32c.compute(payload) != crc) {
                    log.warn("WAL replay: CRC mismatch at offset {}, truncating torn tail", good);
                    break; // 损坏：CRC不符 → 撕裂尾部
                }
                List<LsmMutation> batch = deserialize(payload);
                for (LsmMutation m : batch) {
                    maxSeq = Math.max(maxSeq, m.seq());
                }
                apply.accept(batch);
                good = r.getFilePointer();
            }
            if (good < r.length()) {
                log.info("WAL replay: truncating {} bytes of torn tail (good tail at {})", r.length() - good, good);
                r.setLength(good); // 截断撕裂尾部
            }
        } catch (IOException e) {
            throw new StorageException("WAL replay failed for " + file, e);
        }
        return maxSeq;
    }

    private static byte[] serialize(List<LsmMutation> batch) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bos)) {
            out.writeInt(batch.size());
            for (LsmMutation m : batch) {
                out.writeByte(m.type());
                out.writeLong(m.seq());
                writeBytes(out, m.a());
                if (m.b() == null) {
                    out.writeInt(-1);
                } else {
                    writeBytes(out, m.b());
                }
            }
        } catch (IOException e) {
            throw new StorageException("WAL serialize", e);
        }
        return bos.toByteArray();
    }

    private static List<LsmMutation> deserialize(byte[] payload) {
        List<LsmMutation> batch = new ArrayList<>();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                byte type = in.readByte();
                long seq = in.readLong();
                byte[] a = readBytes(in);
                int bLen = in.readInt();
                byte[] b = bLen < 0 ? null : readExact(in, bLen);
                batch.add(new LsmMutation(type, seq, a, b));
            }
        } catch (IOException e) {
            throw new StorageException("WAL deserialize", e);
        }
        return batch;
    }

    private static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
        out.writeInt(b.length);
        out.write(b);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        return readExact(in, in.readInt());
    }

    private static byte[] readExact(DataInputStream in, int len) throws IOException {
        byte[] b = new byte[len];
        in.readFully(b);
        return b;
    }
}
