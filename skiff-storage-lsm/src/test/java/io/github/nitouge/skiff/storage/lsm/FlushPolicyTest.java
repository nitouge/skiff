package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.HybridFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy;
import io.github.nitouge.skiff.storage.lsm.flush.TimeFlushPolicy;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link FlushPolicy} 各实现的单测——纯逻辑。
 *
 * <p>{@link MemTableView} 是public接口，可直接匿名子类化测试policy关心的两个谓词（{@code isEmpty}、
 * {@code approximateBytes}），无需依赖真实的 {@link MemTable} 字节账公式。
 */
class FlushPolicyTest {

    /** 构造指定 {@code isEmpty} + {@code approximateBytes} 的轻量级view stub。 */
    private static MemTableView stub(boolean empty, long approxBytes) {
        return new MemTableView() {
            @Override
            public boolean isEmpty() {
                return empty;
            }

            @Override
            public long approximateBytes() {
                return approxBytes;
            }
        };
    }

    // ---- SizeFlushPolicy ----------------------------------------------------

    @Test
    void sizePolicyTriggersAtOrAboveThreshold() {
        SizeFlushPolicy p = new SizeFlushPolicy(1024);
        assertThat(p.shouldFlush(stub(false, 1023))).isFalse();
        assertThat(p.shouldFlush(stub(false, 1024))).isTrue();
        assertThat(p.shouldFlush(stub(false, 4096))).isTrue();
    }

    @Test
    void sizePolicyFalseOnEmptyMemTable() {
        // SizeFlushPolicy不显式检查isEmpty——即便memtable 自称空也按字节判定。
        // 真实使用中SizeFlushPolicy总是嵌入HybridFlushPolicy，且flushMemTable()自身有isEmpty检查兜底。
        assertThat(new SizeFlushPolicy(100).shouldFlush(stub(true, 0))).isFalse();
        assertThat(new SizeFlushPolicy(100).shouldFlush(stub(true, 50))).isFalse();
    }

    @Test
    void sizePolicyRejectsNonPositiveThreshold() {
        assertThatThrownBy(() -> new SizeFlushPolicy(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SizeFlushPolicy(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ---- TimeFlushPolicy ----------------------------------------------------

    @Test
    void timePolicyFiresAfterInterval() {
        AtomicLong clock = new AtomicLong(0);
        TimeFlushPolicy p = new TimeFlushPolicy(1000, clock::get);
        MemTableView mt = stub(false, 100);

        // 初始：lastFlushAt = 0，间隔 1000
        assertThat(p.shouldFlush(mt)).isFalse(); // now=0, age=0
        clock.set(999);
        assertThat(p.shouldFlush(mt)).isFalse(); // age=999
        clock.set(1000);
        assertThat(p.shouldFlush(mt)).isTrue();  // age=1000, 重置 lastFlushAt
    }

    @Test
    void timePolicyResetsAfterFlush() {
        AtomicLong clock = new AtomicLong(0);
        TimeFlushPolicy p = new TimeFlushPolicy(100, clock::get);
        MemTableView mt = stub(false, 100);

        clock.set(200);
        assertThat(p.shouldFlush(mt)).isTrue(); // 触发，lastFlushAt = 200

        // 紧接着再次 tick——lastFlushAt 已重置，不应再触发
        clock.set(250);
        assertThat(p.shouldFlush(mt)).isFalse(); // age=50 < 100

        // 直到下一个间隔
        clock.set(310);
        assertThat(p.shouldFlush(mt)).isTrue(); // age=110, 触发
    }

    @Test
    void timePolicyIgnoresEmptyMemTable() {
        AtomicLong clock = new AtomicLong(0);
        TimeFlushPolicy p = new TimeFlushPolicy(100, clock::get);

        // memtable 空 → 永远不触发（即使时间已过）
        clock.set(10_000);
        assertThat(p.shouldFlush(stub(true, 0))).isFalse();
    }

    @Test
    void timePolicyRejectsInvalidArgs() {
        AtomicLong clock = new AtomicLong(0);
        assertThatThrownBy(() -> new TimeFlushPolicy(0, clock::get))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TimeFlushPolicy(-1, clock::get))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TimeFlushPolicy(1000, null))
                .isInstanceOf(NullPointerException.class);
    }

    // ---- HybridFlushPolicy --------------------------------------------------

    @Test
    void hybridFiresIfAnyPolicyFires() {
        AtomicLong clock = new AtomicLong(0);
        FlushPolicy hybrid = new HybridFlushPolicy(
                new SizeFlushPolicy(1000),                       // 未达 size（500B）
                new TimeFlushPolicy(500, clock::get));           // 时间也未到
        MemTableView mt = stub(false, 500);

        assertThat(hybrid.shouldFlush(mt)).isFalse();

        clock.set(600);
        assertThat(hybrid.shouldFlush(mt)).isTrue(); // time 子策略触发
    }

    @Test
    void hybridShortCircuitsOnFirstTrue() {
        AtomicLong firstCalls = new AtomicLong();
        AtomicLong secondCalls = new AtomicLong();
        FlushPolicy firstTrue = m -> {
            firstCalls.incrementAndGet();
            return true;
        };
        FlushPolicy second = m -> {
            secondCalls.incrementAndGet();
            return false;
        };
        FlushPolicy hybrid = new HybridFlushPolicy(firstTrue, second);

        boolean fired = hybrid.shouldFlush(stub(false, 100));

        assertThat(fired).isTrue();
        assertThat(firstCalls.get()).isEqualTo(1);
        assertThat(secondCalls.get()).as("首个 true 后短路，第二个不求值").isZero();
    }

    @Test
    void hybridRejectsEmptyPolicyList() {
        assertThatThrownBy(HybridFlushPolicy::new)
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HybridFlushPolicy((FlushPolicy[]) null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void hybridNoPolicyFiresReturnsFalse() {
        FlushPolicy hybrid = new HybridFlushPolicy(
                new SizeFlushPolicy(Long.MAX_VALUE),
                new TimeFlushPolicy(Long.MAX_VALUE, () -> 0L));
        assertThat(hybrid.shouldFlush(stub(false, 100))).isFalse();
    }
}
