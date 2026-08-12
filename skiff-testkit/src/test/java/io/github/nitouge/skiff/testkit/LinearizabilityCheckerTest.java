package io.github.nitouge.skiff.testkit;

import io.github.nitouge.skiff.testkit.LinearizabilityChecker.Op;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 检查器自测：陈旧读被标记为违例；合法（顺序/并发）历史被接受。
 */
class LinearizabilityCheckerTest {

    @Test
    void acceptsSequentialWriteThenRead() {
        List<LinearizabilityChecker.Op> history =
                List.of(
                        Op.write("c1", "x", "1", 0, 1),
                        Op.read("c2", "x", "1", 2, 3));
        assertThat(LinearizabilityChecker.check(history).linearizable()).isTrue();
    }

    @Test
    void flagsStaleRead() {
        // W(x,1) 完成 → W(x,2) 完成 → 之后 R(x) 却读到旧值1：不存在合法线性化。
        List<Op> history =
                List.of(
                        Op.write("c1", "x", "1", 0, 1),
                        Op.write("c2", "x", "2", 2, 3),
                        Op.read("c3", "x", "1", 4, 5));
        assertThat(LinearizabilityChecker.check(history).linearizable())
                .as("陈旧读应被标记为违例")
                .isFalse();
    }

    @Test
    void acceptsConcurrentReadsThatPickAValidOrder() {
        // R与W重叠：读到W写入的值即可线性化为W在R之前。
        List<Op> history =
                List.of(
                        Op.write("c1", "x", "1", 0, 4),
                        Op.read("c2", "x", "1", 1, 2),
                        Op.read("c3", "x", "1", 2, 3));
        assertThat(LinearizabilityChecker.check(history).linearizable()).isTrue();
    }

    @Test
    void acceptsConcurrentWritesWithConsistentReads() {
        // 两个并发写 + 后续读到其中之一：存在合法顺序（W1,W2 或 W2,W1，读与最后写一致）。
        List<Op> history =
                List.of(
                        Op.write("c1", "x", "1", 0, 3),
                        Op.write("c2", "x", "2", 1, 4),
                        Op.read("c3", "x", "2", 5, 6));
        assertThat(LinearizabilityChecker.check(history).linearizable()).isTrue();
    }

    @Test
    void flagsReadOfValueThatWasNeverTheLatest() {
        // 顺序写1然后2；读到1之后又有读到2——第一个读在两写都完成后仍读到1，违例。
        List<Op> history =
                List.of(
                        Op.write("c1", "x", "1", 0, 1),
                        Op.write("c1", "x", "2", 2, 3),
                        Op.read("c2", "x", "2", 4, 5),
                        Op.read("c3", "x", "1", 6, 7));
        assertThat(LinearizabilityChecker.check(history).linearizable()).isFalse();
    }

    // ---- 计数器模型（非幂等INCR）---------------------------------

    @Test
    void counterModelAcceptsConsecutiveIncrements() {
        List<Op> history =
                List.of(
                        Op.incr("c1", "n", "1", 0, 1),
                        Op.incr("c1", "n", "2", 2, 3),
                        Op.read("c2", "n", "2", 4, 5));
        assertThat(LinearizabilityChecker.check(history, LinearizabilityChecker.counterModel()).linearizable())
                .isTrue();
    }

    @Test
    void counterModelFlagsDoubleAppliedIncrement() {
        // 两次INCR却返回1和3（跳过2）——一个非幂等INCR被双重应用（如重试未去重）。无合法计数器线性化。
        List<Op> history =
                List.of(
                        Op.incr("c1", "n", "1", 0, 1),
                        Op.incr("c1", "n", "3", 2, 3));
        assertThat(LinearizabilityChecker.check(history, LinearizabilityChecker.counterModel()).linearizable())
                .as("双增的INCR应被标记为违例")
                .isFalse();
    }

    @Test
    void counterModelAcceptsConcurrentIncrementsInEitherOrder() {
        // 两个并发INCR返回1和2 + 读到2：存在合法顺序（读与最终值一致）。
        List<Op> history =
                List.of(
                        Op.incr("c1", "n", "1", 0, 5),
                        Op.incr("c2", "n", "2", 1, 6),
                        Op.read("c3", "n", "2", 7, 8));
        assertThat(LinearizabilityChecker.check(history, LinearizabilityChecker.counterModel()).linearizable())
                .isTrue();
    }

    @Test
    void counterModelFlagsLostIncrement() {
        // 三次顺序INCR（1,2,3都已完成）后读到2：丢了第三次自增 → 违例。
        List<Op> history =
                List.of(
                        Op.incr("c1", "n", "1", 0, 1),
                        Op.incr("c1", "n", "2", 2, 3),
                        Op.incr("c1", "n", "3", 4, 5),
                        Op.read("c2", "n", "2", 6, 7));
        assertThat(LinearizabilityChecker.check(history, LinearizabilityChecker.counterModel()).linearizable())
                .as("第3次incr完成后读到2 → 丢增违例")
                .isFalse();
    }
}
