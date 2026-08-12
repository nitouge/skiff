package io.github.nitouge.skiff.server.admin;

/**
 * 极简手写JSON写入器:仅覆盖admin接口需要的对象/字符串/数字/null/原始场景。
 * 依赖少(不引Jackson)→ 编译快、零传递依赖;不承担通用序列化职责。
 *
 * <p>使用约束:
 * <ul>
 *   <li>每个顶层对象经 {@link #startObject()} / {@link #endObject()}</li>
 *   <li>字段顺序由调用方控制</li>
 *   <li>字符串经 {@link #string(String)} 自动转义控制字符/双引号/反斜杠</li>
 *   <li>{@link #stringArrayField(String, Iterable)} 用于对象字面量(如嵌套对象、布尔、数字字面量)</li>
 * </ul>
 */
public final class AdminJson {

    private final StringBuilder sb = new StringBuilder(256);
    private boolean firstField = true; // 跟踪"是否是第一个字段"以决定是否插入逗号

    public AdminJson startObject() {
        sb.append('{');
        firstField = true;
        return this;
    }

    public AdminJson endObject() {
        sb.append('}');
        firstField = false; // 闭合后回到"非字段"上下文(供外层再插入逗号)
        return this;
    }

    public AdminJson field(String name, String value) {
        if (value == null) {
            return nullField(name);
        }
        separator();
        string(name);
        sb.append(':');
        string(value);
        return this;
    }

    public AdminJson nullField(String name) {
        separator();
        string(name);
        sb.append(':').append("null");
        return this;
    }

    public AdminJson numberField(String name, long value) {
        separator();
        string(name);
        sb.append(':').append(value);
        return this;
    }

    public AdminJson rawField(String name, String rawJson) {
        separator();
        string(name);
        sb.append(':');
        sb.append(rawJson);
        return this;
    }

    /** raw JSON对象字面量,例如 {@code "[\"n1\",\"n2\"]"};调用方须自己保证合法。 */
    public AdminJson stringArrayField(String name, Iterable<String> values) {
        separator();
        string(name);
        sb.append(':').append('[');
        boolean first = true;
        for (String v : values) {
            if (!first) {
                sb.append(',');
            }
            string(v);
            first = false;
        }
        sb.append(']');
        return this;
    }

    public AdminJson string(String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                case '\b':
                    sb.append("\\b");
                    break;
                case '\f':
                    sb.append("\\f");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
        return this;
    }

    private void separator() {
        if (!firstField) {
            sb.append(',');
        }
        firstField = false;
    }

    public String toJson() {
        return sb.toString();
    }
}
