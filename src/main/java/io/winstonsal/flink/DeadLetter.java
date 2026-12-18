package io.winstonsal.flink;

import java.io.Serializable;

/** A rejected record together with the reason it left the main stream. */
public record DeadLetter(String key, String payload, String reason, long failedAtMillis)
        implements Serializable {

    public String toJsonLine() {
        return "{"
                + "\"key\":" + quote(key) + ","
                + "\"payload\":" + quote(payload) + ","
                + "\"reason\":" + quote(reason) + ","
                + "\"failedAtMillis\":" + failedAtMillis
                + "}";
    }

    private static String quote(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder out = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }
}
