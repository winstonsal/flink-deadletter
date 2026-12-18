import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * Filters dead-letter JSON lines and prints the original payloads so they can
 * be produced back into the raw events topic.
 *
 * <pre>
 *   java DeadLetterReplayer.java [--reason substring] < events.deadletter.jsonl
 * </pre>
 */
public class DeadLetterReplayer {

    public static void main(String[] args) throws IOException {
        String reasonFilter = null;
        for (int i = 0; i < args.length; i++) {
            if ("--reason".equals(args[i]) && i + 1 < args.length) {
                reasonFilter = args[++i].toLowerCase();
            } else if ("--help".equals(args[i]) || "-h".equals(args[i])) {
                System.out.println("usage: java DeadLetterReplayer.java [--reason substring]");
                return;
            } else {
                System.err.println("unknown argument: " + args[i]);
                System.exit(2);
            }
        }

        long seen = 0;
        long matched = 0;
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                seen++;
                String reason = extractString(line, "reason");
                String payload = extractString(line, "payload");
                if (reason == null || payload == null) {
                    System.err.println("skipping line without reason/payload: " + line);
                    continue;
                }
                if (reasonFilter == null || reason.toLowerCase().contains(reasonFilter)) {
                    matched++;
                    System.out.println(payload);
                }
            }
        }
        System.err.printf("scanned %d dead letters, matched %d%n", seen, matched);
    }

    /** Minimal extractor for top-level string fields emitted by DeadLetter#toJsonLine. */
    static String extractString(String json, String field) {
        String needle = "\"" + field + "\":";
        int start = json.indexOf(needle);
        if (start < 0) {
            return null;
        }
        int i = start + needle.length();
        while (i < json.length() && Character.isWhitespace(json.charAt(i))) {
            i++;
        }
        if (i >= json.length() || json.charAt(i) != '"') {
            return null;
        }
        i++;
        StringBuilder out = new StringBuilder();
        while (i < json.length()) {
            char c = json.charAt(i++);
            if (c == '"') {
                return out.toString();
            }
            if (c != '\\') {
                out.append(c);
                continue;
            }
            if (i >= json.length()) {
                return null;
            }
            char esc = json.charAt(i++);
            switch (esc) {
                case '"' -> out.append('"');
                case '\\' -> out.append('\\');
                case '/' -> out.append('/');
                case 'n' -> out.append('\n');
                case 'r' -> out.append('\r');
                case 't' -> out.append('\t');
                case 'b' -> out.append('\b');
                case 'f' -> out.append('\f');
                case 'u' -> {
                    if (i + 4 > json.length()) {
                        return null;
                    }
                    out.append((char) Integer.parseInt(json.substring(i, i + 4), 16));
                    i += 4;
                }
                default -> out.append(esc);
            }
        }
        return null;
    }
}
