package io.winstonsal.flink;

import java.io.Serializable;
import java.util.Optional;

/** Validates and parses pipe-delimited events of the form {@code id|type|amount}. */
public final class EventParser {

    private static final String FIELD_SEPARATOR = "\\|";

    private EventParser() {
    }

    /** Returns a human-readable rejection reason, or empty when the payload is valid. */
    public static Optional<String> validate(String payload) {
        if (payload == null || payload.isBlank()) {
            return Optional.of("empty payload");
        }
        String[] parts = payload.split(FIELD_SEPARATOR, -1);
        if (parts.length != 3) {
            return Optional.of("expected 3 fields separated by '|', got " + parts.length);
        }
        if (parts[0].isBlank()) {
            return Optional.of("missing event id");
        }
        if (parts[1].isBlank()) {
            return Optional.of("missing event type");
        }
        double amount;
        try {
            amount = Double.parseDouble(parts[2].trim());
        } catch (NumberFormatException e) {
            return Optional.of("amount is not a number: " + parts[2]);
        }
        if (!Double.isFinite(amount)) {
            return Optional.of("amount is not finite");
        }
        if (amount < 0) {
            return Optional.of("amount must be non-negative: " + amount);
        }
        return Optional.empty();
    }

    /** Parses a payload that already passed {@link #validate(String)}. */
    public static Event parse(String payload) {
        String[] parts = payload.split(FIELD_SEPARATOR, -1);
        return new Event(parts[0].trim(), parts[1].trim(), Double.parseDouble(parts[2].trim()));
    }

    public record Event(String id, String type, double amount) implements Serializable {
    }
}
