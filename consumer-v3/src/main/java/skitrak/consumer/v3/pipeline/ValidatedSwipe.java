package skitrak.consumer.v3.pipeline;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.TypeAdapter;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;

import java.io.IOException;
import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.regex.Pattern;

/** Immutable A2 payload with a case-sensitive event ID and the original JSON for the writer. */
public final class ValidatedSwipe {
    private static final TypeAdapter<JsonElement> JSON = new Gson().getAdapter(JsonElement.class);
    private static final Pattern UUID_SHAPE =
            Pattern.compile("[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}");
    private static final Pattern POSITIVE_ID = Pattern.compile("[0-9]+");
    private static final Pattern RESORT = Pattern.compile("[1-9]|10");
    private static final Pattern LIFT = Pattern.compile("[1-9]|[1-3][0-9]|40");
    private static final Pattern TIMESTAMP = Pattern.compile(
            "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                    + "(\\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})");

    private final String eventId;
    private final int resort;
    private final String day;
    private final String skier;
    private final String lift;
    private final int vertical;
    private final int rideTime;
    private final String timestamp;
    private final String json;

    private ValidatedSwipe(JsonObject fields, String json) {
        eventId = matching(fields, "eventId", UUID_SHAPE);
        resort = Integer.parseInt(matching(fields, "resortID", RESORT));
        day = positiveId(fields, "dayID");
        skier = positiveId(fields, "skierID");
        lift = matching(fields, "liftID", LIFT);
        vertical = number(fields, "vertical", 60, 400);
        rideTime = number(fields, "time", 1, 360);
        timestamp = matching(fields, "timestamp", TIMESTAMP);
        try {
            OffsetDateTime parsed = OffsetDateTime.parse(timestamp);
            if (parsed.getYear() == 0 || Math.abs(parsed.getOffset().getTotalSeconds()) >= 16 * 3600) {
                throw invalid("timestamp");
            }
        } catch (DateTimeParseException ex) {
            throw invalid("timestamp");
        }
        if (string(fields, "serverId").isBlank()) {
            throw invalid("serverId");
        }
        this.json = json;
    }

    public static ValidatedSwipe parse(int routedResort, byte[] body) {
        try {
            String json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
            JsonReader reader = new JsonReader(new StringReader(json));
            JsonElement parsed = JSON.read(reader);
            if (!parsed.isJsonObject() || reader.peek() != JsonToken.END_DOCUMENT) {
                throw invalid("message object");
            }
            // PostgreSQL jsonb rejects NUL and unpaired UTF-16 escapes even in extra fields.
            checkJsonStrings(parsed);
            ValidatedSwipe swipe = new ValidatedSwipe(parsed.getAsJsonObject(), json);
            if (routedResort != swipe.resort) {
                throw invalid("routed resort");
            }
            return swipe;
        } catch (IOException ex) {
            throw invalid("JSON or UTF-8");
        }
    }

    public String eventId() { return eventId; }
    public int resort() { return resort; }
    public String day() { return day; }
    public String skier() { return skier; }
    public String lift() { return lift; }
    public int vertical() { return vertical; }
    public int rideTime() { return rideTime; }
    public String timestamp() { return timestamp; }
    public String json() { return json; }

    boolean sameBusinessPayload(ValidatedSwipe other) {
        return resort == other.resort && day.equals(other.day) && skier.equals(other.skier)
                && lift.equals(other.lift) && vertical == other.vertical && rideTime == other.rideTime;
    }

    private static String string(JsonObject fields, String name) {
        JsonElement value = fields.get(name);
        if (!(value instanceof JsonPrimitive) || !value.getAsJsonPrimitive().isString()) {
            throw invalid(name);
        }
        return value.getAsString();
    }

    private static String matching(JsonObject fields, String name, Pattern pattern) {
        String value = string(fields, name);
        if (!pattern.matcher(value).matches()) {
            throw invalid(name);
        }
        return value;
    }

    private static String positiveId(JsonObject fields, String name) {
        String value = matching(fields, name, POSITIVE_ID);
        try {
            if (Integer.parseInt(value) > 0) {
                return value;
            }
        } catch (NumberFormatException ex) {
            throw invalid(name);
        }
        throw invalid(name);
    }

    private static int number(JsonObject fields, String name, int minimum, int maximum) {
        JsonElement value = fields.get(name);
        if (!(value instanceof JsonPrimitive) || !value.getAsJsonPrimitive().isNumber()) {
            throw invalid(name);
        }
        try {
            BigDecimal number = value.getAsBigDecimal();
            if (number.scale() <= 0 && number.compareTo(BigDecimal.valueOf(minimum)) >= 0
                    && number.compareTo(BigDecimal.valueOf(maximum)) <= 0) {
                return number.intValueExact();
            }
        } catch (NumberFormatException ex) {
            throw invalid(name);
        }
        throw invalid(name);
    }

    private static void checkJsonStrings(JsonElement root) {
        ArrayDeque<JsonElement> remaining = new ArrayDeque<>();
        remaining.add(root);
        while (!remaining.isEmpty()) {
            JsonElement value = remaining.removeFirst();
            if (value.isJsonObject()) {
                value.getAsJsonObject().entrySet().forEach(field -> {
                    checkString(field.getKey());
                    remaining.addLast(field.getValue());
                });
            } else if (value.isJsonArray()) {
                value.getAsJsonArray().forEach(remaining::addLast);
            } else if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()) {
                checkString(value.getAsString());
            }
        }
    }

    private static void checkString(String value) {
        for (int index = 0; index < value.length(); index++) {
            char unit = value.charAt(index);
            if (Character.isHighSurrogate(unit) && index + 1 < value.length()
                    && Character.isLowSurrogate(value.charAt(index + 1))) {
                index++;
            } else if (unit == 0 || Character.isSurrogate(unit)) {
                throw invalid("JSON string");
            }
        }
    }

    private static IllegalArgumentException invalid(String field) {
        return new IllegalArgumentException("Invalid " + field);
    }
}
