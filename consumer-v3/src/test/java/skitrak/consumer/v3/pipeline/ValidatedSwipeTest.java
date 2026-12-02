package skitrak.consumer.v3.pipeline;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.*;

class ValidatedSwipeTest {
    @Test
    void keepsCaseSensitiveIdentityBusinessFieldsAndOriginalPayload() {
        byte[] body = replace(message(1, 1), id(1), id(1).toUpperCase(Locale.ROOT));
        ValidatedSwipe swipe = ValidatedSwipe.parse(1, body);
        assertEquals(id(1).toUpperCase(Locale.ROOT), swipe.eventId());
        assertEquals(1, swipe.resort());
        assertEquals("017", swipe.day());
        assertEquals("42", swipe.skier());
        assertEquals("24", swipe.lift());
        assertEquals(200, swipe.vertical());
        assertEquals(10, swipe.rideTime());
        assertEquals(new String(body, StandardCharsets.UTF_8), swipe.json());
    }

    @Test
    void rejectsInvalidMessagesBeforeAdmission() {
        byte[] body = message(1, 1);
        assertThrows(IllegalArgumentException.class, () -> ValidatedSwipe.parse(2, body));
        assertThrows(IllegalArgumentException.class, () -> ValidatedSwipe.parse(1, new byte[] {(byte) 0xc3}));
        assertThrows(IllegalArgumentException.class, () -> ValidatedSwipe.parse(1, "{}".getBytes(StandardCharsets.UTF_8)));
        assertThrows(IllegalArgumentException.class, () -> ValidatedSwipe.parse(1, new byte[0]));
        reject(body, id(1), "not-a-uuid");
        reject(body, "\"resortID\":\"1\"", "\"resortID\":1");
        reject(body, "\"017\"", "\"0\"");
        reject(body, "\"42\"", "\"2147483648\"");
        reject(body, "\"24\"", "\"41\"");
        reject(body, ":200", ":\"200\"");
        reject(body, ":200", ":200.0");
        reject(body, ":200", ":59");
        reject(body, ":10,", ":361,");
        reject(body, "01-17T", "02-30T");
        reject(body, "05Z", "05");
        reject(body, "synthetic-stage2", " ");
        reject(body, "synthetic-stage2", "\\u0000");
        reject(body, "\"resortID\"", "resortID");
        reject(body, "{", "/*comment*/{");
        reject(body, "}", "} {}");
    }

    private void reject(byte[] body, String target, String invalid) {
        assertThrows(IllegalArgumentException.class, () -> ValidatedSwipe.parse(1, replace(body, target, invalid)),
                target + " -> " + invalid);
    }
}
