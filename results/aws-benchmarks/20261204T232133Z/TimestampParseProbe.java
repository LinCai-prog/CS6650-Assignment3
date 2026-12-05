import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;

class TimestampParseProbe {
    public static void main(String[] args) {
        for (String input : args) {
            String decoded = URLDecoder.decode(input, StandardCharsets.UTF_8);
            try {
                System.out.printf("encoded=%s decoded=%s parsed=%s%n", input, decoded, Instant.parse(decoded));
            } catch (DateTimeParseException error) {
                System.out.printf("encoded=%s decoded=%s rejected-at=%d%n", input, decoded, error.getErrorIndex());
            }
        }
    }
}
