package protocol;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

public final class ProtocolConstants {
    public static final String DELIMITER = "|";
    public static final String LINE_TERMINATOR = "\n";
    public static final Charset WIRE_CHARSET = StandardCharsets.UTF_8;

    private ProtocolConstants() {
    }
}
