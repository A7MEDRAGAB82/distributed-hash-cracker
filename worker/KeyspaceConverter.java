package worker;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

public final class KeyspaceConverter {
    public static final String DEFAULT_CHARSET = "abcdefghijklmnopqrstuvwxyz0123456789";
    public static final int SHA256_BYTE_LENGTH = 32;
    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

    private KeyspaceConverter() {
    }

    public static String indexToString(long index, int length, String charset) {
        validateParameters(index, length, charset);

        int base = charset.length();
        char[] result = new char[length];
        long remaining = index;

        for (int pos = length - 1; pos >= 0; pos--) {
            result[pos] = charset.charAt((int) (remaining % base));
            remaining /= base;
        }

        if (remaining != 0) {
            throw new IllegalArgumentException(
                    "Index " + index + " exceeds keyspace size for length " + length + " and charset size " + base);
        }

        return new String(result);
    }

    public static void writeIndexToAsciiBytes(long index, int length, byte[] charsetBytes, byte[] outBuffer) {
        int base = charsetBytes.length;
        long remaining = index;

        for (int pos = length - 1; pos >= 0; pos--) {
            outBuffer[pos] = charsetBytes[(int) (remaining % base)];
            remaining /= base;
        }
    }

    public static void writeIndexToChars(long index, int length, char[] charsetChars, char[] outBuffer) {
        int base = charsetChars.length;
        long remaining = index;

        for (int pos = length - 1; pos >= 0; pos--) {
            outBuffer[pos] = charsetChars[(int) (remaining % base)];
            remaining /= base;
        }
    }

    public static boolean isAsciiCharset(String charset) {
        for (int i = 0; i < charset.length(); i++) {
            if (charset.charAt(i) >= 128) {
                return false;
            }
        }
        return true;
    }

    public static long totalKeyspace(int length, String charset) {
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset must not be null or empty.");
        }
        if (length <= 0) {
            throw new IllegalArgumentException("Length must be greater than 0.");
        }

        long base = charset.length();
        long total = 1L;
        for (int i = 0; i < length; i++) {
            total = Math.multiplyExact(total, base);
        }
        return total;
    }

    public static void validateIndexInBounds(long index, int length, String charset) {
        validateParameters(index, length, charset);
        int base = charset.length();
        long remaining = index;
        for (int i = 0; i < length; i++) {
            remaining /= base;
        }
        if (remaining != 0) {
            throw new IllegalArgumentException(
                    "Index " + index + " exceeds keyspace size for length " + length + " and charset size " + base);
        }
    }

    public static byte[] hexToBytes(String hex) {
        if (hex == null || hex.isEmpty()) {
            throw new IllegalArgumentException("Hex string must not be null or empty.");
        }
        String trimmed = hex.trim();
        if ((trimmed.length() & 1) != 0) {
            throw new IllegalArgumentException("Hex string must have an even length: " + trimmed.length());
        }

        int byteCount = trimmed.length() / 2;
        byte[] bytes = new byte[byteCount];
        for (int i = 0; i < byteCount; i++) {
            int high = Character.digit(trimmed.charAt(i * 2), 16);
            int low = Character.digit(trimmed.charAt(i * 2 + 1), 16);
            if (high == -1 || low == -1) {
                throw new IllegalArgumentException("Invalid hexadecimal character in: " + hex);
            }
            bytes[i] = (byte) ((high << 4) | low);
        }
        return bytes;
    }

    public static byte[] sha256HexToBytes(String hex) {
        byte[] bytes = hexToBytes(hex);
        if (bytes.length != SHA256_BYTE_LENGTH) {
            throw new IllegalArgumentException(
                    "SHA-256 hash must decode to exactly " + SHA256_BYTE_LENGTH + " bytes, got " + bytes.length);
        }
        return bytes;
    }

    public static String bytesToHex(byte[] bytes) {
        if (bytes == null) {
            throw new IllegalArgumentException("Byte array must not be null.");
        }
        char[] chars = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int value = bytes[i] & 0xFF;
            chars[i * 2] = HEX_DIGITS[value >>> 4];
            chars[i * 2 + 1] = HEX_DIGITS[value & 0x0F];
        }
        return new String(chars);
    }

    public static byte[] sha256(String input) {
        if (input == null) {
            throw new IllegalArgumentException("Input must not be null.");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return digest.digest(input.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable in this JVM.", e);
        }
    }

    public static String sha256Hex(String input) {
        return bytesToHex(sha256(input));
    }

    private static void validateParameters(long index, int length, String charset) {
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset must not be null or empty.");
        }
        if (length <= 0) {
            throw new IllegalArgumentException("Length must be greater than 0.");
        }
        if (index < 0) {
            throw new IllegalArgumentException("Index must not be negative: " + index);
        }
    }
}
