package dev.streamingplayground.starrocksonly;

import static dev.streamingplayground.starrocksonly.Usage.Measure.*;

import java.util.Arrays;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.stream.Collectors;

/** An immutable vector of additive increments and per-observation peaks. */
final class Usage {
    enum Measure {
        EVENT_COUNT, USAGE_UNITS, API_READ_EVENTS, API_WRITE_EVENTS, API_LIST_EVENTS, API_DELETE_EVENTS,
        API_CACHED_EVENTS, API_RETRIED_EVENTS, API_BATCH_EVENTS, API_PAGINATED_EVENTS,
        API_FILTERED_EVENTS, API_SORTED_EVENTS, API_COMPRESSED_EVENTS, API_PREMIUM_EVENTS,
        API_OVERAGE_EVENTS, API_SIGNED_EVENTS, API_IDEMPOTENT_EVENTS, API_ASYNC_EVENTS,
        API_EXPANDED_EVENTS, STORAGE_STANDARD_EVENTS, STORAGE_INFREQUENT_EVENTS, STORAGE_ARCHIVE_EVENTS,
        STORAGE_REPLICATED_EVENTS, STORAGE_ENCRYPTED_EVENTS, STORAGE_VERSIONED_EVENTS,
        STORAGE_SNAPSHOT_EVENTS, STORAGE_COMPRESSED_EVENTS, STORAGE_SHARED_EVENTS,
        STORAGE_RETENTION_LOCK_EVENTS, STORAGE_TEMPORARY_EVENTS, STORAGE_MULTIPART_EVENTS,
        STORAGE_PRIVATE_EVENTS, STORAGE_TAGGED_EVENTS, STORAGE_OVERAGE_EVENTS,
        STORAGE_CUSTOMER_KEY_EVENTS, STORAGE_BACKUP_EVENTS, TRANSFER_PUBLIC_EVENTS,
        TRANSFER_PRIVATE_EVENTS, TRANSFER_CROSS_REGION_EVENTS, TRANSFER_CACHED_EVENTS,
        TRANSFER_COMPRESSED_EVENTS, TRANSFER_ENCRYPTED_EVENTS, TRANSFER_RANGE_EVENTS,
        TRANSFER_RESUMED_EVENTS, TRANSFER_RETRIED_EVENTS, TRANSFER_STREAMING_EVENTS,
        TRANSFER_DOWNLOAD_EVENTS, TRANSFER_EXPORT_EVENTS, TRANSFER_SIGNED_EVENTS,
        TRANSFER_OVERAGE_EVENTS, TRANSFER_ACCELERATED_EVENTS, TRANSFER_CHUNKED_EVENTS, API_READ_REQUESTS,
        API_WRITE_REQUESTS, API_LIST_REQUESTS, API_DELETE_REQUESTS, API_REQUEST_BYTES,
        API_RESPONSE_BYTES, API_PROCESSING_MILLIS, API_CACHED_REQUESTS, API_RETRIES, API_ITEMS_READ,
        API_ITEMS_WRITTEN, API_ITEMS_DELETED, API_INCLUDED_REQUESTS, API_OVERAGE_REQUESTS,
        API_BATCH_REQUESTS, API_PREMIUM_REQUESTS, API_RESPONSE_ERRORS, STORAGE_STANDARD_BYTE_SECONDS,
        STORAGE_INFREQUENT_BYTE_SECONDS, STORAGE_ARCHIVE_BYTE_SECONDS, STORAGE_INCLUDED_BYTE_SECONDS,
        STORAGE_OVERAGE_BYTE_SECONDS, STORAGE_REPLICATED_BYTE_SECONDS, STORAGE_ENCRYPTED_BYTE_SECONDS,
        STORAGE_VERSIONED_BYTE_SECONDS, STORAGE_SNAPSHOT_BYTE_SECONDS, STORAGE_COMPRESSED_BYTE_SECONDS,
        STORAGE_SHARED_BYTE_SECONDS, STORAGE_LOCKED_BYTE_SECONDS, STORAGE_TEMPORARY_BYTE_SECONDS,
        STORAGE_MULTIPART_BYTE_SECONDS, STORAGE_BACKUP_BYTE_SECONDS, STORAGE_OBJECT_SECONDS,
        STORAGE_REPLICA_BYTE_SECONDS, TRANSFER_PUBLIC_BYTES, TRANSFER_PRIVATE_BYTES,
        TRANSFER_CROSS_REGION_BYTES, TRANSFER_CACHED_BYTES, TRANSFER_ORIGIN_BYTES,
        TRANSFER_INCLUDED_BYTES, TRANSFER_OVERAGE_BYTES, TRANSFER_DOWNLOAD_BYTES,
        TRANSFER_STREAMING_BYTES, TRANSFER_EXPORT_BYTES, TRANSFER_RESUMED_BYTES, TRANSFER_RETRY_BYTES,
        TRANSFER_ENCRYPTED_BYTES, TRANSFER_COMPRESSED_BYTES, TRANSFER_DURATION_MILLIS, TRANSFER_SEGMENTS,
        MAX_USAGE_UNITS, MAX_ROUND_TRIP_MS, MAX_QUEUE_DEPTH;
    }

    // The Python adapter passes the column order from the read-only usage YAML at startup.
    static final String COLUMNS = Arrays.stream(Measure.values())
            .map(m -> m.name().toLowerCase(Locale.ROOT)).collect(Collectors.joining(","));
    private static final int WIDTH = Measure.values().length;
    private final long[] values;

    private Usage(long[] values) {
        this.values = values;
    }

    static Usage sample(String meter, SplittableRandom random, double density) {
        Draw draw = new Draw(random, density);
        long units = switch (meter) {
            case "api_requests" -> draw.api();
            case "storage_byte_seconds" -> draw.storage();
            case "egress_bytes" -> draw.transfer();
            default -> {
                if (!meter.startsWith("probe_")) throw new IllegalArgumentException(meter);
                yield 1;
            }
        };
        draw.set(EVENT_COUNT, 1);
        draw.set(USAGE_UNITS, units);
        draw.set(MAX_USAGE_UNITS, units);
        return new Usage(draw.values);
    }

    Usage plus(Usage other) {
        var result = new long[WIDTH];
        for (int i = 0; i < WIDTH; i++) {
            result[i] = i < MAX_USAGE_UNITS.ordinal()
                    ? Math.addExact(values[i], other.values[i]) : Math.max(values[i], other.values[i]);
        }
        return new Usage(result);
    }

    void appendTo(StringBuilder line) {
        for (long value : values) line.append(',').append(value);
    }

    /** Build a single meter's retained fields. Other meters stay zero. */
    private static final class Draw {
        private final long[] values = new long[WIDTH];
        private final SplittableRandom random;
        private final double density;

        Draw(SplittableRandom random, double density) {
            this.random = random;
            this.density = density;
        }

        boolean optional() {
            return random.nextDouble() < density;
        }

        void set(Measure field, long value) {
            values[field.ordinal()] = value;
        }

        void flag(Measure field, boolean active) {
            if (active) set(field, 1);
        }

        void category(Measure flag, Measure count, long amount) {
            set(flag, 1);
            set(count, amount);
        }

        long api() {
            int calls = random.nextInt(1, 51);
            int op = random.nextInt(10);
            boolean read = op >= 3;
            switch (op) {
                case 0 -> category(API_DELETE_EVENTS, API_DELETE_REQUESTS, calls);
                case 1, 2 -> category(API_WRITE_EVENTS, API_WRITE_REQUESTS, calls);
                case 3, 4 -> {
                    category(API_LIST_EVENTS, API_LIST_REQUESTS, calls);
                    flag(API_PAGINATED_EVENTS, optional());
                    flag(API_FILTERED_EVENTS, optional());
                    flag(API_SORTED_EVENTS, optional());
                }
                default -> category(API_READ_EVENTS, API_READ_REQUESTS, calls);
            }
            if (read) {
                set(API_ITEMS_READ, op < 5 ? calls * random.nextInt(1, 101) : calls);
                flag(API_EXPANDED_EVENTS, optional());
            } else {
                set(op == 0 ? API_ITEMS_DELETED : API_ITEMS_WRITTEN, calls);
                flag(API_ASYNC_EVENTS, op != 0 && optional());
            }
            boolean cached = read && optional();
            if (cached) category(API_CACHED_EVENTS, API_CACHED_REQUESTS, calls);
            boolean idempotent = read || op == 0 || optional();
            flag(API_IDEMPOTENT_EVENTS, idempotent);
            if (idempotent && random.nextDouble() < density / 4) {
                int retries = random.nextInt(1, calls + 1);
                category(API_RETRIED_EVENTS, API_RETRIES, retries);
                set(API_RESPONSE_ERRORS, retries);
            }
            if (calls > 1) category(API_BATCH_EVENTS, API_BATCH_REQUESTS, calls);
            if (optional()) category(API_PREMIUM_EVENTS, API_PREMIUM_REQUESTS, calls);
            if (optional()) category(API_OVERAGE_EVENTS, API_OVERAGE_REQUESTS, calls);
            else set(API_INCLUDED_REQUESTS, calls);
            flag(API_SIGNED_EVENTS, optional());
            flag(API_COMPRESSED_EVENTS, op != 0 && optional());
            set(API_REQUEST_BYTES, calls * random.nextInt(100, 2048));
            set(API_RESPONSE_BYTES, calls * random.nextInt(128, 16384));
            int latency = random.nextInt(5, cached ? 25 : 351);
            set(MAX_ROUND_TRIP_MS, latency);
            set(API_PROCESSING_MILLIS, calls * random.nextInt(1, latency));
            if (optional()) set(MAX_QUEUE_DEPTH, random.nextInt(1, 65));
            return calls;
        }

        long storage() {
            long bytes = random.nextInt(1, 65537) * 1024L;
            long units = bytes * 60;
            set(STORAGE_OBJECT_SECONDS, 60);
            switch (random.nextInt(10)) {
                case 0 -> category(STORAGE_ARCHIVE_EVENTS, STORAGE_ARCHIVE_BYTE_SECONDS, units);
                case 1, 2 -> category(STORAGE_INFREQUENT_EVENTS, STORAGE_INFREQUENT_BYTE_SECONDS, units);
                default -> category(STORAGE_STANDARD_EVENTS, STORAGE_STANDARD_BYTE_SECONDS, units);
            }
            if (optional()) category(STORAGE_OVERAGE_EVENTS, STORAGE_OVERAGE_BYTE_SECONDS, units);
            else set(STORAGE_INCLUDED_BYTE_SECONDS, units);
            if (optional()) {
                category(STORAGE_REPLICATED_EVENTS, STORAGE_REPLICATED_BYTE_SECONDS, units);
                set(STORAGE_REPLICA_BYTE_SECONDS, 2 * units);
            }
            category(STORAGE_ENCRYPTED_EVENTS, STORAGE_ENCRYPTED_BYTE_SECONDS, units);
            if (optional()) category(STORAGE_VERSIONED_EVENTS, STORAGE_VERSIONED_BYTE_SECONDS, units);
            if (optional()) category(STORAGE_SNAPSHOT_EVENTS, STORAGE_SNAPSHOT_BYTE_SECONDS, units);
            if (optional()) category(STORAGE_COMPRESSED_EVENTS, STORAGE_COMPRESSED_BYTE_SECONDS, units);
            if (optional()) category(STORAGE_SHARED_EVENTS, STORAGE_SHARED_BYTE_SECONDS, units);
            else flag(STORAGE_PRIVATE_EVENTS, true);
            boolean locked = optional();
            boolean temporary = !locked && optional();
            if (locked) category(STORAGE_RETENTION_LOCK_EVENTS, STORAGE_LOCKED_BYTE_SECONDS, units);
            if (temporary) category(STORAGE_TEMPORARY_EVENTS, STORAGE_TEMPORARY_BYTE_SECONDS, units);
            if (bytes > 8 * 1024 * 1024 && optional()) {
                category(STORAGE_MULTIPART_EVENTS, STORAGE_MULTIPART_BYTE_SECONDS, units);
            }
            flag(STORAGE_TAGGED_EVENTS, optional());
            if (!temporary && optional()) category(STORAGE_BACKUP_EVENTS, STORAGE_BACKUP_BYTE_SECONDS, units);
            return units;
        }

        long transfer() {
            int size = random.nextInt(4096, 64 * 1024 * 1024);
            boolean range = optional();
            flag(TRANSFER_RANGE_EVENTS, range);
            int original = range ? size - random.nextInt(1, size / 2) : size;
            boolean compressed = optional();
            long bytes = compressed ? original / 2 : original;
            if (compressed) category(TRANSFER_COMPRESSED_EVENTS, TRANSFER_COMPRESSED_BYTES, bytes);
            if (range && random.nextBoolean()) category(TRANSFER_RESUMED_EVENTS, TRANSFER_RESUMED_BYTES, bytes);
            category(TRANSFER_ENCRYPTED_EVENTS, TRANSFER_ENCRYPTED_BYTES, bytes);
            if (optional()) category(TRANSFER_PRIVATE_EVENTS, TRANSFER_PRIVATE_BYTES, bytes);
            else category(TRANSFER_PUBLIC_EVENTS, TRANSFER_PUBLIC_BYTES, bytes);
            if (optional()) category(TRANSFER_CROSS_REGION_EVENTS, TRANSFER_CROSS_REGION_BYTES, bytes);
            if (optional()) category(TRANSFER_CACHED_EVENTS, TRANSFER_CACHED_BYTES, bytes);
            else set(TRANSFER_ORIGIN_BYTES, bytes);
            if (optional()) category(TRANSFER_OVERAGE_EVENTS, TRANSFER_OVERAGE_BYTES, bytes);
            else set(TRANSFER_INCLUDED_BYTES, bytes);
            switch (random.nextInt(3)) {
                case 0 -> category(TRANSFER_DOWNLOAD_EVENTS, TRANSFER_DOWNLOAD_BYTES, bytes);
                case 1 -> category(TRANSFER_STREAMING_EVENTS, TRANSFER_STREAMING_BYTES, bytes);
                default -> category(TRANSFER_EXPORT_EVENTS, TRANSFER_EXPORT_BYTES, bytes);
            }
            flag(TRANSFER_SIGNED_EVENTS, optional());
            boolean accelerated = optional();
            flag(TRANSFER_ACCELERATED_EVENTS, accelerated);
            set(TRANSFER_DURATION_MILLIS, random.nextInt(5, 101) +
                    Math.ceilDiv(8 * bytes, accelerated ? 1_000_000L : 100_000L));
            if (random.nextDouble() < density / 4) {
                category(TRANSFER_RETRIED_EVENTS, TRANSFER_RETRY_BYTES, bytes * random.nextInt(1, 4));
            }
            flag(TRANSFER_CHUNKED_EVENTS, bytes > 262144);
            set(TRANSFER_SEGMENTS, Math.ceilDiv(bytes, 262144L));
            return bytes;
        }
    }
}
