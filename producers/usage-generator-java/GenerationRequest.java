package dev.streamingplayground.usage;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;

/** Interactive limits keep one accidental submission bounded. The CLI owns replay and fault fixtures. */
public record GenerationRequest(int count, int rate, String meter, long seed, Distribution distribution,
                                int companies, int organizations, int users, int density) {
    public enum Distribution { UNIFORM, HOT }

    public GenerationRequest {
        if (count < 1 || count > 10_000_000 || rate < 1 || rate > 10_000 ||
                seed < 0 || seed > Integer.MAX_VALUE || distribution == null || meter == null ||
                !(meter.equals("mixed") || UsageMeter.IDS.contains(meter)) ||
                companies < 1 || companies > 10_000 || organizations < 1 || organizations > 10_000 ||
                users < 1 || users > 1_000_000 || density < 0 || density > 100) {
            throw new IllegalArgumentException("Invalid generator settings");
        }
    }

    Scenario scenario(int partitions, Instant now) {
        return new Scenario(seed, now.truncatedTo(ChronoUnit.DAYS).minus(1, ChronoUnit.DAYS), companies, organizations, users,
                meter.equals("mixed") ? UsageMeter.IDS : List.of(meter), partitions, distribution.name().toLowerCase(Locale.ROOT),
                density / 100.0, rate, count, "live", "generated", 0, 0, 1);
    }
}
