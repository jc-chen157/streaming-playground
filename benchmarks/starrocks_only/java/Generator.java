package dev.streamingplayground.starrocksonly;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.zip.GZIPOutputStream;

/** Offline deterministic CSV producer. All times are UTC, all numeric fields are integral. */
public final class Generator {
    private static final List<String> METERS = List.of("api_requests", "egress_bytes", "storage_byte_seconds");
    private static final List<String> REGIONS = List.of("us-east", "eu-west", "ap-south", "ca-central");
    private static final List<String> CHANNELS = List.of("organic", "referral", "partner", "paid");
    private static final long SIGNUP_START = Instant.parse("2018-01-01T00:00:00Z").toEpochMilli();

    private record User(int company, int organization, int user) {
        long identity() {
            return company * 0x9e3779b97f4a7c15L ^ organization * 0xbf58476d1ce4e5b9L ^ user;
        }

        String signup() {
            var rng = new SplittableRandom(identity());
            return (SIGNUP_START + rng.nextLong(365 * 86_400_000L)) + "," +
                    REGIONS.get(rng.nextInt(REGIONS.size())) + "," + CHANNELS.get(rng.nextInt(CHANNELS.size()));
        }
    }

    private record Key(User owner, String meter) {
        static final Comparator<Key> ORDER = Comparator.comparingInt((Key k) -> k.owner.company)
                .thenComparingInt(k -> k.owner.organization).thenComparingInt(k -> k.owner.user)
                .thenComparing(Key::meter);

        String prefix() {
            return owner.company + "," + owner.organization + "," + owner.user + "," + meter + ",";
        }

        Usage sample(long seed, long epochHour, long ordinal, double density) {
            long hash = seed ^ owner.identity() ^ (meter.hashCode() * 0x94d049bb133111ebL);
            var draw = new SplittableRandom(hash + epochHour * 0xbf58476d1ce4e5b9L + ordinal * 0xd1342543de82ef95L);
            return Usage.sample(meter, draw, density);
        }
    }

    private record Shard(Path directory, LocalDate day, int company, int organization,
                         int firstUser, int lastUser, int hours) {
        static Shard parse(Path stage, String line) {
            String[] args = line.split("\t");
            return new Shard(stage.resolve(args[0]), LocalDate.parse(args[1]),
                    Integer.parseInt(args[2]), Integer.parseInt(args[3]), Integer.parseInt(args[4]),
                    Integer.parseInt(args[5]), Integer.parseInt(args[6]));
        }
    }

    private static BufferedWriter csv(Path dir, String grain) throws IOException {
        var output = Files.newOutputStream(dir.resolve(grain + ".csv.gz"));
        return new BufferedWriter(new OutputStreamWriter(new GZIPOutputStream(output, 65536),
                StandardCharsets.US_ASCII), 65536);
    }

    private static void row(BufferedWriter out, String prefix, String bucket, String signup, Usage usage)
            throws IOException {
        var line = new StringBuilder(512).append(prefix).append(bucket).append(',').append(signup);
        usage.appendTo(line);
        out.write(line.append('\n').toString());
    }

    private static String hour(LocalDate day, int hour) {
        return day + (hour < 10 ? " 0" : " ") + hour + ":00:00";
    }

    private static void prepare(Shard shard, long seed, double density, int count) throws IOException {
        long midnight = shard.day.toEpochDay() * 24;
        String[] buckets = new String[shard.hours];
        for (int h = 0; h < shard.hours; h++) buckets[h] = shard.day + "," + hour(shard.day, h);
        Files.createDirectory(shard.directory);
        try (var hourly = csv(shard.directory, "hourly"); var daily = csv(shard.directory, "daily")) {
            for (int user = shard.firstUser; user <= shard.lastUser; user++) {
                var owner = new User(shard.company, shard.organization, user);
                String signup = owner.signup();
                for (String meter : METERS) {
                    var key = new Key(owner, meter);
                    String prefix = key.prefix();
                    Usage day = null;
                    for (int h = 0; h < shard.hours; h++) {
                        Usage value = key.sample(seed, midnight + h, 0, density);
                        for (int i = 1; i < count; i++) {
                            value = value.plus(key.sample(seed, midnight + h, i, density));
                        }
                        row(hourly, prefix, buckets[h], signup, value);
                        day = day == null ? value : day.plus(value);
                    }
                    row(daily, prefix, hour(shard.day, 0), signup, day);
                }
            }
        }
    }

    private static void history(Path stage, long seed, double density, int count, int workers) throws Exception {
        try (var pool = Executors.newFixedThreadPool(workers)) {
            var tasks = new ArrayList<Future<String>>();
            for (String line : Files.readAllLines(stage.resolve("shards.tsv"))) {
                Shard shard = Shard.parse(stage, line);
                tasks.add(pool.submit(() -> {
                    prepare(shard, seed, density, count);
                    return shard.directory.getFileName().toString();
                }));
            }
            for (var task : tasks) System.out.println(task.get());
        }
    }

    private record Trace(LocalDate day, int companies, int organizations, int users, int rate, int batchSeconds,
                         int durationSeconds, int probeSeconds, boolean priorDayFixture) {
        Key key(long seed, long index) {
            if (index % ((long) rate * probeSeconds) == 0) {
                return new Key(new User(1, 1, 1), "probe_" + index / rate);
            }
            var rng = new SplittableRandom(seed + index * 0x9e3779b97f4a7c15L);
            return new Key(new User(1 + rng.nextInt(companies), 1 + rng.nextInt(organizations),
                    1 + rng.nextInt(users)), METERS.get(rng.nextInt(METERS.size())));
        }

        void write(Path stage, long seed, double density) throws IOException {
            for (int start = 0; start < durationSeconds; start += batchSeconds) {
                int release = Math.min(start + batchSeconds, durationSeconds);
                Path dir = Files.createDirectory(stage.resolve(Integer.toString(start / batchSeconds)));
                var partitions = new TreeMap<LocalDate, TreeMap<Key, Usage>>();
                try (var raw = csv(dir, "raw")) {
                    for (long index = (long) start * rate; index < (long) release * rate; index++) {
                        Key key = key(seed, index);
                        // Qualification only. The first non-probe corrects a previously loaded hour.
                        LocalDate date = priorDayFixture && index == 1 ? day.minusDays(1) : day;
                        long epochHour = date.toEpochDay() * 24 + 23;
                        var observation = key.sample(seed, epochHour, index, density);
                        long occurredAt = epochHour * 3_600_000L + index * 1000L / rate;
                        row(raw, key.prefix(), Long.toString(occurredAt), key.owner.signup(), observation);
                        partitions.computeIfAbsent(date, ignored -> new TreeMap<>(Key.ORDER))
                                .merge(key, observation, Usage::plus);
                    }
                }
                // Each date has one event-time bucket at 23:00 UTC.
                try (var hourly = csv(dir, "hourly"); var daily = csv(dir, "daily")) {
                    for (var partition : partitions.entrySet()) {
                        LocalDate date = partition.getKey();
                        for (var item : partition.getValue().entrySet()) {
                            String prefix = item.getKey().prefix();
                            String signup = item.getKey().owner.signup();
                            row(hourly, prefix, date + "," + hour(date, 23), signup, item.getValue());
                            row(daily, prefix, hour(date, 0), signup, item.getValue());
                        }
                    }
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Path stage = Path.of(args[1]);
        if (!Usage.COLUMNS.equals(Files.readString(stage.resolve("columns.csv")).strip())) {
            throw new IllegalArgumentException("Usage measures do not match the ordered YAML schema");
        }
        long seed = Long.parseLong(args[2]);
        double density = Double.parseDouble(args[3]);
        switch (args[0]) {
            case "history" -> history(stage, seed, density, Integer.parseInt(args[4]), Integer.parseInt(args[5]));
            case "live" -> new Trace(LocalDate.parse(args[4]), Integer.parseInt(args[5]), Integer.parseInt(args[6]),
                    Integer.parseInt(args[7]), Integer.parseInt(args[8]), Integer.parseInt(args[9]),
                    Integer.parseInt(args[10]), Integer.parseInt(args[11]), Boolean.parseBoolean(args[12]))
                    .write(stage, seed, density);
            default -> throw new IllegalArgumentException("Expected history or live");
        }
    }
}
