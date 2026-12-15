package dev.streamingplayground.starrocks;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

/** Fixed-rate release on a monotonic clock. Each live destination has its own bounded serial queue. */
public final class StreamWriter {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_BYTES = 128 * 1024 * 1024;

    record Shard(String path, String sha256, String plain_sha256, int plain_bytes) {}
    record Load(String grain, String phase, int sequence, long release_ms, String label,
                long rows, long logical_count, int bytes, List<Shard> files) {}
    record Plan(int port, String database, Map<String, String> columns, int workers,
                boolean live, int timeout_s, List<Load> loads, boolean versioned) {}

    private static long nanos() {
        Instant t = Instant.now();
        return t.getEpochSecond() * 1_000_000_000L + t.getNano();
    }

    private static byte[] payload(Load load) throws Exception {
        if (load.bytes() <= 0 || load.bytes() > MAX_BYTES) throw new IOException("Invalid bundle size");
        byte[] bytes = new byte[load.bytes()];
        int pos = 0;
        for (Shard file : load.files()) {
            var compressed = MessageDigest.getInstance("SHA-256");
            try (var stream = new DigestInputStream(Files.newInputStream(Path.of(file.path())), compressed);
                 var gzip = new GZIPInputStream(stream, 65536)) {
                int n = gzip.readNBytes(bytes, pos, file.plain_bytes());
                if (n != file.plain_bytes() || gzip.read() != -1 || bytes[pos+n-1] != '\n') {
                    throw new IOException("Invalid CSV length or missing newline in " + file.path());
                }
                var plain = MessageDigest.getInstance("SHA-256");
                plain.update(bytes, pos, n);
                if (!HexFormat.of().formatHex(plain.digest()).equals(file.plain_sha256())
                        || !HexFormat.of().formatHex(compressed.digest()).equals(file.sha256())) {
                    throw new IOException("Shard checksum mismatch: " + file.path());
                }
                pos += n;
            }
        }
        if (pos != bytes.length) throw new IOException("Wrong bundle size");
        return bytes;
    }

    private static void send(HttpClient client, Plan plan, Load load, long due, int depth) {
        Map<String, Object> receipt = new LinkedHashMap<>();
        receipt.put("phase", load.phase());
        receipt.put("grain", load.grain());
        receipt.put("sequence", load.sequence());
        receipt.put("label", load.label());
        receipt.put("rows", load.rows());
        receipt.put("bytes", load.bytes());
        receipt.put("logical_count", load.logical_count());
        receipt.put("queue_depth", depth);
        long start = System.nanoTime();
        receipt.put("started_ns", nanos());
        try {
            byte[] data = payload(load);
            URI uri = URI.create("http://127.0.0.1:" + plan.port() + "/api/" + plan.database()
                    + "/usage_user_" + load.grain() + "/_stream_load");
            var req = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofSeconds(plan.timeout_s()))
                    .header("Authorization", "Basic cm9vdDo=")
                    .header("label", load.label()).header("format", "csv")
                    .header("timeout", Integer.toString(plan.timeout_s()))
                    .header("columns", plan.columns().get(load.grain()))
                    .header("column_separator", ",").header("timezone", "+00:00")
                    .header("strict_mode", "true").header("max_filter_ratio", "0")
                    .expectContinue(true).PUT(HttpRequest.BodyPublishers.ofByteArray(data));
            if (plan.versioned()) {
                req.header("merge_condition", "snapshot_version");
            }
            HttpRequest request = req.build();
            start = System.nanoTime();
            receipt.put("started_ns", nanos());
            receipt.put("queue_ns", plan.live() ? Math.max(0, start-due) : 0);
            for (int attempt = 1; ; attempt++) {
                receipt.put("requests", attempt);
                HttpResponse<String> response;
                try {
                    response = client.send(request, HttpResponse.BodyHandlers.ofString());
                } catch (IOException e) {
                    // Retry transport errors once with the same label, never with a fresh one.
                    if (attempt == 2) throw e;
                    receipt.put("retry_reason", e.toString());
                    continue;
                }
                receipt.put("http_status", response.statusCode());
                if (response.statusCode() != 200) throw new IOException(response.body().substring(0,
                        Math.min(512, response.body().length())));
                var result = JSON.readTree(response.body());
                receipt.put("response", result);
                String status = result.path("Status").asText();
                receipt.put("status", status);
                if (!status.equals("Success") && !status.equals("Publish Timeout")) {
                    throw new IOException("Unconfirmed load " + status + " " + result.path("Message").asText());
                }
                if (!result.path("Label").asText().equals(load.label()) || result.path("TxnId").asLong() <= 0
                        || result.path("NumberTotalRows").asLong(-1) != load.rows()
                        || result.path("NumberLoadedRows").asLong(-1) != load.rows()
                        || result.path("NumberFilteredRows").asLong(-1) != 0
                        || result.path("NumberUnselectedRows").asLong(-1) != 0) {
                    throw new IOException("Load receipt mismatch for " + load.label());
                }
                break;
            }
        } catch (Exception e) {
            receipt.put("error", e.toString());
            throw new IllegalStateException(load.label(), e);
        } finally {
            receipt.put("finished_ns", nanos());
            receipt.put("elapsed_ns", System.nanoTime()-start);
            try {
                System.out.println(JSON.writeValueAsString(receipt));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private static ThreadPoolExecutor lane() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(2));
    }

    public static void main(String[] args) throws Exception {
        Plan plan = JSON.readValue(Path.of(args[0]).toFile(), Plan.class);
        int workers = plan.live() ? plan.columns().size() : plan.workers();
        var lanes = new ArrayList<ThreadPoolExecutor>();
        var futures = new ArrayList<Future<?>>();
        try (var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5)).build()) {
            for (int i=0; i<workers; i++) lanes.add(lane());
            try {
                long origin = 0;
                if (plan.live()) {
                    System.out.println("READY");
                    var input = new BufferedReader(new InputStreamReader(System.in));
                    long wallStart = Long.parseLong(input.readLine());
                    origin = System.nanoTime() + (wallStart - nanos());
                }
                int i = 0;
                for (Load load : plan.loads()) {
                    long deadline = origin + TimeUnit.MILLISECONDS.toNanos(load.release_ms());
                    if (plan.live()) {
                        TimeUnit.NANOSECONDS.sleep(deadline - System.nanoTime());
                    } else if (i >= workers) {
                        futures.get(i-workers).get();
                    }
                    if (plan.live()) {
                        for (var it = futures.iterator(); it.hasNext();) {
                            var previous = it.next();
                            if (previous.isDone()) {
                                previous.get();
                                it.remove();
                            }
                        }
                    }
                    int index = plan.live() ? (load.grain().equals("hourly") ? 0 : 1) : i%workers;
                    var lane = lanes.get(index);
                    int depth = lane.getActiveCount() + lane.getQueue().size();
                    futures.add(lane.submit(() -> send(client, plan, load, deadline, depth)));
                    i++;
                }
                for (var task : futures) task.get();
            } finally {
                for (var lane : lanes) lane.shutdownNow();
                for (var lane : lanes) lane.awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }
}
