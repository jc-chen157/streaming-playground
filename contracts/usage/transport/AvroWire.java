package dev.streamingplayground.usage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;

/** One writer schema per topic. Validate the ID before using a specific-record reader. */
public final class AvroWire<T extends SpecificRecord> {
    private final int id;
    private final SpecificDatumReader<T> reader;
    private final SpecificDatumWriter<T> writer;

    public AvroWire(int id, Class<T> type) {
        if (id <= 0) {
            throw new IllegalArgumentException("invalid schema ID " + id);
        }
        this.id = id;
        this.reader = new SpecificDatumReader<>(type);
        this.writer = new SpecificDatumWriter<>(type);
    }

    public byte[] encode(T value) throws IOException {
        var output = new ByteArrayOutputStream();
        output.write(ByteBuffer.allocate(5).put((byte) 0).putInt(id).array());
        var encoder = EncoderFactory.get().directBinaryEncoder(output, null);
        writer.write(value, encoder);
        encoder.flush();
        return output.toByteArray();
    }

    public T decode(byte[] bytes) throws IOException {
        if (bytes == null || bytes.length < 5 || bytes[0] != 0 || ByteBuffer.wrap(bytes).getInt(1) != id) {
            throw new IOException("unexpected Avro frame or schema ID, expected " + id);
        }
        var decoder = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.length - 5, null);
        T value = reader.read(null, decoder);
        if (!decoder.isEnd()) {
            throw new IOException("trailing bytes after Avro record");
        }
        return value;
    }

    public static int register(String registry, String topic, Schema schema) throws Exception {
        if (!topic.matches("[A-Za-z0-9_.-]+")) {
            throw new IllegalArgumentException("invalid topic");
        }
        String subject = topic + "-value";
        String base = registry.replaceFirst("/+$", "");
        var json = new ObjectMapper();
        try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            int id = request(client, base + "/subjects/" + subject + "/versions", "POST",
                    json.writeValueAsString(Map.of("schema", schema.toString()))).required("id").asInt();
            request(client, base + "/config/" + subject, "PUT", "{\"compatibility\":\"BACKWARD_TRANSITIVE\"}");
            var registered = request(client, base + "/schemas/ids/" + id, "GET", "").required("schema");
            if (id <= 0 || !new Schema.Parser().parse(registered.asText()).equals(schema)) {
                throw new IOException("registry returned mismatching schema for " + subject);
            }
            return id;
        }
    }

    private static JsonNode request(HttpClient client, String url, String method, String body) throws Exception {
        var req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .method(method, body.isEmpty() ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body)).build();
        var response = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IOException(method + " " + req.uri().getPath() + " returned " + response.statusCode());
        }
        return new ObjectMapper().readTree(response.body());
    }
}
