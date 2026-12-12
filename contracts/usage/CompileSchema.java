package dev.streamingplayground.usage;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import org.apache.avro.compiler.specific.SpecificCompiler;

public final class CompileSchema {
    public static void main(String[] args) throws Exception {
        Path dir = Files.createTempDirectory("usage-avro");
        try {
            File[] inputs = Arrays.stream(args).skip(1).map(File::new).toArray(File[]::new);
            SpecificCompiler.compileSchema(inputs, dir.toFile());
            try (var jar = new JarOutputStream(Files.newOutputStream(Path.of(args[0])));
                 var files = Files.walk(dir)) {
                for (var path : files.filter(Files::isRegularFile).sorted().toList()) {
                    var entry = new JarEntry(dir.relativize(path).toString());
                    entry.setTime(0);
                    jar.putNextEntry(entry);
                    Files.copy(path, jar);
                    jar.closeEntry();
                }
            }
        } finally {
            try (var paths = Files.walk(dir)) {
                for (var path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }
}
