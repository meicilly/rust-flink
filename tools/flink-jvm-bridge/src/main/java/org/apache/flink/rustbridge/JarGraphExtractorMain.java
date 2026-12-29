package org.apache.flink.rustbridge;

import org.apache.flink.client.program.PackagedProgram;
import org.apache.flink.client.program.StreamContextEnvironment;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.jar.Manifest;

/** Runs the entry point of a trusted user JAR in Flink's client context. */
public final class JarGraphExtractorMain {
    static final ObjectMapper JSON = new ObjectMapper();

    private JarGraphExtractorMain() {}

    public static void main(String[] args) {
        try {
            Options options = Options.parse(args);
            // Keep stdout a single JSON document, even if the user's static initializers log.
            PrintStream stdout = System.out;
            Map<String, Object> result;
            try {
                System.setOut(System.err);
                result = extract(options);
            } finally {
                System.setOut(stdout);
            }

            if (options.out != null) {
                JSON.writeValue(options.out.toFile(), result);
            } else {
                stdout.write(JSON.writeValueAsBytes(result));
                stdout.println();
                if (stdout.checkError()) {
                    throw new IOException("Could not write JSON to stdout");
                }
            }
        } catch (Throwable failure) {
            System.err.print("JAR graph extraction failed: ");
            failure.printStackTrace(System.err);
            System.exit(1);
        }
    }

    private static Map<String, Object> extract(Options options) throws Exception {
        if (!Files.isRegularFile(options.jar)) {
            throw new IOException("JAR not found or not a regular file: " + options.jar);
        }
        Path jar = options.jar.toRealPath();
        if (options.out != null && Files.exists(options.out) && Files.isSameFile(jar, options.out)) {
            throw new IllegalArgumentException("--out must not overwrite the input JAR");
        }
        Map<String, String> manifest = readManifest(jar);
        String entry = options.entry;
        if (entry == null) {
            entry = manifest.getOrDefault("program-class", manifest.get("Main-Class"));
        }
        if (entry == null || entry.isBlank()) {
            throw new IllegalArgumentException(
                    jar + " has no Main-Class or program-class in MANIFEST.MF. Specify --class <entry>");
        }

        Configuration config = new Configuration();
        config.set(DeploymentOptions.TARGET, PipelineCapture.TARGET);
        config.set(CoreOptions.DEFAULT_PARALLELISM, options.parallelism);
        PipelineCapture capture = new PipelineCapture(jar.toString());
        try (PackagedProgram program = PackagedProgram.newBuilder()
                .setJarFile(jar.toFile())
                .setEntryPointClassName(entry)
                .setArguments(options.programArgs.toArray(String[]::new))
                .setConfiguration(config)
                .build()) {
            invoke(program, config, capture);
            GraphExtractor.Graph graph = capture.result();
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("jar_path", jar.toString());
            result.put("main_class", program.getMainClassName());
            result.put("manifest", manifest);
            result.put("job_name", graph.name());
            result.put("parallelism", graph.parallelism());
            result.put("vertices", graph.vertices());
            result.put("edges", graph.edges());
            return result;
        }
    }

    private static void invoke(PackagedProgram program, Configuration config, PipelineCapture capture)
            throws Exception {
        // ClientUtils would also initialize DataStream V2, which reflectively opens java.util
        // and fails under stock JDK 17. DataStream and Table use the stream context directly.
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        ClassLoader loader = program.getUserCodeClassLoader();
        thread.setContextClassLoader(loader);
        try {
            StreamContextEnvironment.setAsContext(capture, config, loader, false, true);
            try {
                program.invokeInteractiveModeForExecution();
            } finally {
                StreamContextEnvironment.unsetAsContext();
            }
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private static Map<String, String> readManifest(Path jar) throws IOException {
        Map<String, String> entries = new LinkedHashMap<>();
        try (JarFile file = new JarFile(jar.toFile())) {
            Manifest manifest = file.getManifest();
            if (manifest != null) {
                Attributes attributes = manifest.getMainAttributes();
                for (String key : List.of("Main-Class", "program-class")) {
                    String value = attributes.getValue(key);
                    if (value != null && !value.isBlank()) {
                        entries.put(key, value.trim());
                    }
                }
            }
        } catch (IOException e) {
            throw new IOException("Cannot read JAR/ZIP " + jar + ": " + e.getMessage(), e);
        }
        return entries;
    }

    private static final class Options {
        Path jar;
        Path out;
        String entry;
        int parallelism = CoreOptions.DEFAULT_PARALLELISM.defaultValue();
        final List<String> programArgs = new ArrayList<>();

        static Options parse(String[] args) {
            Options options = new Options();
            for (int i = 0; i < args.length; ) {
                String flag = args[i++];
                switch (flag) {
                    case "--jar" -> options.jar = Path.of(value(args, i++, flag));
                    case "--out" -> options.out = Path.of(value(args, i++, flag));
                    case "--class" -> options.entry = value(args, i++, flag);
                    case "--parallelism" -> {
                        String value = value(args, i++, flag);
                        try {
                            options.parallelism = Integer.parseInt(value);
                            KeyGroupRangeAssignment.checkParallelismPreconditions(options.parallelism);
                        } catch (IllegalArgumentException e) {
                            throw new IllegalArgumentException("Invalid --parallelism: " + value, e);
                        }
                    }
                    // --arg takes exactly one literal, including "--", "--out" or an empty string.
                    case "--arg" -> options.programArgs.add(value(args, i++, flag));
                    case "--args" -> {
                        while (i < args.length && !args[i].equals("--out") && !args[i].equals("--")) {
                            options.programArgs.add(args[i++]);
                        }
                        if (i < args.length && args[i].equals("--")) {
                            i++;
                        }
                    }
                    case "--" -> {
                        options.programArgs.addAll(Arrays.asList(args).subList(i, args.length));
                        i = args.length;
                    }
                    default -> throw new IllegalArgumentException("Unknown option: " + flag);
                }
            }
            if (options.jar == null) {
                throw new IllegalArgumentException("Missing required --jar <path>");
            }
            return options;
        }

        private static String value(String[] args, int i, String flag) {
            if (i == args.length) {
                throw new IllegalArgumentException("Missing value for " + flag);
            }
            return args[i];
        }
    }
}
