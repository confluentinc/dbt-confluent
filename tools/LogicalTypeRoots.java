// Lists every Flink LogicalTypeRoot as JSON, read from Confluent's build of flink-table-common.
// tests/unit/test_column_types.py compares tests/unit/flink_type_roots.json (this tool's output)
// with the types column_types.py classifies, so a root Flink adds can't go unnoticed.
//
// To regenerate the fixture:
//
//   1. Have a JDK 17 or newer on your PATH (the jar is compiled for 17), for example:
//        mise use -g java@temurin-17
//
//   2. Put the jar in your local Maven cache. This needs your Confluent Maven setup, so run
//      `dev-login` first (it refreshes the CodeArtifact token in ~/.m2/settings.xml):
//        mvn dependency:get -Dartifact=org.apache.flink:flink-table-common:<version>
//
//   3. Run this file with the same version, from the repository root:
//        java tools/LogicalTypeRoots.java org.apache.flink:flink-table-common:<version> \
//          > tests/unit/flink_type_roots.json
//
//   <version> is the Confluent Flink build to check, such as 2.0-2975-0. It is recorded in the
//   output's "artifact" field. Review the diff: a new root needs classifying in column_types.py.
//
// Output (roots sorted by name, so diffs are stable):
//
//   {
//     "artifact": "org.apache.flink:flink-table-common:2.0-2975-0",
//     "roots": [
//       "ARRAY",
//       ...
//     ]
//   }
//
// This tool has no dependencies: it reads the jar from ~/.m2/repository and loads the enum by
// reflection. It does no downloading and needs no credentials itself.

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.Collectors;

public class LogicalTypeRoots {
    private static final String ROOT_CLASS = "org.apache.flink.table.types.logical.LogicalTypeRoot";

    public static void main(String[] args) throws Exception {
        String[] coordinates = args.length == 1 ? args[0].split(":") : new String[0];
        if (coordinates.length != 3) {
            System.err.println("usage: java LogicalTypeRoots.java <groupId:artifactId:version>");
            System.exit(2);
        }
        String group = coordinates[0];
        String artifact = coordinates[1];
        String version = coordinates[2];

        Path jar = Path.of(System.getProperty("user.home"), ".m2", "repository",
                group.replace('.', '/'), artifact, version, artifact + "-" + version + ".jar");
        if (!Files.exists(jar)) {
            System.err.println("Not in your local Maven cache: " + jar);
            System.err.println("Run `dev-login`, then: mvn dependency:get -Dartifact=" + args[0]);
            System.exit(1);
        }

        try (URLClassLoader loader = new URLClassLoader(new URL[] {jar.toUri().toURL()})) {
            Object[] roots = Class.forName(ROOT_CLASS, true, loader).getEnumConstants();
            String names = Arrays.stream(roots).map(root -> ((Enum<?>) root).name()).sorted()
                    .map(name -> "    \"" + name + "\"").collect(Collectors.joining(",\n"));
            System.out.println("{\n  \"artifact\": \"" + args[0] + "\",\n  \"roots\": [\n"
                    + names + "\n  ]\n}");
        }
    }
}
