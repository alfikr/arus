package dev.arus.compiler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PluginJarTest {
    @TempDir Path dir;

    static final String DESCRIPTOR = """
            id: acme.orders
            version: 1.0.0
            kind: source
            node_type: orders
            spi: ">=0.1 <1.0"
            flink: ">=1.20 <2.0"
            state_version: 1
            """;

    final PluginJar check = new PluginJar(PluginJarTest.class.getClassLoader(), "1.20.1");

    /** A plugin JAR: services file, descriptor, the plugin class, and further entries (name → bytes). */
    Path jar(String descriptor, Map<String, byte[]> extra) throws IOException {
        Map<String, byte[]> e = new LinkedHashMap<>();
        e.put(PluginJar.SERVICES, "com.acme.orders.OrdersPlugin\n".getBytes(StandardCharsets.UTF_8));
        if (descriptor != null) e.put("com/acme/orders/arus-plugin.yaml", descriptor.getBytes(StandardCharsets.UTF_8));
        e.put("com/acme/orders/OrdersPlugin.class", classFile("com/acme/orders/OrdersPlugin", "dev/arus/spi/SourcePlugin",
                "org/apache/flink/api/connector/source/Source", "org/slf4j/Logger", "java/sql/Connection"));
        e.putAll(extra);
        Path p = Files.createTempFile(dir, "plugin", ".jar");
        try (OutputStream o = Files.newOutputStream(p); JarOutputStream j = new JarOutputStream(o)) {
            for (var en : e.entrySet()) {
                j.putNextEntry(new JarEntry(en.getKey()));
                j.write(en.getValue());
                j.closeEntry();
            }
        }
        return p;
    }

    /** Minimal class file: this class, super Object, and a CONSTANT_Class entry per reference. */
    static byte[] classFile(String name, String... refs) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        DataOutputStream o = new DataOutputStream(b);
        o.writeInt(0xCAFEBABE);
        o.writeShort(0);
        o.writeShort(61);
        List<String> classes = new java.util.ArrayList<>(List.of(name, "java/lang/Object"));
        classes.addAll(List.of(refs));
        o.writeShort(1 + 2 * classes.size() + 2);
        int i = 1;
        for (String c : classes) {
            o.writeByte(1);
            o.writeUTF(c);
            o.writeByte(7);
            o.writeShort(i);
            i += 2;
        }
        o.writeByte(5);   // a long takes two slots
        o.writeLong(42);
        o.writeShort(0x21);
        o.writeShort(2);
        o.writeShort(4);
        o.writeShort(0);
        o.writeShort(0);
        o.writeShort(0);
        o.writeShort(0);
        return b.toByteArray();
    }

    static String text(PluginJar.Report r) { return r.findings().toString(); }

    @Test
    void wellShadedPluginPasses() throws IOException {
        PluginJar.Report r = check.check(jar(DESCRIPTOR, Map.of(
                "arus/shaded/acme_orders/com/google/common/Lists.class",
                classFile("arus/shaded/acme_orders/com/google/common/Lists", "arus/shaded/acme_orders/org/example/Absent"))));
        assertTrue(r.ok(), text(r));
        assertEquals("acme.orders@1.0.0", r.ref());
        assertEquals(List.of(), r.findings());
        assertEquals("arus.shaded.acme_orders", PluginJar.shadedPrefix("acme.orders"));
    }

    @Test
    void classesOutsideThePrivatePackagesAreRefused() throws IOException {
        PluginJar.Report r = check.check(jar(DESCRIPTOR, Map.of(
                "com/google/common/collect/Lists.class", classFile("com/google/common/collect/Lists"),
                "META-INF/versions/11/com/google/common/collect/Sets.class", classFile("com/google/common/collect/Sets"))));
        assertFalse(r.ok());
        assertTrue(text(r).contains("bundles 2 classes outside its private packages (com.acme.orders, arus.shaded.acme_orders): "
                + "com.google.common (2)"), text(r));
        assertTrue(text(r).contains("relocate them under arus.shaded.acme_orders"), text(r));

        r = check.check(jar(DESCRIPTOR, Map.of("dev/arus/spi/Config.class", classFile("dev/arus/spi/Config"))));
        assertTrue(text(r).contains("declare dev.arus:arus-spi provided"), text(r));
    }

    @Test
    void referencesTheEngineHasOnlyForItselfAreRefused() throws IOException {
        // the engine carries Jackson for itself; a plugin must bring its own, relocated
        PluginJar.Report r = check.check(jar(DESCRIPTOR, Map.of("com/acme/orders/Json.class",
                classFile("com/acme/orders/Json", "com/fasterxml/jackson/databind/ObjectMapper", "nowhere/Optional"))));
        assertFalse(r.ok());
        assertTrue(text(r).contains("ERROR refers to classes it neither bundles nor may take from the engine, which has them "
                + "only for itself: com.fasterxml.jackson (1, e.g. com.fasterxml.jackson.databind.ObjectMapper)"), text(r));
        assertTrue(text(r).contains("WARN refers to classes that are nowhere (optional dependencies?): nowhere (1, e.g. "
                + "nowhere.Optional)"), text(r));
    }

    @Test
    void relocatedReferencesToLibrariesTheRuntimeWasExpectedToProvide() throws IOException {
        // Flink CDC uses Flink's commons-lang3; relocated but not bundled, it is missing on the cluster
        PluginJar.Report r = check.check(jar(DESCRIPTOR, Map.of("arus/shaded/acme_orders/org/apache/flink/cdc/Chunks.class",
                classFile("arus/shaded/acme_orders/org/apache/flink/cdc/Chunks",
                        "arus/shaded/acme_orders/com/fasterxml/jackson/core/JsonParser",
                        "arus/shaded/acme_orders/waffle/windows/Auth"))));
        assertTrue(r.ok(), text(r));
        assertTrue(text(r).contains("WARN relocated references to classes that are not in the plugin but exist under their "
                + "original names in the engine, so a bundled library may expect them from the runtime: com.fasterxml.jackson "
                + "(1, e.g. com.fasterxml.jackson.core.JsonParser)"), text(r));
        assertFalse(text(r).contains("waffle"), text(r));
    }

    @Test
    void descriptorAndServicesAreChecked() throws IOException {
        PluginJar.Report r = check.check(jar(DESCRIPTOR.replace(">=0.1 <1.0", ">=1.0 <2.0"), Map.of()));
        assertTrue(text(r).contains("spi >=1.0 <2.0 does not include this engine's spi 0.1.0"), text(r));

        r = check.check(jar(null, Map.of()));
        assertTrue(text(r).contains("no descriptor com/acme/orders/arus-plugin.yaml next to the plugin class"), text(r));

        r = check.check(jar(DESCRIPTOR, Map.of(PluginJar.SERVICES, "com.acme.orders.OrdersPlugin\ncom.acme.orders.Other\n"
                .getBytes(StandardCharsets.UTF_8))));
        assertTrue(text(r).contains("names 2 classes"), text(r));

        r = check.check(jar(DESCRIPTOR, Map.of("META-INF/services/java.sql.Driver",
                "org.postgresql.Driver\n".getBytes(StandardCharsets.UTF_8))));
        assertTrue(text(r).contains("names org.postgresql.Driver, outside the plugin's private packages"), text(r));
    }

    @Test
    void referencesOutsideTheConstantPoolClassesAreChecked() throws IOException {
        // Jackson named only in an annotation and a field descriptor: no CONSTANT_Class entry for it
        org.objectweb.asm.ClassWriter w = new org.objectweb.asm.ClassWriter(0);
        w.visit(org.objectweb.asm.Opcodes.V17, org.objectweb.asm.Opcodes.ACC_PUBLIC, "com/acme/orders/Row", null,
                "java/lang/Object", null);
        w.visitAnnotation("Lcom/fasterxml/jackson/annotation/JsonInclude;", true).visitEnd();
        w.visitField(0, "node", "Lcom/fasterxml/jackson/databind/JsonNode;", null, null).visitEnd();
        w.visitEnd();
        PluginJar.Report r = check.check(jar(DESCRIPTOR, Map.of("com/acme/orders/Row.class", w.toByteArray())));
        assertFalse(r.ok());
        assertTrue(text(r).contains("com.fasterxml.jackson (2, e.g."), text(r));
    }

    @Test
    void unreadableClassFilesAreErrors() throws IOException {
        PluginJar.Report r = check.check(jar(DESCRIPTOR, Map.of("com/acme/orders/Broken.class",
                new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE, 0, 0})));
        assertFalse(r.ok());
        assertTrue(text(r).contains("ERROR cannot read 1 class file(s), so their references are unchecked: "
                + "[com.acme.orders.Broken]"), text(r));
    }

    @Test
    void versionMustBeStrict() throws IOException {
        for (String v : List.of("1.0", "01.0.0", "1.0.0/../../x", "1.0.0-", "1.0.0+build", "1.0.0-rc..1"))
            assertTrue(text(check.check(jar(DESCRIPTOR.replace("version: 1.0.0", "version: \"" + v + "\""), Map.of())))
                    .contains("version " + v + " is not MAJOR.MINOR.PATCH"), v);
        assertTrue(check.check(jar(DESCRIPTOR.replace("version: 1.0.0", "version: 1.2.0-rc.1"), Map.of())).ok());
    }

    @Test
    void jarFileNameChecksIdAndVersion() {
        assertEquals("acme.orders@1.2.0-rc.1.jar", Descriptor.jarFileName("acme.orders", "1.2.0-rc.1"));
        for (String[] bad : List.of(new String[] {"acme.orders", "../../evil"}, new String[] {"../acme.x", "1.0.0"},
                new String[] {"acme/orders.x", "1.0.0"}, new String[] {"acme.orders", "1.0.0/x"},
                new String[] {"acme.orders", null}, new String[] {"Acme.Orders", "1.0.0"}, new String[] {"acme.orders", "1.0.0\n"}))
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> Descriptor.jarFileName(bad[0], bad[1]), String.join(",", java.util.Arrays.asList(bad)));
    }

    @Test
    void versionRanges() {
        VersionRange r = VersionRange.parse(">=1.20 <2.1");
        assertTrue(r.contains("1.20.1"));
        assertTrue(r.contains("2.0.0-SNAPSHOT"));
        assertFalse(r.contains("1.19.3"));
        assertFalse(r.contains("2.1"));
        assertTrue(VersionRange.parse("0.1.0").contains("0.1"));
    }
}
