package dev.arus.testkit;

import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Mode {@code scramble} from a PostgreSQL source to a PostgreSQL target with the same column types: snapshot and
 * changes arrive as fake values of the same shape, the same value always scrambles the same way, and no plaintext
 * of a scrambled field reaches a checkpoint.
 *
 * Uses its own databases {@code sc_src} and {@code sc_dst}.
 */
class ScrambleE2ETest {
    static final int ROWS = 500;
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        work = Files.createTempDirectory("arus-sc");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_sc%'");
            st.execute("DROP DATABASE IF EXISTS sc_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS sc_dst WITH (FORCE)");
            st.execute("CREATE DATABASE sc_src");
            st.execute("CREATE DATABASE sc_dst");
        }
        String table = "CREATE TABLE public.people (id bigint PRIMARY KEY, name varchar(40) NOT NULL, email text, "
                + "phone text, card varchar(19), born date, salary numeric(12,2), joined timestamptz(6), profile jsonb)";
        for (String db : List.of("sc_src", "sc_dst")) sql(db, table);
        // 100 distinct e-mails over 500 rows, so equal values can be seen to scramble equally
        sql("sc_src", "INSERT INTO people SELECT g, 'Budi Santoso ' || g, 'user' || (g % 100) || '@contoh.co.id', "
                + "'0812' || lpad(g::text, 8, '0'), '4111-' || lpad((g * 7919 % 10000)::text, 4, '0') || '-1111-' || lpad(g::text, 4, '0'), "
                + "date '1980-01-01' + g * 13, (g * 1234.5)::numeric(12,2), timestamptz '2026-01-01 00:00:00+00' + g * interval '1 hour', "
                + "jsonb_build_object('nik', '3201' || lpad(g::text, 12, '0'), 'email', 'user' || (g % 100) || '@contoh.co.id', "
                + "'since', (date '2020-01-01' + g)::text, 'segment', CASE WHEN g % 2 = 0 THEN 'gold' ELSE 'silver' END, "
                + "'limits', jsonb_build_array(g * 10, 5.25), 'active', g % 3 = 0) "
                + "FROM generate_series(1, " + ROWS + ") g");
    }

    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_sc%' AND NOT active");
        }
    }

    static void sql(String db, String... statements) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    static Path pipeline() throws Exception {
        Path key = work.resolve("pii-key.json");
        Process k = new ProcessBuilder("java", "-jar", JAR.toString(), "keygen").redirectOutput(key.toFile()).start();
        assertEquals(0, k.waitFor());
        Path f = work.resolve("scramble.yaml");
        Files.writeString(f, """
                pipeline: scramble@1
                runtime: { parallelism: 1, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: sc_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.people]
                  snapshot: { mode: initial }
                  slot: { name: arus_sc_people }
                  protect:
                    key: ${file:%s}
                    fields:
                      name: scramble
                      email: scramble
                      phone: { mode: scramble, keep_first: 4 }
                      card: { mode: scramble, keep_last: 4 }
                      born: { mode: scramble, shift_days: 90 }
                      salary: scramble
                      profile: { mode: scramble, keys: [nik, email, since] }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:55510/sc_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                """.formatted(key));
        return f;
    }

    record Person(String name, String email, String phone, String card, LocalDate born, BigDecimal salary, String joined,
                  JsonNode profile) {}

    static final ObjectMapper JSON = new ObjectMapper();

    static Map<Long, Person> people(String db) throws SQLException {
        Map<Long, Person> out = new HashMap<>();
        try (Connection c = pg(db); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name, email, phone, card, born, salary, joined::text, profile::text FROM people")) {
            while (rs.next()) {
                JsonNode profile;
                try {
                    profile = rs.getString(9) == null ? null : JSON.readTree(rs.getString(9));
                } catch (java.io.IOException e) {
                    throw new SQLException(e);
                }
                out.put(rs.getLong(1), new Person(rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5),
                        rs.getObject(6, LocalDate.class), rs.getBigDecimal(7), rs.getString(8), profile));
            }
        }
        return out;
    }

    /** Digits → 9, letters → A or a, the rest as it is: what scramble must keep. */
    static String shape(String s) {
        if (s == null) return null;
        StringBuilder b = new StringBuilder();
        s.codePoints().forEach(c -> b.append(Character.isDigit(c) ? '9' : Character.isUpperCase(c) ? 'A'
                : Character.isLetter(c) ? 'a' : (char) c));
        return b.toString();
    }

    /** Rows of the target that do not look like a scramble of the source's; empty when they all do. */
    static List<String> problems() throws SQLException {
        Map<Long, Person> src = people("sc_src"), dst = people("sc_dst");
        List<String> out = new ArrayList<>();
        if (!src.keySet().equals(dst.keySet())) out.add("ids differ: " + src.size() + " vs " + dst.size());
        src.forEach((id, s) -> {
            Person d = dst.get(id);
            if (d == null) return;
            for (String[] f : List.of(new String[] {"name", s.name, d.name}, new String[] {"email", s.email, d.email},
                    new String[] {"phone", s.phone, d.phone}, new String[] {"card", s.card, d.card}))
                if (!shape(f[1]).equals(shape(f[2])) || f[1].equals(f[2])) out.add(id + " " + f[0] + ": " + f[2]);
            if (!d.phone.startsWith(s.phone.substring(0, 4))) out.add(id + " phone does not keep its first 4");
            if (!d.card.endsWith(s.card.substring(s.card.length() - 4))) out.add(id + " card does not keep its last 4");
            long days = Math.abs(ChronoUnit.DAYS.between(s.born, d.born));
            if (days < 1 || days > 90) out.add(id + " born shifted " + days + " days");
            if (d.salary.scale() != s.salary.scale() || d.salary.precision() != s.salary.precision())
                out.add(id + " salary " + d.salary + " for " + s.salary);
            if (!s.joined.equals(d.joined)) out.add(id + " joined is not scrambled and must be copied");
            // jsonb: the keys listed are scrambled, the rest of the document is as it was
            if (s.profile == null || d.profile == null) {
                if (s.profile != d.profile) out.add(id + " profile null on one side");
                return;
            }
            for (String k : List.of("nik", "email")) {
                String a = s.profile.path(k).asText(), b = d.profile.path(k).asText();
                if (!shape(a).equals(shape(b)) || a.equals(b)) out.add(id + " profile." + k + ": " + b);
            }
            long since = Math.abs(ChronoUnit.DAYS.between(LocalDate.parse(s.profile.path("since").asText()),
                    LocalDate.parse(d.profile.path("since").asText())));
            if (since < 1 || since > 30) out.add(id + " profile.since shifted " + since + " days");
            ObjectNode rest = s.profile.deepCopy(), restD = d.profile.deepCopy();
            rest.remove(List.of("nik", "email", "since"));
            restD.remove(List.of("nik", "email", "since"));
            if (!rest.equals(restD)) out.add(id + " profile outside the keys changed: " + restD);
        });
        return out.size() > 20 ? out.subList(0, 20) : out;
    }

    static List<String> converge(Process p, Duration timeout) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        List<String> last = List.of("not compared");
        while (System.nanoTime() < end && p.isAlive()) {
            last = problems();
            if (last.isEmpty()) return last;
            Thread.sleep(500);
        }
        return last;
    }

    @Test
    void scramblesSnapshotAndChangesInPlace() throws Exception {
        Path f = pipeline(), log = work.resolve("scramble.log"), chk = work.resolve("chk");
        Process v = arus(log, "validate", f.toString());
        assertEquals(0, v.waitFor(), Files.readString(log));
        assertTrue(Files.readString(log).contains("protected public.people.email: scramble"), Files.readString(log));
        Process p = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        Map<Long, Person> before;
        try {
            List<String> snap = converge(p, Duration.ofSeconds(120));
            assertTrue(snap.isEmpty(), "snapshot: " + snap + "\n" + Files.readString(log));
            before = people("sc_dst");
            sql("sc_src",
                    "UPDATE people SET salary = salary + 1 WHERE id <= 50",                     // name stays: so must its scramble
                    "UPDATE people SET email = 'baru' || id || '@mail.example' WHERE id BETWEEN 51 AND 60",
                    "INSERT INTO people VALUES (9001, 'Siti Aminah', 'user7@contoh.co.id', '081377776666', "
                            + "'5500-0000-0000-0004', date '1995-08-17', 99.5, now(), '{\"nik\": \"3201999999990001\", "
                            + "\"email\": \"siti@contoh.co.id\", \"since\": \"2024-02-29\", \"segment\": \"new\"}')",
                    "UPDATE people SET profile = jsonb_set(profile, '{segment}', '\"platinum\"') WHERE id BETWEEN 61 AND 70",
                    "DELETE FROM people WHERE id BETWEEN 101 AND 105");
            long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
            List<String> changes = List.of("not compared");
            while (System.nanoTime() < end && p.isAlive()) {
                changes = problems();
                Map<Long, Person> now = people("sc_dst");
                if (changes.isEmpty() && now.get(51L) != null && !now.get(51L).email.equals(before.get(51L).email)) break;
                Thread.sleep(500);
            }
            assertTrue(changes.isEmpty() && p.isAlive(), "changes: " + changes + "\n" + Files.readString(log));
            Thread.sleep(5_000);   // a checkpoint or two after the changes
        } finally {
            p.destroy();
            p.waitFor();
        }

        Map<Long, Person> src = people("sc_src"), dst = people("sc_dst");
        for (long id = 1; id <= 50; id++) {
            assertEquals(before.get(id).name, dst.get(id).name, "an update of another column leaves the scramble of name");
            assertFalse(before.get(id).salary.equals(dst.get(id).salary), "the new salary scrambles anew");
        }
        assertFalse(before.get(51L).email.equals(dst.get(51L).email));
        for (long id = 61; id <= 70; id++) {
            assertEquals("platinum", dst.get(id).profile.path("segment").asText());
            assertEquals(before.get(id).profile.path("nik"), dst.get(id).profile.path("nik"), "the nik under it scrambles as before");
        }
        // jsonb leaves scramble on their own: equal e-mails in profile give equal scrambles too
        Map<String, Set<String>> byProfileEmail = new HashMap<>();
        src.forEach((id, s) -> byProfileEmail.computeIfAbsent(s.profile.path("email").asText(), x -> new HashSet<>())
                .add(dst.get(id).profile.path("email").asText()));
        assertTrue(byProfileEmail.values().stream().allMatch(x -> x.size() == 1), "one scramble per profile e-mail");
        // equal values scramble equally, the inserted row's e-mail included
        Map<String, Set<String>> byEmail = new HashMap<>();
        src.forEach((id, s) -> byEmail.computeIfAbsent(s.email, x -> new HashSet<>()).add(dst.get(id).email));
        assertTrue(byEmail.values().stream().allMatch(x -> x.size() == 1), "one scramble per e-mail");
        assertTrue(byEmail.get("user7@contoh.co.id").size() == 1);
        assertTrue(byEmail.size() > 90, "many e-mails: " + byEmail.size());

        // no plaintext of a scrambled field in the checkpoint files (scrambled values keep no word of the source's)
        List<String> samples = new ArrayList<>(List.of("Budi Santoso", "Siti Aminah", "@contoh.co.id", "@mail.example", "081377776666",
                "3201999999990001"));
        for (int i = 1; i <= 30; i++) {
            samples.add("0812" + String.format("%08d", i));
            samples.add("3201" + String.format("%012d", i));
        }
        List<Path> files;
        try (Stream<Path> w = Files.walk(chk)) {
            files = w.filter(Files::isRegularFile).toList();
        }
        assertFalse(files.isEmpty(), "no checkpoint written");
        String scrambledName = dst.get(9001L).name;
        boolean holdsRecords = false;
        for (Path x : files) {
            String content = new String(Files.readAllBytes(x), StandardCharsets.ISO_8859_1);
            holdsRecords |= content.contains(scrambledName);
            for (String s : samples) assertFalse(content.contains(s), s + " in checkpoint file " + x);
        }
        System.out.printf("scramble: %d rows, every field shaped like its source, %d e-mails one scramble each; "
                + "%d checkpoint files without plaintext (records in them: %s)%n", dst.size(), byEmail.size(), files.size(), holdsRecords);
    }
}
