package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class ClusterLocationTest {

    static Cluster.Location loc(String s) { return Cluster.location("--checkpoints", s); }

    static String refused(String s) {
        return assertThrows(IllegalArgumentException.class, () -> loc(s), s).getMessage();
    }

    @Test
    void localPaths() {
        assertNull(loc(null));
        Cluster.Location l = loc("/data/ckpt/../ckpt2");
        assertTrue(l.local());
        assertEquals("file:///data/ckpt2", l.toString());

        l = loc("relative/dir");
        assertTrue(l.local());
        assertEquals(Path.of("relative/dir").toAbsolutePath().normalize().toUri(), l.uri());

        // one letter before ':' is a Windows drive, not a scheme
        assertTrue(loc("C:/ckpt").local());
        assertTrue(refused("  ").contains("is empty"));
    }

    @Test
    void fileUris() {
        assertEquals(new Cluster.Location(java.net.URI.create("file:///data/x"), true), loc("file:///data/x"));
        assertEquals("file:///data/x", loc("file:/data/x").toString());
        assertEquals("file:///data/x", loc("file://localhost/data/x").toString());
        assertTrue(loc("FILE:///data/x").local());
        assertTrue(refused("file://nas/data/x").contains("names host nas"));
        assertTrue(refused("file:data/x").contains("not hierarchical"));
        assertTrue(refused("file:///data/x?y=1").contains("query or fragment"));
    }

    @Test
    void remoteUris() {
        Cluster.Location l = loc("s3://bucket/arus/ckpt/");
        assertFalse(l.local());
        assertEquals("s3://bucket/arus/ckpt/", l.toString());
        assertEquals("s3://bucket/a/c", loc("S3://bucket/a/b/../c").toString());
        assertEquals("hdfs://nn:8020/x", loc("hdfs://nn:8020/x").toString());
        assertEquals("abfss://c@acct.dfs.core.windows.net/x", loc("abfss://c@acct.dfs.core.windows.net/x").toString());

        assertTrue(refused("s4://bucket/x").contains("unknown scheme s4"));
        assertTrue(refused("http://host/x").contains("unknown scheme http"));
        assertTrue(refused("s3:///x").contains("needs a bucket or host"));
        assertTrue(refused("s3:bucket/x").contains("not hierarchical"));
        assertTrue(refused("s3://bucket/x#frag").contains("query or fragment"));
        assertTrue(refused("s3://bucket/../x").contains("leaves its root"));
        assertTrue(refused("s3://bucket/a b").contains("not a valid URI"));
    }

    @Test
    void children() {
        assertEquals("s3://bucket/a/job", loc("s3://bucket/a/").child("job").toString());
        assertEquals("s3://bucket/job", loc("s3://bucket").child("job").toString());
        Cluster.Location c = loc("/data/ckpt").child("orders-sync");
        assertEquals("file:///data/ckpt/orders-sync", c.toString());
        assertTrue(c.local());
        for (String bad : new String[] {"..", ".", "a/b", "", "a\\b", null})
            assertThrows(IllegalArgumentException.class, () -> loc("/data").child(bad), String.valueOf(bad));
    }
}
