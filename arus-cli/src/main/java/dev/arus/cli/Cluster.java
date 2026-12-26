package dev.arus.cli;

import dev.arus.compiler.Compiler;
import dev.arus.compiler.PipelineDef;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.client.deployment.StandaloneClusterId;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * A pipeline on a Flink cluster (spec §5.1, §13), the Job Manager's part until the control plane (M4):
 * <pre>
 * arus deploy &lt;pipeline.yaml&gt; --flink URL --checkpoints URI [--savepoints URI] [--restore PATH]
 *             [--allow-non-restored-state] [--parallelism N] [--catalog FILE] [--plugins DIR]
 * arus stop &lt;pipeline.yaml&gt; --flink URL          stop with a savepoint
 * arus status --flink URL                         the cluster's pipelines
 * </pre>
 * A pipeline's job is named {@code name@version}. Deploying a pipeline whose job is running stops that job with a
 * savepoint and starts the new version from it, so the source position and the state of every node whose
 * {@code node_id} stayed are kept. When the new version fails to start, the old one is not running any more; the
 * command prints the savepoint, from which either version can be deployed again with {@code --restore}.
 *
 * The job is submitted with arus-job.jar (engine classes) and the pipeline's plugins as user JARs; the cluster's
 * {@code lib/} provides Flink. Checkpoints and savepoints must be on storage the cluster can reach. Secret references
 * that are resolved in the job ({@code protect.key}) must be resolvable on the task managers.
 *
 * Without the control plane nobody watches the job afterwards: {@code schema_change: evolve} stops it like
 * {@code fail}, and monitors run only through {@code arus monitor}.
 */
final class Cluster {
    private Cluster() {}

    static Configuration rest(String[] args) {
        String url = Main.optEnv(args, "--flink", "ARUS_FLINK");
        if (url == null) throw new IllegalArgumentException("--flink URL of the Flink REST endpoint is required");
        URI u = URI.create(url);
        if (u.getHost() == null) throw new IllegalArgumentException("--flink needs a URL such as http://flink:8081");
        Configuration conf = new Configuration();
        conf.set(RestOptions.ADDRESS, u.getHost());
        conf.set(RestOptions.PORT, u.getPort() < 0 ? 8081 : u.getPort());
        return conf;
    }

    static RestClusterClient<StandaloneClusterId> client(Configuration conf) throws Exception {
        return new RestClusterClient<>(conf, StandaloneClusterId.getInstance());
    }

    /** Jobs of this pipeline (any version) that are not finished. */
    static List<JobStatusMessage> running(RestClusterClient<?> client, String pipeline) throws Exception {
        List<JobStatusMessage> out = new ArrayList<>();
        for (JobStatusMessage j : client.listJobs().get(30, TimeUnit.SECONDS))
            if (j.getJobName().startsWith(pipeline + "@") && !j.getJobState().isGloballyTerminalState()) out.add(j);
        return out;
    }

    /**
     * Schemes of storage a Flink cluster reaches through its file systems (s3, gs, hdfs, Azure, OSS). Others are
     * refused, not guessed: a typo such as {@code s4://} would otherwise become a relative local path.
     */
    static final java.util.Set<String> REMOTE_SCHEMES =
            java.util.Set.of("s3", "s3a", "s3p", "gs", "hdfs", "viewfs", "abfs", "abfss", "wasb", "wasbs", "oss");

    /** Storage for checkpoints and savepoints: a URI for the cluster, and whether it is a path on this machine. */
    record Location(URI uri, boolean local) {
        @Override public String toString() { return uri.toString(); }

        /** {@code <this>/<segment>}, built on the URI's path; the segment is one plain file name. */
        Location child(String segment) {
            if (segment == null || !segment.matches("[A-Za-z0-9_.-]+") || segment.equals(".") || segment.equals(".."))
                throw new IllegalArgumentException("not a plain directory name: " + segment);
            String path = uri.getPath() == null || uri.getPath().isEmpty() ? "/" : uri.getPath();
            path = path.replaceAll("/+$", "") + "/" + segment;
            try {
                // a local file: URI keeps its empty authority, file:///path, as Path.toUri writes it
                String authority = uri.getRawAuthority() == null ? (local ? "" : null) : uri.getAuthority();
                return new Location(new URI(uri.getScheme(), authority, path, null, null), local);
            } catch (java.net.URISyntaxException e) {
                throw new IllegalArgumentException(e.getMessage(), e);
            }
        }
    }

    /** A scheme of two or more characters followed by ':'; one letter is a Windows drive, as in C:\\x or C:/x. */
    private static final java.util.regex.Pattern SCHEME = java.util.regex.Pattern.compile("[A-Za-z][A-Za-z0-9+.-]+:.*");

    /**
     * {@code --checkpoints}, {@code --savepoints} or {@code --restore} as storage. With a scheme it is parsed as a
     * {@link URI}: {@code file:} must be an absolute local path, a scheme of {@link #REMOTE_SCHEMES} needs an
     * authority (bucket, name node), and any other scheme, an opaque URI, a query or a fragment is refused. Without a
     * scheme it is a local path, made absolute and normalized. A local location is only reachable by the cluster if
     * it sees the same path (a shared file system).
     */
    static Location location(String option, String s) {
        if (s == null) return null;
        if (s.isBlank()) throw new IllegalArgumentException(option + " is empty");
        if (!SCHEME.matcher(s).matches()) return local(Path.of(s));
        URI u;
        try {
            u = new URI(s);
        } catch (java.net.URISyntaxException e) {
            throw new IllegalArgumentException(option + ": " + s + " is not a valid URI: " + e.getReason());
        }
        String scheme = u.getScheme().toLowerCase(java.util.Locale.ROOT);
        if (u.isOpaque())
            throw new IllegalArgumentException(option + ": " + s + " is not hierarchical; write " + scheme + "://...");
        if (u.getRawQuery() != null || u.getRawFragment() != null)
            throw new IllegalArgumentException(option + ": " + s + " must not have a query or fragment");
        if (scheme.equals("file")) {
            String authority = u.getAuthority();
            if (authority != null && !authority.isEmpty() && !authority.equals("localhost"))
                throw new IllegalArgumentException(option + ": " + s + " names host " + authority + "; a file: URI is a "
                        + "local path, use file:///path");
            if (u.getPath() == null || !u.getPath().startsWith("/"))
                throw new IllegalArgumentException(option + ": " + s + " is not an absolute path");
            return local(Path.of(u.getPath()));
        }
        if (!REMOTE_SCHEMES.contains(scheme))
            throw new IllegalArgumentException(option + ": unknown scheme " + scheme + ": in " + s + "; use a local path, "
                    + "file:///path, or one of " + new java.util.TreeSet<>(REMOTE_SCHEMES));
        if (u.getAuthority() == null || u.getAuthority().isEmpty())
            throw new IllegalArgumentException(option + ": " + s + " needs a bucket or host: " + scheme + "://<bucket>/path");
        URI n = u.normalize();
        if (n.getPath() != null && (n.getPath().startsWith("/..") || n.getPath().equals("..")))
            throw new IllegalArgumentException(option + ": " + s + " leaves its root");
        try {
            return new Location(new URI(scheme, n.getAuthority(), n.getPath(), null, null), false);
        } catch (java.net.URISyntaxException e) {
            throw new IllegalArgumentException(option + ": " + e.getMessage(), e);
        }
    }

    private static Location local(Path p) {
        return new Location(p.toAbsolutePath().normalize().toUri(), true);
    }

    static Path jobJar() {
        Path jar = Plugins.dir(new String[0]).getParent().resolve("arus-job.jar");
        if (!Files.exists(jar)) throw new IllegalArgumentException("arus-job.jar is missing next to arus.jar (" + jar + ")");
        return jar;
    }

    static int deploy(String[] args) throws Exception {
        PipelineDef def = Main.withParallelism(PipelineDef.load(Path.of(Main.arg(args, 1))), args);
        Compiler.Compilation c = Main.compile(def, args);
        if (c.hasErrors()) return 1;
        Location cp = location("--checkpoints", Main.opt(args, "--checkpoints", null));
        if (cp == null)
            throw new IllegalArgumentException("--checkpoints URI is required: storage the cluster can reach, e.g. s3://... "
                    + "or a shared file system");
        cp = cp.child(def.name());
        Location sp = Main.opt(args, "--savepoints", null) == null ? cp.child("savepoints")
                : location("--savepoints", Main.opt(args, "--savepoints", null));
        Location rs = location("--restore", Main.opt(args, "--restore", null));
        for (Location l : java.util.Arrays.asList(cp, sp, rs))
            if (l != null && l.local())
                System.out.println("arus: " + l + " is a path on this machine; the cluster must see it at the same path");
        String checkpoints = cp.toString(), savepoints = sp.toString(), restore = rs == null ? null : rs.toString();

        Configuration rest = rest(args);
        try (RestClusterClient<StandaloneClusterId> client = client(rest)) {
            List<JobStatusMessage> jobs = running(client, def.name());
            if (jobs.size() > 1) {
                System.err.println("arus: " + jobs.size() + " jobs of pipeline " + def.name() + " are running: "
                        + jobs.stream().map(j -> j.getJobName() + " " + j.getJobId()).toList() + "; stop all but one");
                return 1;
            }
            Integer lost = Main.checkSourceBeforeStart(c, restore != null || !jobs.isEmpty());
            if (lost != null) return lost;
            if (!jobs.isEmpty()) {
                JobStatusMessage old = jobs.get(0);
                if (restore != null) {
                    System.err.println("arus: " + old.getJobName() + " is running as job " + old.getJobId() + "; deploy "
                            + "replaces it from a savepoint, so --restore does not apply. Stop it first to restore elsewhere.");
                    return 1;
                }
                System.out.println("arus: stopping " + old.getJobName() + " (job " + old.getJobId() + ") with a savepoint");
                restore = client.stopWithSavepoint(old.getJobId(), false, savepoints, SavepointFormatType.CANONICAL)
                        .get(10, TimeUnit.MINUTES);
                System.out.println("arus: " + old.getJobName() + " stopped at savepoint " + restore);
            }

            Configuration conf = new Configuration(rest);
            conf.setString("execution.target", "remote");
            Main.Restarts restarts = Main.Restarts.of(args);
            Main.jobConfig(conf, def, checkpoints, restarts);
            conf.setString("execution.checkpointing.savepoint-dir", savepoints);
            // the REST stop reads savepoint-dir from the cluster's configuration, not the job's; arus stop finds it here
            // arus status judges the job's failures by the reset it was deployed with
            conf.set(PipelineOptions.GLOBAL_JOB_PARAMETERS, java.util.Map.of(SAVEPOINTS, savepoints,
                    RESET_AFTER, String.valueOf(restarts.resetAfterSeconds())));
            if (restore != null) conf.setString("execution.state-recovery.path", restore);
            if (List.of(args).contains("--allow-non-restored-state"))
                conf.setString("execution.state-recovery.ignore-unclaimed-state", "true");
            List<String> jars = new ArrayList<>(List.of(Plugins.url(jobJar()).toString()));
            for (Path p : Main.loaded.jars()) jars.add(Plugins.url(p).toString());
            conf.set(PipelineOptions.JARS, jars);

            // the constructor follows execution.target (remote); getExecutionEnvironment would start a local cluster
            StreamExecutionEnvironment env = new StreamExecutionEnvironment(conf, Main.loaded.loader());
            c.build(env);
            JobClient job = env.executeAsync(def.ref());
            JobStatus st = awaitRunning(client, job.getJobID(), Duration.ofMinutes(2));
            if (st != JobStatus.RUNNING) {
                System.err.println("arus: " + def.ref() + " (job " + job.getJobID() + ") did not start: " + st
                        + (restore != null ? "; the previous state is in " + restore + ", deploy a version with --restore "
                        + restore : ""));
                return 1;
            }
            System.out.println("arus: " + def.ref() + " deployed as job " + job.getJobID() + ", parallelism "
                    + def.runtime().parallelism() + (restore != null ? ", restored from " + restore : "")
                    + "; checkpoints in " + checkpoints + ", savepoints in " + savepoints);
            return 0;
        }
    }

    /** RUNNING, or the terminal status the job reached first; RESTARTING counts as failing to start. */
    static JobStatus awaitRunning(RestClusterClient<?> client, JobID id, Duration timeout) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        JobStatus st = null;
        while (System.nanoTime() < end) {
            st = client.getJobStatus(id).get(30, TimeUnit.SECONDS);
            if (st == JobStatus.RUNNING || st.isTerminalState() || st == JobStatus.RESTARTING) return st;
            Thread.sleep(500);
        }
        return st;
    }

    static int stop(String[] args) throws Exception {
        PipelineDef def = PipelineDef.load(Path.of(Main.arg(args, 1)));
        try (RestClusterClient<StandaloneClusterId> client = client(rest(args))) {
            List<JobStatusMessage> jobs = running(client, def.name());
            if (jobs.isEmpty()) {
                System.err.println("arus: no job of pipeline " + def.name() + " is running");
                return 1;
            }
            int code = 0;
            for (JobStatusMessage j : jobs) {
                try {
                    Location given = location("--savepoints", Main.opt(args, "--savepoints", null));
                    String dir = given == null ? null : given.toString();
                    if (dir == null) dir = savepointsOf(client, j.getJobId());
                    String sp = client.stopWithSavepoint(j.getJobId(), false, dir, SavepointFormatType.CANONICAL)
                            .get(10, TimeUnit.MINUTES);
                    System.out.println("arus: " + j.getJobName() + " (job " + j.getJobId() + ") stopped at savepoint " + sp);
                } catch (Exception e) {
                    System.err.println("arus: " + j.getJobName() + " (job " + j.getJobId() + ") did not stop: "
                            + Main.rootMessage(e));
                    code = 1;
                }
            }
            return code;
        }
    }

    /** Global job parameter with the savepoint directory a job was deployed with. */
    static final String SAVEPOINTS = "arus.savepoints";

    /** Global job parameter with the {@code restart-reset-after} seconds a job was deployed with. */
    static final String RESET_AFTER = "arus.restart-reset-after";

    /** The savepoint directory of a job deployed by arus, or null (the cluster's default) for any other job. */
    static String savepointsOf(RestClusterClient<?> client, JobID id) throws Exception {
        return userConfig(client, id, SAVEPOINTS);
    }

    /** A global job parameter of a job, or null. */
    static String userConfig(RestClusterClient<?> client, JobID id, String key) throws Exception {
        var res = java.net.http.HttpClient.newHttpClient().send(
                java.net.http.HttpRequest.newBuilder(URI.create(client.getWebInterfaceURL() + "/jobs/" + id + "/config"))
                        .timeout(Duration.ofSeconds(30)).build(),
                java.net.http.HttpResponse.BodyHandlers.ofString());
        if (res.statusCode() != 200) throw new java.io.IOException("GET /jobs/" + id + "/config: HTTP " + res.statusCode());
        var dir = new com.fasterxml.jackson.databind.ObjectMapper().readTree(res.body())
                .path("execution-config").path("user-config").path(key);
        return dir.isTextual() ? dir.asText() : null;
    }

    /**
     * The cluster's jobs, newest first, with snapshot progress and restarts. Ends with 10 (WARN) when a job is
     * restarting, or failed within the {@code restart-reset-after} it was deployed with (for a job deployed otherwise,
     * the one of this command): its restarts count towards the job's end.
     */
    static int status(String[] args) throws Exception {
        long defaultResetAfter = Main.Restarts.of(args).resetAfterSeconds();
        int code = 0;
        try (RestClusterClient<StandaloneClusterId> client = client(rest(args))) {
            Collection<JobStatusMessage> jobs = client.listJobs().get(30, TimeUnit.SECONDS);
            for (JobStatusMessage j : jobs.stream().sorted((a, b) -> Long.compare(b.getStartTime(), a.getStartTime())).toList())
            {
                System.out.printf("%-30s %s %-10s started %s%n", j.getJobName(), j.getJobId(), j.getJobState(),
                        java.time.Instant.ofEpochMilli(j.getStartTime()));
                if (j.getJobState().isGloballyTerminalState()) continue;
                if (j.getJobState() == JobStatus.RESTARTING) code = Main.MONITOR_WARN;
                try {
                    RestartWatch.Restarts r = RestartWatch.read(client.getWebInterfaceURL(), j.getJobId().toString());
                    if (r.count() > 0) {
                        String own = userConfig(client, j.getJobId(), RESET_AFTER);
                        long resetAfter = (own != null && own.matches("\\d{1,12}") ? Long.parseLong(own) : defaultResetAfter) * 1000;
                        boolean recent = System.currentTimeMillis() - r.lastFailure() < resetAfter;
                        if (recent) code = Main.MONITOR_WARN;
                        System.out.println("  " + (recent ? "WARN " : "") + "restarts " + r.count() + (r.lastFailure() == 0 ? ""
                                : ", last failure " + java.time.Instant.ofEpochMilli(r.lastFailure()) + ": " + r.reason()));
                    }
                } catch (Exception e) {
                    System.out.println("  restarts unavailable: " + e.getMessage());
                }
                if (j.getJobState() != JobStatus.RUNNING) continue;
                try {
                    SnapshotWatch.Progress p = SnapshotWatch.read(client.getWebInterfaceURL(), j.getJobId().toString(), List.of());
                    if (p != null) System.out.println("  snapshot " + p.describe() + (p.tables().size() > 1 ? " " + p.tables() : ""));
                } catch (Exception e) {
                    System.out.println("  snapshot progress unavailable: " + e.getMessage());
                }
            }
            return code;
        }
    }
}
