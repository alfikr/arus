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
        String url = Main.opt(args, "--flink", System.getenv("ARUS_FLINK"));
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

    /** A path or URI as a URI the cluster understands; a plain local path becomes file://. */
    static String uri(String s) {
        if (s == null) return null;
        if (s.matches("[a-zA-Z][a-zA-Z0-9+.-]*://.*")) return s;
        return Path.of(s).toAbsolutePath().toUri().toString();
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
        String checkpoints = uri(Main.opt(args, "--checkpoints", null));
        if (checkpoints == null)
            throw new IllegalArgumentException("--checkpoints URI is required: storage the cluster can reach, e.g. s3://... "
                    + "or a shared file system");
        checkpoints = checkpoints.replaceAll("/+$", "") + "/" + def.name();
        String savepoints = uri(Main.opt(args, "--savepoints", checkpoints + "/savepoints"));
        String restore = uri(Main.opt(args, "--restore", null));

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
            Main.jobConfig(conf, def, checkpoints);
            conf.setString("execution.checkpointing.savepoint-dir", savepoints);
            // the REST stop reads savepoint-dir from the cluster's configuration, not the job's; arus stop finds it here
            conf.set(PipelineOptions.GLOBAL_JOB_PARAMETERS, java.util.Map.of(SAVEPOINTS, savepoints));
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
                    String dir = uri(Main.opt(args, "--savepoints", null));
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

    /** The savepoint directory of a job deployed by arus, or null (the cluster's default) for any other job. */
    static String savepointsOf(RestClusterClient<?> client, JobID id) throws Exception {
        var res = java.net.http.HttpClient.newHttpClient().send(
                java.net.http.HttpRequest.newBuilder(URI.create(client.getWebInterfaceURL() + "/jobs/" + id + "/config"))
                        .timeout(Duration.ofSeconds(30)).build(),
                java.net.http.HttpResponse.BodyHandlers.ofString());
        if (res.statusCode() != 200) throw new java.io.IOException("GET /jobs/" + id + "/config: HTTP " + res.statusCode());
        var dir = new com.fasterxml.jackson.databind.ObjectMapper().readTree(res.body())
                .path("execution-config").path("user-config").path(SAVEPOINTS);
        return dir.isTextual() ? dir.asText() : null;
    }

    static int status(String[] args) throws Exception {
        try (RestClusterClient<StandaloneClusterId> client = client(rest(args))) {
            Collection<JobStatusMessage> jobs = client.listJobs().get(30, TimeUnit.SECONDS);
            for (JobStatusMessage j : jobs.stream().sorted((a, b) -> Long.compare(b.getStartTime(), a.getStartTime())).toList())
                System.out.printf("%-30s %s %-10s started %s%n", j.getJobName(), j.getJobId(), j.getJobState(),
                        java.time.Instant.ofEpochMilli(j.getStartTime()));
            return 0;
        }
    }
}
