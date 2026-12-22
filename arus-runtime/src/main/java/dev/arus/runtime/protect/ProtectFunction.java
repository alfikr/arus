package dev.arus.runtime.protect;

import dev.arus.runtime.expr.Expr;
import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.Secrets;
import java.io.ByteArrayOutputStream;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The protect operator (spec §5.10 "Di mana enkripsi terjadi"): chained to the source, it encrypts, tokenizes,
 * redacts, scrambles, drops and derives before a record is ever serialized, so plaintext of a protected field never crosses
 * the network, enters state or reaches a checkpoint. Record ids built from protected key columns are rebuilt from
 * the protected values.
 */
public final class ProtectFunction extends RichMapFunction<ArusRecord, ArusRecord> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProtectFunction.class);

    private final ProtectPlan plan;
    private transient FieldCrypto crypto;
    private transient Map<String, Redactor[]> redactors;
    private transient Map<String, Counter[][]> redactCounters;
    private transient Map<String, Counter[]> deriveWithheld;
    private transient Map<String, Expr.Evaluator[]> derivers;
    private transient Map<String, Counter> deriveErrors;
    private transient MetricGroup metrics;

    public ProtectFunction(ProtectPlan plan) { this.plan = plan; }

    @Override
    public void open(OpenContext ctx) {
        if (plan.needsKey) {
            crypto = new FieldCrypto(Keyring.parse(Secrets.system().resolve("protect.key", plan.keyReference)));
            String rng = new SecureRandom().getAlgorithm();
            if (!rng.equals("DRBG"))
                LOG.warn("default SecureRandom is {}, not DRBG: randomized encryption costs several times more "
                        + "(start the JVM with -Djava.security.egd=file:/dev/./urandom; spec §5.10 Runtime)", rng);
        }
        MetricGroup g = getRuntimeContext().getMetricGroup();
        redactors = new HashMap<>();
        redactCounters = new HashMap<>();
        deriveWithheld = new HashMap<>();
        derivers = new HashMap<>();
        deriveErrors = new HashMap<>();
        metrics = g;
        for (ProtectPlan.TablePlan t : plan.tables.values()) {
            Redactor[] rs = new Redactor[t.names().length];
            Counter[][] rc = new Counter[t.names().length][];
            Counter[] dc = new Counter[t.names().length];
            Expr.Evaluator[] ev = new Expr.Evaluator[t.names().length];
            for (int i = 0; i < rs.length; i++) {
                if (t.ops()[i] == ProtectPlan.REDACT) {
                    rs[i] = new Redactor(t.patterns()[i]);
                    List<String> ps = rs[i].patterns();
                    rc[i] = new Counter[ps.size()];
                    for (int k = 0; k < ps.size(); k++)
                        rc[i][k] = g.addGroup("field", t.names()[i]).addGroup("pattern", ps.get(k)).counter("redact_matches_total");
                } else if (t.ops()[i] == ProtectPlan.DERIVE) {
                    dc[i] = g.addGroup("field", t.names()[i]).counter("derive_withheld_total");
                    ev[i] = t.derivations()[i].compiled().evaluator();
                }
            }
            redactors.put(t.name(), rs);
            redactCounters.put(t.name(), rc);
            deriveWithheld.put(t.name(), dc);
            derivers.put(t.name(), ev);
        }
    }

    @Override
    public ArusRecord map(ArusRecord r) {
        ProtectPlan.TablePlan t = plan.tables.get(r.table());
        if (t == null) return r;
        if (r.op() == ArusRecord.Op.TRUNCATE)   // no row to protect: the protected width, all NULL
            return new ArusRecord(r.table(), r.op(), new Object[t.names().length], null, r.recordId(), r.eventTime(),
                    r.position(), r.committedAt(), r.snapshot());
        Object[] values = row(t, r.values(), true);
        Object[] before = r.before() == null ? null : row(t, r.before(), false);
        String id = r.recordId();
        if (t.pkProtected()) {
            StringBuilder b = new StringBuilder(r.table()).append(':');
            for (int k = 0; k < t.pkOut().length; k++) {
                Object v = values[t.pkOut()[k]];
                b.append(k == 0 ? "" : ",").append(v instanceof byte[] a ? HexFormat.of().formatHex(a) : v);
            }
            id = b.toString();
        } else if (t.hashRecordId()) {
            id = r.table() + "#" + HexFormat.of().formatHex(crypto.recordHash(plainRow(t, r.values())), 0, 12);
        }
        return new ArusRecord(r.table(), r.op(), values, before, id, r.eventTime(), r.position(), r.committedAt(), r.snapshot());
    }

    private Object[] row(ProtectPlan.TablePlan t, Object[] in, boolean count) {
        Object[] out = new Object[t.names().length];
        for (int i = 0; i < out.length; i++) {
            Object v = t.source()[i] < 0 ? null : in[t.source()[i]];
            out[i] = switch (t.ops()[i]) {
                case ProtectPlan.COPY -> v;
                case ProtectPlan.ENCRYPT -> crypto.protect(t.modes()[i], t.names()[i], t.plainTypes()[i], v);
                case ProtectPlan.SCRAMBLE -> {
                    String field = t.names()[i];
                    LogicalType type = t.plainTypes()[i];
                    yield t.scramblers()[i].scramble(type, v, (plain, c) -> crypto.scrambleBlock(field, plain, c));
                }
                case ProtectPlan.REDACT -> {
                    Redactor.Result res = redactors.get(t.name())[i].redact((String) v);
                    if (count) {
                        Counter[] c = redactCounters.get(t.name())[i];
                        for (int k = 0; k < c.length; k++) if (res.matches()[k] > 0) c[k].inc(res.matches()[k]);
                    }
                    yield res.text();
                }
                default -> {
                    Derivation d = t.derivations()[i];
                    Object res;
                    try {
                        res = derivers.get(t.name())[i].eval(in);
                    } catch (Expr.EvalError e) {
                        String field = t.names()[i];
                        if (count) deriveErrors.computeIfAbsent(field + "/" + e.kind, k -> metrics
                                .addGroup("field", field).addGroup("error", e.kind).counter("expression_errors_total")).inc();
                        res = null;
                    }
                    if (count && d.opensWhole(res, in)) deriveWithheld.get(t.name())[i].inc();
                    yield d.apply(res, in);
                }
            };
        }
        return out;
    }

    /** Length-prefixed plaintext of the source row, the input of the keyed record id hash. */
    private static byte[] plainRow(ProtectPlan.TablePlan t, Object[] in) {
        ByteArrayOutputStream b = new ByteArrayOutputStream(64);
        LogicalType[] types = t.sourceTypes();
        for (int i = 0; i < in.length; i++) {
            if (in[i] == null) {
                b.write(0xFF);
                continue;
            }
            byte[] x = PlainCodec.encode(types[i], in[i]);
            b.write(x.length >>> 8);
            b.write(x.length);
            b.writeBytes(x);
        }
        return b.toByteArray();
    }
}
