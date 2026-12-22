package dev.arus.connector.jdbc;

import dev.arus.spi.Problem;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * What a target's constraints across rows mean for replication (roadmap M1.5 finding 8).
 *
 * The sink writes row by row: the changes of one checkpoint and one sink subtask go in one transaction, in no
 * particular order across rows, and rows that hash to different subtasks go in different transactions. A source
 * transaction that is consistent as a whole can pass through states such a constraint refuses; the commit fails,
 * the restored job commits the same changes again, and after the restarts run out the pipeline stops.
 *
 * <ul>
 *   <li>A unique constraint besides the primary key refuses two rows swapping a value, or one row taking a value
 *       another row gives up, unless it is checked only at commit ({@code DEFERRABLE INITIALLY DEFERRED}, PostgreSQL)
 *       and all rows go through one subtask. Otherwise: a warning, since many tables never move unique values.</li>
 *   <li>A foreign key between two tables of the pipeline: with more than one sink subtask, parent and child rows are
 *       committed in different transactions in either order; that is an error. With one subtask the snapshot still
 *       reads the tables chunk by chunk over several checkpoints, so a child can arrive before its parent: a
 *       warning.</li>
 *   <li>A foreign key to a table outside the pipeline: rows are accepted only if the parent is already there. A
 *       foreign key of another table to a replicated table: a delete at the source fails while the target holds
 *       children, unless the key cascades or sets NULL. Warnings.</li>
 * </ul>
 *
 * Under {@code write_mode: ordered} (one sink subtask, changes applied in source order) a unique constraint the
 * source also enforces holds for every change, and only the snapshot remains: its chunks are read at different
 * moments, so a value that moves between rows while the snapshot runs can be refused. That is a milder warning.
 */
final class TargetConstraints {
    private TargetConstraints() {}

    /**
     * @param target  the target table, {@code schema.table}
     * @param targets every target table of the pipeline, {@code schema.table}
     */
    static List<Problem> check(String at, String target, TargetCatalog.Constraints k, Set<String> targets, int parallelism,
                               boolean ordered, boolean foreignKeysIgnored, String onDelete, Dialect d) {
        List<Problem> p = new ArrayList<>();
        for (TargetCatalog.Unique u : k.uniques()) {
            if (u.deferred() && parallelism == 1) continue;
            if (ordered && parallelism == 1) {
                p.add(Problem.warning(at, "unique " + u.name() + " " + u.columns() + " on " + target + ": write_mode ordered "
                        + "applies changes in source order, which holds it if the source enforces the same constraint "
                        + "without deferring it; but the snapshot reads rows at different moments, so a value moved "
                        + "between rows while it runs can be refused and stop the pipeline"));
                continue;
            }
            String why = u.deferred()
                    ? "it is checked at commit, but with sink parallelism " + parallelism + " rows that hash to different "
                            + "subtasks are committed separately"
                    : "it is checked row by row";
            String fix = d == Dialect.POSTGRES
                    ? "drop it on the replica, or make it DEFERRABLE INITIALLY DEFERRED with sink parallelism 1"
                    : "drop it on the replica";
            fix += ", or use write_mode ordered (sink parallelism 1) if the source enforces it too";
            p.add(Problem.warning(at, "unique " + u.name() + " " + u.columns() + " on " + target + ": " + why + ", so a "
                    + "source transaction that swaps or moves values between rows is refused and stops the pipeline; "
                    + fix));
        }
        // foreign_keys: ignore: the sink's session does not check them (plugin-level warning in JdbcSinkPlugin)
        if (foreignKeysIgnored) return p;
        for (TargetCatalog.ForeignKey f : k.foreignKeys()) {
            String fk = "foreign key " + f.name() + " " + f.columns() + " of " + target + " to " + f.parent();
            if (targets.contains(f.parent())) {
                if (parallelism > 1)
                    p.add(Problem.error(at, fk + ": both tables are replicated, and with sink parallelism " + parallelism
                            + " parent and child rows are committed in separate transactions in either order; drop the "
                            + "foreign key on the replica, use sink parallelism 1, or set foreign_keys: ignore"));
                else
                    p.add(Problem.warning(at, fk + ": both tables are replicated; the snapshot reads them chunk by chunk "
                            + "over several checkpoints, so a child row can arrive before its parent and stop the "
                            + "pipeline; drop the foreign key on the replica, or set foreign_keys: ignore"));
            } else {
                p.add(Problem.warning(at, fk + ": " + f.parent() + " is not written by this pipeline, so a row is refused "
                        + "unless its parent is already in the target"));
            }
        }
        if (onDelete.equals("delete"))
            for (TargetCatalog.Referrer r : k.referrers())
                if (!r.yields() && !targets.contains(r.child()))
                    p.add(Problem.warning(at, "foreign key " + r.name() + " of " + r.child() + " refers to " + target
                            + ": a row deleted at the source cannot be deleted in the target while " + r.child()
                            + " refers to it, and the pipeline stops"));
        return p;
    }
}
