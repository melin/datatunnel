import com.superior.datatunnel.core.SparkRun;
import com.superior.datatunnel.sdk.RunReport;
import java.util.concurrent.*;
import org.apache.spark.sql.SparkSession;

public class ReportChecks {
    public static void main(String[] args) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var permits = new Semaphore(2);
        try (var spark = SparkSession.builder().appName("reports").master("local[2]")
                .config("spark.ui.enabled", "false").getOrCreate()) {
            var a = new SparkRun(spark, "orders", "small", permits);
            var b = new SparkRun(spark, "orders", "large", permits);
            var x = pool.submit(() -> a.transfer(s -> s.range(3).toDF(), data -> data.collectAsList()));
            var y = pool.submit(() -> b.transfer(s -> s.range(11).toDF(), data -> data.collectAsList()));
            RunReport one = x.get(60, TimeUnit.SECONDS), two = y.get(60, TimeUnit.SECONDS);
            if (one.runId.equals(two.runId) || one.readRows != 3L || two.readRows != 11L
                    || one.committedRows != null || two.committedRows != null) throw new AssertionError();
            var failed = new SparkRun(spark, "orders", "failed", permits);
            try {
                failed.transfer(s -> s.range(1).toDF(), data -> {throw new IllegalStateException("injected");});
                throw new AssertionError();
            } catch (IllegalStateException e) {
                if (failed.report().state != RunReport.State.FAILED || failed.report().committedRows != null
                        || permits.availablePermits() != 2) throw new AssertionError();
            }
            var unknown = new SparkRun(spark, "orders", "orders.1-3", permits);
            String url = "jdbc:h2:mem:receipts;DB_CLOSE_DELAY=-1";
            try {
                unknown.transfer(s -> s.range(3).toDF(), data -> {
                    data.write().mode("append").jdbc(url, "receipts", new java.util.Properties());
                    throw new IllegalStateException("lost receipt");
                });
                throw new AssertionError();
            } catch (IllegalStateException lost) {
                if (!"lost receipt".equals(lost.getMessage())) throw lost;
            }
            try {
                unknown.nextAttempt();
                throw new AssertionError("replayed append");
            } catch (IllegalStateException blocked) {
                var report = unknown.report();
                if (!blocked.getMessage().contains(report.runId) || report.committedRows != null
                        || !"orders.1-3".equals(report.origins.get("reconcileUnit"))) throw blocked;
            }
            if (spark.read().jdbc(url, "receipts", new java.util.Properties()).count()!=3) throw new AssertionError();
            var interrupted = new SparkRun(spark, "orders", "read", permits);
            try {
                interrupted.transfer(s -> {throw new IllegalStateException("read interrupted");},
                        data -> {throw new AssertionError("empty write");});
                throw new AssertionError();
            } catch (IllegalStateException failure) {
                if (interrupted.report().readRows != null || interrupted.report().committedRows != null
                        || interrupted.nextAttempt().attempt!=2) throw failure;
            }
            System.out.println("PASS lost receipt=3 blocked retry, read failure=unknown");
            System.out.println("REPORT read=3,11 committed=UNKNOWN failed=1");
        } finally {
            pool.shutdownNow();
        }
    }
}
