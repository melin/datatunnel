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
            System.out.println("REPORT read=3,11 committed=UNKNOWN failed=1");
        } finally {
            pool.shutdownNow();
        }
    }
}
