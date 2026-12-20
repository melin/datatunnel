import com.superior.datatunnel.core.SparkRun;
import java.util.List;
import java.util.concurrent.*;
import org.apache.spark.sql.SparkSession;

public class RunChecks {
    static void require(boolean value) {
        if (!value) throw new AssertionError();
    }

    public static void main(String[] args) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var permits = new Semaphore(2);
        try (var spark = SparkSession.builder().appName("isolation").master("local[2]")
                .config("spark.ui.enabled", "false").getOrCreate()) {
            var a = new SparkRun(spark, "orders", "east", permits);
            var b = new SparkRun(spark, "orders", "west", permits);
            var started = new CountDownLatch(2);
            var stop = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var first = pool.submit(() -> a.execute(s -> {
                s.range(3).createOrReplaceTempView("fixture");
                started.countDown();
                await(stop);
                return 3;
            }));
            var second = pool.submit(() -> b.execute(s -> {
                s.range(11).createOrReplaceTempView("fixture");
                started.countDown();
                await(release);
                return s.table("fixture").count();
            }));
            await(started);
            require(permits.availablePermits() == 0);
            a.cancel();
            stop.countDown();
            try {
                first.get(30, TimeUnit.SECONDS);
                throw new AssertionError();
            } catch (ExecutionException e) {
                require(e.getCause() instanceof CancellationException);
            }
            require(permits.availablePermits() == 1 && b.state() == SparkRun.State.RUNNING);
            var retry = a.nextAttempt();
            require(retry.jobId.equals(a.jobId) && retry.unitId.equals(a.unitId)
                    && !retry.runId.equals(a.runId) && retry.attempt == 2);
            require(retry.execute(s -> !s.catalog().tableExists("fixture")));
            release.countDown();
            require(second.get(30, TimeUnit.SECONDS) == 11 && permits.availablePermits() == 2);
            require(a.state() == SparkRun.State.CANCELLED);
            require(b.events().equals(List.of(SparkRun.State.PLANNED, SparkRun.State.RUNNING, SparkRun.State.SUCCEEDED)));
            System.out.println("ISOLATED cancelled=1 retry=2 other=11 permits=2");
        } finally {
            pool.shutdownNow();
        }
    }

    static void await(CountDownLatch latch) {
        try {
            require(latch.await(45, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
