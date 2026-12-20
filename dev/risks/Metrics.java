import java.util.*;
import java.util.concurrent.*;
import org.apache.spark.scheduler.*;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart;

public class Metrics {
    static final Map<String, Set<String>> jobs = new ConcurrentHashMap<>();
    static final Set<String> starts = ConcurrentHashMap.newKeySet();

    static void run(SparkSession spark, String label, int size) {
        spark.sparkContext().setJobGroup(label, label, false);
        spark.sql("DATATUNNEL SOURCE('hive') OPTIONS(databaseName='global_temp',tableName='input" + size +
            "',columns=['*']) SINK('log') OPTIONS(numRows=20)").collect();
        System.out.println("command=" + label + " sourceRows=" + size + " committed=UNKNOWN");
    }

    public static void main(String[] args) throws Exception {
        var spark = SparkSession.builder().master("local[2]").appName("R04")
                .config("spark.ui.enabled","false")
                .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate();
        spark.sparkContext().addSparkListener(new SparkListener() {
            @Override public void onOtherEvent(SparkListenerEvent e) {
                if (e instanceof SparkListenerSQLExecutionStart)
                    starts.add(Long.toString(((SparkListenerSQLExecutionStart)e).executionId()));
            }
            @Override public void onJobStart(SparkListenerJobStart e) {
                var group = e.properties().getProperty("spark.jobGroup.id");
                var execution = e.properties().getProperty("spark.sql.execution.id");
                if (group!=null && execution!=null) {
                    jobs.computeIfAbsent(group,k -> ConcurrentHashMap.newKeySet()).add(execution);
                    System.out.println("listener=" + group + " job=" + e.jobId() + " execution=" + execution);
                }
            }
        });
        var pool = Executors.newFixedThreadPool(2);
        try {
            for (int n : new int[]{3,11}) spark.range(n).createGlobalTempView("input"+n);
            run(spark,"seq3",3);
            run(spark,"seq11",11);
            var a=pool.submit(() -> run(spark,"parallel3",3));
            var b=pool.submit(() -> run(spark,"parallel11",11));
            a.get();
            b.get();
            spark.sparkContext().listenerBus().waitUntilEmpty(10000);
            var linked = new HashSet<String>();
            for (var ids : jobs.values()) {
                if (!starts.containsAll(ids) || !Collections.disjoint(linked,ids)) throw new AssertionError(jobs);
                linked.addAll(ids);
            }
            if (jobs.size()!=4) throw new AssertionError(jobs);
            System.out.println("linked="+jobs);
        } finally { pool.shutdownNow(); spark.stop(); }
    }
}
