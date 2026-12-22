import java.util.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import java.util.concurrent.*;
import org.apache.spark.scheduler.*;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart;

public class Metrics {
    static final Map<String, Set<String>> jobs = new ConcurrentHashMap<>();
    static final Set<String> starts = ConcurrentHashMap.newKeySet();

    static final ThreadLocal<String> result = new ThreadLocal<>();
    static final ThreadLocal<String> report = new ThreadLocal<>();
    static final Set<String> runs = ConcurrentHashMap.newKeySet();

    static void verify(String state, String rows) throws Exception {
        var records = new ObjectMapper().readTree(report.get());
        var record = records.get(0);
        if (records.size() != 1 || !state.equals(record.path("status").asText())
                || !rows.equals(record.path("readRows").asText())
                || !"UNKNOWN".equals(record.path("committedRows").asText())
                || !runs.add(UUID.fromString(record.get("runId").asText()).toString()))
            throw new AssertionError(records);
        report.remove();
    }

    static void run(SparkSession spark, String label, int size) throws Exception {
        spark.sparkContext().setJobGroup(label, label, false);
        spark.sql("DATATUNNEL SOURCE('hive') OPTIONS(databaseName='global_temp',tableName='input" + size +
            "',columns=['*']) SINK('log') OPTIONS(numRows=20)").collect();
        verify("SUCCEEDED", String.valueOf(size));
        var actual = new ArrayList<Long>();
        var matcher = java.util.regex.Pattern.compile("(?m)^\\|\\s*(\\d+)\\s*\\|").matcher(result.get());
        while (matcher.find()) actual.add(Long.valueOf(matcher.group(1)));
        Collections.sort(actual);
        if (actual.size() != size) throw new AssertionError(actual);
        for (int i = 0; i < size; i++) if (actual.get(i) != i) throw new AssertionError(actual);
        result.remove();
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
        var capture = new AbstractAppender("capture", null, null, false, Property.EMPTY_ARRAY) {
            public void append(LogEvent e) {
                String msg = e.getMessage().getFormattedMessage();
                if (msg.startsWith("execution metrics:")) report.set(msg.substring("execution metrics:".length()));
                if (msg.startsWith("log sink result:")) result.set(msg);
            }
        };
        capture.start();
        spark.sparkContext().setLogLevel("INFO");
        var logger = (org.apache.logging.log4j.core.Logger)LogManager.getRootLogger();
        logger.addAppender(capture);
        var pool = Executors.newFixedThreadPool(2);
        try {
            for (int n : new int[]{3,11}) spark.range(n).createGlobalTempView("input"+n);
            run(spark,"seq3",3);
            run(spark,"seq11",11);
            var a=pool.submit(() -> {run(spark,"parallel3",3); return null;});
            var b=pool.submit(() -> {run(spark,"parallel11",11); return null;});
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
            try {
                spark.sql("DATATUNNEL SOURCE('hive') OPTIONS(databaseName='global_temp',tableName='input3',"
                    + "columns=['*']) SINK('log') OPTIONS(columns=['id','missing_q1'])").collect();
                throw new AssertionError("unresolved column accepted");
            } catch (Exception expected) {
                if (!expected.toString().contains("missing_q1")) throw expected;
                verify("FAILED","UNKNOWN");
            }
            if (!spark.sql("SHOW VIEWS").filter("viewName LIKE 'tdl_datatunnel_%'").collectAsList().isEmpty())
                throw new AssertionError("leaked output view");
            System.out.println("PASS isolated reports, row sets and view cleanup");
        } finally {
            logger.removeAppender(capture);
            capture.stop();
            pool.shutdownNow();
            spark.stop();
        }
    }
}
