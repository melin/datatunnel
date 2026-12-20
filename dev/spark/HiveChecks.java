import io.github.melin.jobserver.spark.api.JobServerLogEvent;
import io.github.melin.jobserver.spark.api.LogLevel;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.SparkSession;

/** Local fixtures only. Never execute a statement containing a credential reference. */
public class HiveChecks {
    public static void main(String[] args) throws Exception {
        var output = new LinkedBlockingQueue<String>();
        var spark = SparkSession.builder().master("local[2]").appName("M5")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions", "com.superior.datatunnel.core.DataTunnelExtensions")
                .getOrCreate();
        spark.sparkContext().addSparkListener(new SparkListener() {
            @Override public void onOtherEvent(SparkListenerEvent event) {
                if (event instanceof JobServerLogEvent) {
                    var log = (JobServerLogEvent) event;
                    if (log.getLogLevel() == LogLevel.STDOUT) output.add(log.getMessage());
                }
            }
        });
        try {
            spark.sql("create table m5_rows (id int, caption string) using parquet");
            spark.sql("SELECT * FROM VALUES (1,'A'),(2,'B') AS t(id,caption)").createTempView("fixture");
            String source = "WITH picked AS (SELECT * FROM fixture) "
                    + "DATATUNNEL SOURCE('hive') OPTIONS(tableName='picked',columns=['*']) ";
            spark.sql(source + "SINK('hive') OPTIONS(databaseName='default',tableName='m5_rows',writeMode='append')").collect();
            spark.sql(source + "SINK('log') OPTIONS(numRows=10)").collect();
            String line = output.poll(10, TimeUnit.SECONDS);
            if (line == null) throw new AssertionError("missing Log event");
            var logged = line.lines().filter(s -> s.startsWith("|")).skip(1)
                    .map(s -> s.replace(" ","")).sorted().collect(Collectors.toList());
            var saved = spark.sql("select * from m5_rows order by id").collectAsList().stream()
                    .map(r -> "|" + r.getInt(0) + "|" + r.getString(1) + "|").collect(Collectors.toList());
            if (!saved.equals(java.util.List.of("|1|A|","|2|B|")) || !saved.equals(logged))
                throw new AssertionError(saved + " vs " + logged);
            try {
                spark.sql("DATATUNNEL SOURCE('log') OPTIONS(columns=['*']) SINK('log') OPTIONS(numRows=10)").collect();
                throw new AssertionError("Log read accepted");
            } catch (Exception invalid) {
                if (!invalid.toString().contains("Missing source: log")) throw invalid;
            }
            System.out.println("PASS Hive to table and Log " + saved);
        } finally {
            spark.stop();
        }
    }
}
