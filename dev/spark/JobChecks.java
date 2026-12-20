import com.superior.datatunnel.core.SparkJobs;
import com.superior.datatunnel.sdk.*;
import java.sql.*;
import java.util.*;
import org.apache.spark.sql.SparkSession;

/** Each invocation owns fresh in-memory databases or dedicated loopback test containers. */
public class JobChecks {
    static List<String> rows(Connection target) throws Exception {
        List<String> result = new ArrayList<>();
        try (var stmt = target.createStatement();
             var values = stmt.executeQuery("SELECT id,amount FROM orders_stage ORDER BY id")) {
            while (values.next()) result.add(values.getInt(1) + "=" + values.getBigDecimal(2));
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        boolean external = args.length == 2;
        String src = external ? "mysql" : "h2";
        String dst = external ? "postgresql" : "h2";
        String in = external ? "jdbc:mysql://127.0.0.1:" + Integer.parseInt(args[0]) + "/crm?useSSL=false"
                : "jdbc:h2:mem:crm;DATABASE_TO_LOWER=TRUE";
        String out = external ? "jdbc:postgresql://127.0.0.1:" + Integer.parseInt(args[1]) + "/postgres"
                : "jdbc:h2:mem:warehouse;DATABASE_TO_LOWER=TRUE";
        Properties reader = new Properties(), writer = new Properties();
        if (external) {
            reader.setProperty("user","root");
            writer.setProperty("user","postgres");
        }
        try (var from = DriverManager.getConnection(in, reader);
             var target = DriverManager.getConnection(out, writer);
             var insert = from.createStatement(); var check = target.createStatement();
             var spark = SparkSession.builder().master("local[2]").appName("job-entry")
                     .config("spark.ui.enabled","false")
                     .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
            insert.execute("CREATE TABLE orders(id INT PRIMARY KEY, amount DECIMAL(12,2))");
            insert.execute("INSERT INTO orders VALUES(4,3.45),(2,10.20),(9,0.00)");
            check.execute("CREATE TABLE orders_stage(id INT PRIMARY KEY, amount DECIMAL(12,2))");
            SparkJobs.bind(spark,Map.of("crm",new SparkJobs.Endpoint(src,in,reader),
                    "warehouse",new SparkJobs.Endpoint(dst,out,writer)),1);
            String sql = "DATATUNNEL OPTIONS(jobId='orders',maxRetries=0) SOURCE('" + src
                    + "') OPTIONS(datasource='crm',tableName='orders',syncMode='FULL',columns=['id','amount']) SINK('"
                    + dst + "') OPTIONS(datasource='warehouse',tableName='orders_stage',writeMode='APPEND',columns=['id','amount']);";
            var spec = DataTunnelJobSpec.builder().jobId("orders").option("maxRetries",0)
                    .source(SourceSpec.of(src).option("tableName","orders").option("syncMode","FULL")
                            .option("columns",List.of("id","amount")).option("datasource","crm"))
                    .sink(SinkSpec.of(dst).option("tableName","orders_stage").option("writeMode","APPEND")
                            .option("columns",List.of("id","amount")).option("datasource","warehouse")).build();
            String json = JobJson.write(spec);
            for (var candidate: List.of(JobSql.parse(sql), JobJson.read(json), spec)) {
                var plan = SparkJobs.plan(candidate);
                if (!json.equals(JobJson.write(plan.job)) || plan.parallelism != 1 ||
                        !plan.writeModes.equals(List.of("APPEND"))) throw new AssertionError("plan");
            }
            try {
                SparkJobs.submitJson(spark,json.replace("\"maxRetries\":0","\"maxRetries\":\"bad\""));
                throw new AssertionError("type accepted");
            } catch (IllegalArgumentException expected) {
                if (!expected.getMessage().contains("options.maxRetries requires integer") || !rows(target).isEmpty())
                    throw expected;
            }
            var ids = new HashSet<String>();
            for (int i=0; i<3; i++) {
                RunReport report = i==0 ? RunReport.fromJson(spark.sql(sql).first().getString(0))
                        : i==1 ? SparkJobs.submitJson(spark,json) : SparkJobs.submit(spark,spec);
                if (report.state != RunReport.State.SUCCEEDED || !ids.add(report.runId)
                        || !Long.valueOf(3).equals(report.readRows) || report.committedRows != null)
                    throw new AssertionError("report " + report.state + " " + report.readRows);
                var actual = rows(target);
                if (!actual.equals(List.of("2=10.20","4=3.45","9=0.00"))) throw new AssertionError(actual);
                check.executeUpdate("DELETE FROM orders_stage");
            }
            SparkJobs.unbind(spark);
            System.out.println("EQUIVALENT " + src + " -> " + dst + " plans=3 runs=3 keys=2,4,9 committed=UNKNOWN");
        }
    }
}
