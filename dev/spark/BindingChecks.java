import com.superior.datatunnel.core.SparkJobs;
import com.superior.datatunnel.sdk.JobSql;
import com.superior.datatunnel.sdk.RunReport;
import java.sql.DriverManager;
import java.util.*;
import org.apache.spark.sql.SparkSession;

public class BindingChecks {
    public static void main(String[] args) throws Exception {
        String url = "jdbc:h2:mem:bound;DATABASE_TO_LOWER=TRUE";
        String secret = UUID.randomUUID() + "${param.never}";
        try (var db = DriverManager.getConnection(url, "sa", secret);
             var stmt = db.createStatement();
             var spark = SparkSession.builder().master("local[2]").appName("bindings")
                     .config("spark.ui.enabled","false")
                     .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
            stmt.execute("CREATE TABLE orders(id INT PRIMARY KEY, amount DECIMAL(12,2))");
            stmt.execute("INSERT INTO orders VALUES(2,10.20),(4,3.45),(9,0.00)");
            stmt.execute("CREATE TABLE orders_stage(id INT PRIMARY KEY, amount DECIMAL(12,2))");
            Properties props = new Properties();
            props.setProperty("user","sa");
            props.setProperty("password","${secret.crm.password}");
            var endpoint = new SparkJobs.Endpoint("h2",url,props);
            Map<String,Object> values = Map.of("secret.crm.password",secret,"param.start",4,
                    "conf.stop",9,"env.table","orders");
            var calls = new HashSet<String>();
            SparkJobs.bind(spark, name -> name.equals("crm") ? endpoint : null, (domain,key) -> {
                if (!calls.add(domain+"."+key)) throw new AssertionError("duplicate resolution");
                return values.get(domain+"."+key);
            },1);
            String sql = "/* window */ DATATUNNEL OPTIONS(jobId='orders') SOURCE('h2') OPTIONS("
                    + "datasource='crm',tableName='${env.table}',columns=['id','amount'],windowColumn='id',"
                    + "windowStart='${param.start}',windowEnd='${conf.stop}') "
                    + "SINK('h2') OPTIONS(datasource='crm',tableName='orders_stage',columns=['id','amount'])";
            try {
                SparkJobs.submit(spark, JobSql.parse(sql.replace("param.start","param.absent")));
                throw new AssertionError("missing value accepted");
            } catch (IllegalArgumentException e) {
                if (!e.getMessage().contains("source.options.windowStart unresolved param.absent")) throw e;
            }
            calls.clear();
            stmt.execute("CREATE TABLE watermark(id INT)");
            stmt.execute("INSERT INTO watermark VALUES(81)");
            for (String verb : List.of("VALIDATE", "EXPLAIN")) {
                String text = spark.sql(verb+" "+sql.replace("orders_stage","absent_target")).first().getString(0);
                var report = new com.fasterxml.jackson.databind.ObjectMapper().readTree(text);
                if (text.contains(secret) || !report.path("permissions").asText().equals("UNKNOWN")
                        || !report.path("plan").path("read").asText().equals("FULL")
                        || !report.path("capabilities").get(0).asText().equals("AT_LEAST_ONCE")
                        || report.path("columnDifferences").size()!=2)
                    throw new AssertionError("missing preflight details");
                calls.clear();
                if (!JobChecks.rows(db).isEmpty()) throw new AssertionError("unexpected writes");
                try (var tables = db.getMetaData().getTables(null,null,"absent_target",null);
                     var marks = stmt.executeQuery("SELECT id FROM watermark")) {
                    if (tables.next() || !marks.next() || marks.getInt(1)!=81 || marks.next())
                        throw new AssertionError("preflight changed state");
                }
            }
            SparkJobs.bind(spark, Map.of("crm",new SparkJobs.Endpoint("missing","jdbc:missing:test",new Properties())),1);
            try {
                spark.sql("VALIDATE "+sql.replace("'h2'","'missing'").replace("${env.table}","orders")
                        .replace("'${param.start}'","4").replace("'${conf.stop}'","9")).collect();
                throw new AssertionError("missing driver accepted");
            } catch (IllegalArgumentException expected) {
                if (!expected.getMessage().contains("JDBC driver unavailable")) throw expected;
            }
            SparkJobs.bind(spark, name -> endpoint, (domain,key) -> {
                if (!calls.add(domain+"."+key)) throw new AssertionError("duplicate resolution");
                return values.get(domain+"."+key);
            },1);
            System.out.println("PREFLIGHT unknown permission, absent target, watermark=81, missing driver rejected");
            String json = spark.sql(sql).first().getString(0);
            var result = RunReport.fromJson(json);
            if (json.contains(secret) || json.contains("param.never") || !calls.equals(values.keySet())
                    || !"param.start Integer".equals(result.origins.get("source.options.windowStart"))
                    || !"secret.crm.password [redacted]".equals(result.origins.get("source.connection.password"))
                    || !JobChecks.rows(db).equals(List.of("4=3.45"))) throw new AssertionError("binding");
            SparkJobs.unbind(spark);
            System.out.println("BOUND [4,9) rows=1 redacted");
        }
    }
}
