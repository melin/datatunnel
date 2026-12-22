import com.superior.datatunnel.core.SparkJobs;
import com.superior.datatunnel.sdk.RunReport;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import org.apache.spark.sql.SparkSession;

/** Test-only loopback services. Neither SQL text nor command lines contain credentials. */
public final class IsolationProbe {
    static Properties login(String user, String env) {
        Properties p = new Properties();
        p.setProperty("user", user);
        p.setProperty("password", System.getenv(env));
        return p;
    }

    static void transfer(SparkSession spark, String from, String to, Statement target, int key)
            throws Exception {
        String sql = "DATATUNNEL OPTIONS(jobId='orders',maxRetries=0) SOURCE('" + from
            + "') OPTIONS(datasource='" + from + "',tableName='orders',syncMode='FULL',columns=['id','amount'])"
            + " SINK('" + to + "') OPTIONS(datasource='" + to
            + "',tableName='orders_stage',writeMode='APPEND',columns=['id','amount'])";
        var report = RunReport.fromJson(spark.sql(sql).first().getString(0));
        if (report.state != RunReport.State.SUCCEEDED || !Long.valueOf(2).equals(report.readRows))
            throw new AssertionError("transfer");
        try (var r = target.executeQuery("SELECT id,amount FROM orders_stage ORDER BY id")) {
            if (!r.next() || r.getInt(1)!=key || !"10.20".equals(r.getString(2))
                    || !r.next() || r.getInt(1)!=key+1 || r.getString(2)!=null || r.next())
                throw new AssertionError("wrong target");
        }
    }

    public static void main(String[] args) throws Exception {
        ProcessHandle.current().parent().orElseThrow().onExit().thenRun(() -> System.exit(143));
        int key = Integer.parseInt(args[0]);
        String mysql = "jdbc:mysql://127.0.0.1:" + Integer.parseInt(args[1])
            + "/crm?useSSL=false&allowPublicKeyRetrieval=true";
        String pg = "jdbc:postgresql://127.0.0.1:" + Integer.parseInt(args[2]) + "/postgres";
        String endpoint = "http://127.0.0.1:" + Integer.parseInt(args[3]);
        var m = login("root","MYSQL_ROOT_PASSWORD");
        var p = login("postgres","POSTGRES_PASSWORD");
        try (var db1 = DriverManager.getConnection(mysql,m);
             var db2 = DriverManager.getConnection(pg,p);
             var left = db1.createStatement(); var right = db2.createStatement();
             var spark = SparkSession.builder().master("local[2]").appName("isolation")
                    .config("spark.ui.enabled","false")
                    .config("spark.hadoop.fs.s3a.path.style.access","true")
                    .config("spark.hadoop.fs.s3a.connection.ssl.enabled","false")
                    .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
            if (!spark.version().equals(args[4]) || Runtime.version().feature()!=Integer.parseInt(args[5])
                    || !scala.util.Properties.versionNumberString().equals(args[6]))
                throw new AssertionError("runtime mismatch");
            for (var stmt : List.of(left,right)) {
                stmt.execute("CREATE TABLE orders(id INT PRIMARY KEY, amount DECIMAL(12,2))");
                stmt.execute("CREATE TABLE orders_stage(id INT PRIMARY KEY, amount DECIMAL(12,2))");
                stmt.execute("INSERT INTO orders VALUES("+key+",10.20),("+(key+1)+",NULL)");
            }
            String opts = "endpoint='"+endpoint+"',region='us-east-1',format='CSV',header=true,";
            spark.sql("DATATUNNEL SOURCE('minio') OPTIONS("+opts+"paths=['s3a://dt-q23/input/']) "
                    + "SINK('minio') OPTIONS("+opts+"path='s3a://dt-q23/output/',fileCount=1,writeMode='APPEND')").collect();
            SparkJobs.bind(spark, Map.of("mysql",new SparkJobs.Endpoint("mysql",mysql,m),
                    "postgresql",new SparkJobs.Endpoint("postgresql",pg,p)),1);
            try {
                transfer(spark, "postgresql", "mysql", left, key);
                Files.createFile(Path.of("ready"));
                if ("cancel".equals(args[7])) {
                    right.execute("CREATE FUNCTION pause_write() RETURNS trigger LANGUAGE plpgsql AS $$ "
                            + "BEGIN PERFORM pg_sleep(300); RETURN NEW; END $$");
                    right.execute("CREATE TRIGGER hold BEFORE INSERT ON orders_stage FOR EACH ROW EXECUTE FUNCTION pause_write()");
                } else {
                    while (!Files.exists(Path.of("resume"))) Thread.sleep(100);
                }
                transfer(spark, "mysql", "postgresql", right, key);
                System.out.println("PASS survivor");
            } finally {
                SparkJobs.unbind(spark);
            }
        }
    }
}
