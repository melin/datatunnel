import com.superior.datatunnel.api.JdbcDialectProvider;
import com.superior.datatunnel.common.jdbc.DriverBundle;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

public class DriverChecks {
    public static final class Dialect implements JdbcDialectProvider {
        public String identifier() { return "h2"; }
        public String quote(String name) { return "\"" + name.replace("\"","\"\"") + "\""; }
    }

    private static void reject(JavaSparkContext sc, String driver, Path file, String reason) throws Exception {
        try {
            DriverBundle.distribute(sc.sc(),driver,file);
            throw new AssertionError("accepted " + file);
        } catch (IOException expected) {
            if (!expected.getMessage().contains(reason) || !sc.sc().listFiles().isEmpty()) throw expected;
        }
    }

    public static void main(String[] args) throws Exception {
        Path jar = Path.of(args[0]);
        try (var spark = SparkSession.builder().master("local-cluster[2,1,1024]").appName("driver")
                .config("spark.ui.enabled","false").config("spark.executor.memory","512m")
                .config("spark.executor.extraJavaOptions","-XX:ActiveProcessorCount=2")
                .config("spark.executor.extraClassPath",args[1])
                .config("spark.scheduler.minRegisteredResourcesRatio","1.0")
                .config("spark.task.maxFailures","1").getOrCreate()) {
            var sc = JavaSparkContext.fromSparkContext(spark.sparkContext());
            var dialect = JdbcDialectProvider.lookup("h2");
            reject(sc,"org.h2.Driver",Path.of("missing.jar"),"missing.jar");
            reject(sc,"absent.Driver",jar,"absent.Driver");
            var conflict = Files.copy(jar, Path.of("conflict_2.12.jar"));
            reject(sc,"org.h2.Driver",conflict,"Scala");
            var bundle = DriverBundle.distribute(sc.sc(),"org.h2.Driver",jar);
            long deadline = System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
            while (sc.sc().getExecutorMemoryStatus().size()<3) {
                if (System.nanoTime()>deadline) throw new AssertionError("two executors did not register");
                Thread.sleep(100);
            }
            var versions = sc.parallelize(List.of(1,2,3,4,5,6,7,8),8).map(i ->
                bundle.withConnection("jdbc:h2:mem:test"+i,new Properties(), db -> {
                    var meta = dialect.metadata(db);
                    var column = dialect.quote("select");
                    try (var stmt = db.createStatement()) {
                        stmt.execute("CREATE TABLE T("+column+" "+dialect.typeName(java.sql.Types.INTEGER)+")");
                        stmt.addBatch("INSERT INTO T VALUES("+i+")");
                        if (dialect.writeBatch(stmt)[0]!=1) throw new AssertionError();
                        try (var rs = meta.getColumns(null,"PUBLIC","T","select")) {
                            if (!rs.next()) throw new AssertionError("column missing");
                        }
                        try (var rs = stmt.executeQuery("SELECT "+column+" FROM T")) {
                            if (!rs.next() || rs.getInt(1)!=i) throw new AssertionError("bad row");
                        }
                    }
                    return ProcessHandle.current().pid()+"="+meta.getDriverVersion();
                })).collect();
            var nodes = new HashSet<String>();
            var drivers = new HashSet<String>();
            for (String version : versions) {
                nodes.add(version.split("=")[0]);
                drivers.add(version.split("=")[1]);
            }
            if (nodes.size()!=2 || drivers.size()!=1) throw new AssertionError(versions);
            System.out.println("DRIVERS nodes=2 tasks=8 versions="+drivers);
        }
    }
}
