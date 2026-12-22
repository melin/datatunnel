import com.fasterxml.jackson.databind.ObjectMapper;
import com.superior.datatunnel.core.SparkRun;
import com.superior.datatunnel.plugin.jdbc.support.PostgreSqlHelper;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.Semaphore;
import org.apache.spark.sql.SparkSession;

/** Inject at the real overwrite connection boundary, without a production test switch. */
public final class CommitFaultProbe {
    static final class Wire implements InvocationHandler {
        final Connection real;
        final String point;
        int attempts, commits, acknowledgements;
        Wire(Connection real, String point) {
            this.real = real;
            this.point = point;
        }
        Connection connection() {
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, this);
        }
        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (method.getName().equals("commit")) {
                attempts++;
                if (point.equals("before-commit")) {
                    real.close();
                    throw new SQLTransientConnectionException("injected before-commit", "08006");
                }
                real.commit();
                commits++;
                if (point.equals("lost-ack")) {
                    throw new SQLTransientConnectionException("injected lost-ack", "08006");
                }
                acknowledgements++;
                return null;
            }
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }

    static String snapshot(Statement sql, int first, int size) throws SQLException {
        try (var rows = sql.executeQuery("SELECT id FROM dependent ORDER BY id")) {
            for (int i=0; i<size; i++)
                if (!rows.next() || rows.getLong(1)!=first+i) throw new AssertionError("wrong key");
            if (rows.next()) throw new AssertionError("extra row");
        }
        try (var rows = sql.executeQuery("SELECT 'target'::regclass::oid, 'dependent'::regclass::oid,"
                + "pg_get_viewdef('dependent'::regclass),string_agg(pg_get_constraintdef(oid),',' ORDER BY oid)"
                + " FROM pg_constraint WHERE conrelid='target'::regclass")) {
            rows.next();
            String constraints = rows.getString(4);
            if (!constraints.contains("PRIMARY KEY") || !constraints.contains("CHECK"))
                throw new AssertionError("constraints missing");
            return rows.getString(1)+"/"+rows.getString(2)+"/"+rows.getString(3)+constraints;
        }
    }

    static Map<String,Object> verify(SparkSession spark, String url, Properties auth, String point) throws Exception {
        boolean partition = point.equals("partition-check");
        boolean published = point.equals("lost-ack");
        try (var observer=DriverManager.getConnection(url,auth); var sql=observer.createStatement();
             var real=DriverManager.getConnection(url,auth)) {
            sql.execute("DROP VIEW IF EXISTS dependent");
            sql.execute("DROP TABLE IF EXISTS target");
            sql.execute("CREATE SEQUENCE IF NOT EXISTS visits");
            // Sequences are not rolled back. The third evaluation proves COPY consumed the first shard.
            sql.execute("CREATE OR REPLACE FUNCTION accept_id(v bigint) RETURNS boolean LANGUAGE plpgsql AS $$"
                + " BEGIN PERFORM nextval('visits'); RETURN " + (partition ? "v < 10003" : "true") + "; END $$");
            sql.execute("CREATE TABLE target(id bigint PRIMARY KEY CONSTRAINT valid_id CHECK (accept_id(id)))");
            sql.execute("INSERT INTO target SELECT generate_series(1,10000)");
            sql.execute("CREATE VIEW dependent AS SELECT id FROM target");
            sql.execute("ALTER SEQUENCE visits RESTART WITH 1");
            String before = snapshot(sql,1,10000);
            var wire = new Wire(real,point);
            var run = new SparkRun(spark,"guard","target",new Semaphore(1));
            try {
                run.transfer(s -> s.range(10001,10005,1,2).toDF(), df -> {
                    if (df.rdd().getNumPartitions()!=2) throw new AssertionError("partition count");
                    PostgreSqlHelper.replace(wire.connection(),df,"target");
                });
                throw new AssertionError("fault missed");
            } catch (Exception failure) {
                Throwable root = failure;
                while (root.getCause()!=null) root=root.getCause();
                if (!(root instanceof SQLException)) throw failure;
                if (partition) {
                    if (!"23514".equals(((SQLException)root).getSQLState())
                            || !root.getMessage().contains("valid_id")) throw failure;
                } else if (!failure.toString().contains("UNKNOWN commit")
                        || !root.getMessage().equals("injected "+point)) throw failure;
            }
            var report = run.report();
            if (run.state()!=SparkRun.State.FAILED || report.attempt!=1 || report.committedRows!=null
                    || !"UNKNOWN".equals(report.origins.get("commit"))
                    || !"target".equals(report.origins.get("reconcileUnit"))) throw new AssertionError("report");
            try {
                run.nextAttempt();
                throw new AssertionError("automatic replay permitted");
            } catch (IllegalStateException denied) {
                if (!denied.getMessage().contains("UNKNOWN commit")) throw denied;
            }
            if (wire.attempts!=(partition?0:1) || wire.commits!=(published?1:0) || wire.acknowledgements!=0)
                throw new AssertionError("commit count");
            int count = published?4:10000;
            if (!before.equals(snapshot(sql,published?10001:1,count))) throw new AssertionError("DDL changed");
            try (var rows=sql.executeQuery("SELECT last_value FROM visits")) {
                if (!rows.next() || rows.getInt(1)!=(partition?3:8)) throw new AssertionError("unexpected checks");
            }
            return Map.of("hit",point,"rows",count,"attempts",report.attempt,"commitCalls",wire.attempts,
                "commits",wire.commits,"acks",wire.acknowledgements,"reported","UNKNOWN","retry","rejected",
                "constraintCalls",partition?3:8,"ddl","unchanged");
        }
    }

    public static void main(String[] args) throws Exception {
        ProcessHandle.current().parent().orElseThrow().onExit().thenRun(() -> System.exit(143));
        var props=new Properties();
        props.setProperty("user","postgres");
        props.setProperty("password",System.getenv("POSTGRES_PASSWORD"));
        String url="jdbc:postgresql://127.0.0.1:"+Integer.parseInt(args[0])+"/postgres";
        try (var spark=SparkSession.builder().master("local[2]").appName("commit-fault")
                     .config("spark.ui.enabled","false").getOrCreate()) {
            if (!spark.version().equals(args[1]) || Runtime.version().feature()!=Integer.parseInt(args[2])
                    || !scala.util.Properties.versionNumberString().equals(args[3]))
                throw new AssertionError("runtime mismatch");
            for (var point : List.of("partition-check","before-commit","lost-ack")) {
                var measurements=verify(spark,url,props,point);
                Files.writeString(Path.of(point+".json"),new ObjectMapper().writeValueAsString(measurements));
            }
        }
    }
}
