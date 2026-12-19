import java.sql.*;
import org.apache.spark.sql.SparkSession;

public class Overwrite {
    static String snapshot(Statement s) throws SQLException {
        try (var r = s.executeQuery("select count(*), count(*) filter(where id between 1 and 10000),"
                + " array_agg(id order by id) filter(where id>10000), pg_get_viewdef('dependent'::regclass),"
                + " (select string_agg(pg_get_constraintdef(oid),',' order by oid) from pg_constraint"
                + " where conrelid='target'::regclass) from dependent")) {
            r.next();
            String ddl = r.getString(4).trim() + r.getString(5);
            System.out.println("rows=" + r.getInt(1) + " old=" + r.getInt(2) + " new=" + r.getString(3) + " " + ddl);
            return ddl;
        }
    }

    public static void main(String[] args) throws Exception {
        var spark = SparkSession.builder().master("local[1]").appName("R01")
                .config("spark.ui.enabled","false").getOrCreate();
        String url = "jdbc:postgresql://127.0.0.1:" + args[0] + "/postgres";
        try (var c = DriverManager.getConnection(url,"postgres",""); var s = c.createStatement()) {
            s.execute("create table target (id bigint primary key check(id < 10003))");
            s.execute("insert into target select generate_series(1,10000)");
            s.execute("create view dependent as select id from target");
            String ddl = snapshot(s);
            try {
                spark.range(10001,10005,1,2).write().mode("overwrite")
                    .format("com.superior.datatunnel.plugin.jdbc.support.DataTunnelJdbcRelationProvider")
                    .option("columns","*").option("dataSourceType","POSTGRESQL").option("url",url).option("user","postgres")
                    .option("dbtable","target").option("truncate","true").save();
                throw new AssertionError("expected write failure");
            } catch (Exception ex) {
                Throwable root = ex;
                while (root.getCause()!=null) root=root.getCause();
                System.out.println("failure=" + root);
                if (!root.toString().contains("target_id_check")) throw ex;
            }
            if (!ddl.equals(snapshot(s))) throw new AssertionError("DDL changed");
            try (var r=s.executeQuery("select count(*),min(id),max(id) from dependent")) {
                r.next();
                if (r.getLong(1)!=2 || r.getLong(2)!=10001 || r.getLong(3)!=10002)
                    throw new AssertionError("R01 baseline changed");
            }
        } finally { spark.stop(); }
    }
}
