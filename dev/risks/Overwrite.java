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
        String schema = "m5_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String url = "jdbc:postgresql://127.0.0.1:" + Integer.parseInt(args[0]) + "/postgres?currentSchema=" + schema;
        try (var c = DriverManager.getConnection(url,"postgres",""); var s = c.createStatement()) {
            s.execute("create schema " + schema);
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
                if (r.getLong(1)!=10000 || r.getLong(2)!=1 || r.getLong(3)!=10000)
                    throw new AssertionError("old rows lost");
            }
            String provider = "com.superior.datatunnel.plugin.jdbc.support.DataTunnelJdbcRelationProvider";
            for (String mode : new String[]{"SAFE_OVERWRITE", "bulkinsert", "overwrite"}) {
                try {
                    spark.range(1).write().mode("overwrite").format(provider)
                            .option("url",url).option("user","postgres").option("dbtable","target")
                            .option("dataSourceType","POSTGRESQL").option("writeMode",mode)
                            .option("truncate",!mode.equals("overwrite")).save();
                    throw new AssertionError("unsafe mode accepted");
                } catch (Exception rejected) {
                    if (!rejected.toString().contains("Unsupported SAFE_OVERWRITE")) throw rejected;
                }
            }
            try (var r=s.executeQuery("select count(*) from dependent where id between 1 and 10000")) {
                if (!r.next() || r.getLong(1)!=10000) throw new AssertionError("unsafe fallback");
            }
            spark.range(10001,10003,1,2).write().mode("overwrite").format(provider)
                    .option("url",url).option("user","postgres").option("dbtable","target")
                    .option("dataSourceType","POSTGRESQL").option("truncate",true).save();
            if (!ddl.equals(snapshot(s))) throw new AssertionError("target identity changed");
            try (var r=s.executeQuery("select count(*),sum(id) from dependent")) {
                if (!r.next() || r.getInt(1)!=2 || r.getLong(2)!=20003) throw new AssertionError("publish failed");
            }
            s.execute("drop view dependent");
            s.execute("drop table target");
            s.execute("drop schema " + schema);
            System.out.println("PASS rollback=10000 rejected=3 published=2");
        } finally { spark.stop(); }
    }
}
