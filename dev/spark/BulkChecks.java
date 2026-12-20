import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Objects;
import java.util.UUID;
import org.apache.spark.sql.SparkSession;

public class BulkChecks {
    private static void check(Statement st, String table, String... expected) throws Exception {
        try (var rs = st.executeQuery("select id,caption,amount from " + table + " order by id")) {
            for (int i = 0; i < expected.length; i++) {
                if (!rs.next() || rs.getInt(1) != i+1 || !Objects.equals(rs.getString(2), expected[i])
                        || !"12345678.9100".equals(rs.getBigDecimal(3).toPlainString()))
                    throw new AssertionError("value mismatch at key " + (i+1));
            }
            if (rs.next()) throw new AssertionError("unexpected row");
        }
    }

    private static void exercise(SparkSession spark, boolean mysql, int port) throws Exception {
        String vendor = mysql ? "mysql" : "postgresql";
        String url = "jdbc:" + vendor + "://127.0.0.1:" + port + "/m5"
                + (mysql ? "?allowLoadLocalInfile=true" : "");
        String user = mysql ? "root" : "postgres";
        String table = "orders_" + UUID.randomUUID().toString().replace("-", "");
        try (var db = DriverManager.getConnection(url, user, ""); var st = db.createStatement()) {
            st.execute("create table " + table + "(id int primary key, caption varchar(100), amount decimal(12,4))");
            try {
                String[] sample = {"订单'\"猫", "", null, "line\n2", "\\N", "a\001b"};
                var rows = new java.util.ArrayList<org.apache.spark.sql.Row>();
                for (String item : sample) rows.add(org.apache.spark.sql.RowFactory.create(
                        rows.size()+1, item, new java.math.BigDecimal("12345678.9100")));
                var data = spark.createDataFrame(rows, org.apache.spark.sql.types.StructType.fromDDL(
                        "id int, caption string, amount decimal(12,4)")).coalesce(1);
                var options = new java.util.HashMap<String,String>();
                options.put("dataSourceType", vendor);
                options.put("url", url);
                options.put("user", user);
                options.put("dbtable", table);
                options.put("tableName", table);
                options.put("schemaName", mysql ? "m5" : "public");
                options.put("columns", "id,caption,amount");
                options.put("truncate", "false");
                options.put("batchsize", "2");
                String format = "com.superior.datatunnel.plugin.jdbc.support.DataTunnelJdbcRelationProvider";
                if (mysql) {
                    options.put("upsertKeyColumns", "id");
                    data.write().format(format).options(options).mode("append").option("writeMode","append").save();
                    check(st, table, sample);
                    var changed = data.where("id=1").withColumn("caption", org.apache.spark.sql.functions.lit("更新"));
                    try {
                        changed.write().format(format).options(options).mode("append").option("writeMode","append").save();
                        throw new AssertionError("duplicate replaced");
                    } catch (Exception e) {
                        if (!e.toString().contains("Duplicate entry")) throw e;
                    }
                    check(st, table, sample);
                    changed.write().format(format).options(options).mode("append").option("writeMode","upsert").save();
                    sample[0] = "更新";
                    check(st, table, sample);
                    sample[0] = "订单'\"猫";
                }
                data.write().format(format).options(options).mode("append").option("writeMode","bulkinsert").save();
                check(st, table, sample);
                if (!mysql) {
                    try {
                        spark.sql("select 7 id,'ok' caption,1.00 amount union all select 8,'bad',100000000.00")
                                .coalesce(1).write().format(format).options(options).mode("append")
                                .option("writeMode","bulkinsert").save();
                        throw new AssertionError("overflow accepted");
                    } catch (Exception failure) {
                        if (!failure.toString().contains("COPY partition=0") || !failure.toString().contains("22003"))
                            throw failure;
                    }
                    check(st, table, sample);
                }
                System.out.println("PASS " + vendor);
            } finally {
                st.execute("drop table " + table);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        try (var spark = SparkSession.builder().master("local[2]").appName("bulk")
                .config("spark.ui.enabled","false").getOrCreate()) {
            exercise(spark, true, Integer.parseInt(args[0]));
            exercise(spark, false, Integer.parseInt(args[1]));
        }
    }
}
