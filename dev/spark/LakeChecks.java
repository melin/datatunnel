import com.superior.datatunnel.plugin.lake.LakeCatalog;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.UUID;
import org.apache.spark.sql.SparkSession;

public class LakeChecks {
    public static void main(String[] args) throws Exception {
        try (var spark = SparkSession.builder().appName("m5").master("local[2]")
                .config("spark.ui.enabled","false").config("spark.sql.session.timeZone","UTC")
                .config("spark.sql.extensions", args.length > 0 && args[2].equals("PAIMON")
                        ? "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions" : "")
                .config("spark.sql.shuffle.partitions", "2").getOrCreate()) {
            for (LakeCatalog lake : LakeCatalog.values()) {
                if (args.length > 0 && !lake.name().equals(args[2])) continue;
                boolean paimon = lake == LakeCatalog.PAIMON;
                String name = paimon ? "pm" : "ice";
                String table = name + ".m5.orders";
                String warehouse = Path.of(name).toAbsolutePath().toUri().toString();
                if (args.length == 0) {
                    try {
                        lake.configure(spark, name, warehouse);
                        throw new AssertionError("bad runtime accepted");
                    } catch (IllegalStateException bad) {
                        if (!bad.getMessage().contains(spark.version().substring(0,3)+"_2.")
                                || java.nio.file.Files.exists(Path.of(name))) throw bad;
                        System.out.println("PASS rejected " + bad.getMessage());
                    }
                    continue;
                }
                lake.configure(spark, name, warehouse);
                spark.sql("CREATE NAMESPACE " + name + ".m5");
                spark.sql("CREATE TABLE " + table + " (id INT, amount DECIMAL(18,4), stamp TIMESTAMP, region STRING) USING "
                        + (paimon ? "paimon" : "iceberg PARTITIONED BY (region)"));
                String url = "jdbc:" + (paimon ? "mysql" : "postgresql") + "://127.0.0.1:"
                        + Integer.parseInt(args[paimon ? 0 : 1]) + "/m5";
                String user = paimon ? "root" : "postgres";
                String source = "in_" + UUID.randomUUID().toString().replace("-","");
                String target = "out_" + source;
                try (var db = DriverManager.getConnection(url,user,""); var st = db.createStatement()) {
                    try {
                        for (String id : new String[]{source,target})
                            st.execute("create table " + id + "(id int primary key, amount decimal(18,4), stamp timestamp, region varchar(8))");
                        st.execute("insert into "+source+" values(1,12345678901234.5678,'2025-02-01 00:00:01','east'),"
                                +"(2,-0.0100,'2025-02-02 00:00:02','west')");
                        var props = new java.util.Properties();
                        props.put("user", user);
                        var input = spark.read().jdbc(url,source,props);
                        lake.append(input,table);
                        var result = lake.read(spark,table);
                        if (!paimon && spark.table(table+".partitions").count()!=2) throw new AssertionError("partitions");
                        result.write().mode("append").jdbc(url,target,props);
                        try (var rows = st.executeQuery("select (select count(*) from "+target+"),count(*) from "
                                + source + " s join " + target + " t on s.id=t.id and s.amount=t.amount "
                                + "and s.stamp=t.stamp and s.region=t.region")) {
                            if (!rows.next() || rows.getInt(1)!=2 || rows.getInt(2)!=2) throw new AssertionError(table);
                        }
                        System.out.println("PASS roundtrip " + table);
                    } finally {
                        st.execute("drop table if exists "+target+","+source);
                    }
                }
            }
        }
    }
}
