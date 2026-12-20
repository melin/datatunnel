import java.sql.DriverManager;
import java.util.Properties;
import java.util.UUID;
import org.apache.spark.sql.SparkSession;

public class DialectChecks {
    public static void main(String[] args) throws Exception {
        boolean oracle = args[0].equals("ORACLE");
        if (!oracle && !args[0].equals("SQLSERVER")) throw new IllegalArgumentException();
        String url = oracle ? "jdbc:oracle:thin:@//127.0.0.1:"+Integer.parseInt(args[1])+"/FREEPDB1"
                : "jdbc:sqlserver://127.0.0.1:"+Integer.parseInt(args[1])+";databaseName=m5;encrypt=true;trustServerCertificate=true";
        Properties props = new Properties();
        props.setProperty("user",System.getenv("M5_USER"));
        props.setProperty("password",System.getenv("M5_PASSWORD"));
        String name = "DT" + UUID.randomUUID().toString().replace("-","").substring(0,20).toUpperCase();
        try (var db = DriverManager.getConnection(url,props); var sql = db.createStatement();
             var spark = SparkSession.builder().master("local[2]").appName("dialect")
                     .config("spark.ui.enabled","false").getOrCreate()) {
            sql.execute("create table "+name+" (\"ORDER\" decimal(10,0) primary key, AMOUNT decimal(36,12))");
            try {
                String amount="123456789012345678901234.123456789012";
                var input=spark.sql("select cast(1 as decimal(10,0)) as `ORDER`,cast("+amount+" as decimal(36,12)) AMOUNT");
                String provider="com.superior.datatunnel.plugin.jdbc.support.DataTunnelJdbcRelationProvider";
                input.write().format(provider).mode("append").option("url",url).option("dbtable",name)
                        .option("dataSourceType",args[0]).option("columns","*").option("user",props.getProperty("user"))
                        .option("password",props.getProperty("password")).save();
                var rows=spark.read().jdbc(url,name,props).collectAsList();
                if (rows.size()!=1 || !rows.get(0).get(0).toString().equals("1")
                        || !rows.get(0).getDecimal(1).toPlainString().equals(amount)) throw new AssertionError(rows);
                System.out.println("PASS "+args[0]+" read/write "+db.getMetaData().getDriverVersion());
                try {
                    spark.sql("select cast(2 as decimal(10,0)) as `ORDER`, cast(0.0000000000001 as decimal(37,13)) AMOUNT")
                            .write().format(provider).mode("append").option("url",url).option("dbtable",name)
                            .option("dataSourceType",args[0]).option("columns","*").option("user",props.getProperty("user"))
                            .option("password",props.getProperty("password")).save();
                    throw new AssertionError("silent precision loss");
                } catch (Exception error) {
                    if (!error.toString().contains("Unsafe decimal conversion")) throw error;
                }
                if (spark.read().jdbc(url,name,props).count()!=1) throw new AssertionError("target changed");
                System.out.println("PASS precision rejected");
            } finally { sql.execute("drop table "+name); }
        }
    }
}
