import com.superior.datatunnel.api.*;
import com.superior.datatunnel.api.model.DistCpOption;
import com.superior.datatunnel.distcp.HdfsDistCpAction;
import com.superior.datatunnel.plugin.jdbc.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.spark.scheduler.*;
import org.apache.spark.sql.*;

public class Baseline extends SparkListener {
    private static final int SEED = 20261219;
    private static final int ROWS = 1000000;
    private final List<Long> durations = new CopyOnWriteArrayList<>();
    private final SparkSession spark;
    private final String url;
    private final Statement db;

    Baseline(SparkSession spark, String url, Statement db) {
        this.spark = spark;
        this.url = url;
        this.db = db;
        spark.sparkContext().addSparkListener(this);
    }

    @Override public void onTaskEnd(SparkListenerTaskEnd event) {
        durations.add(event.taskInfo().duration());
    }

    static String digest(byte[] bytes) throws Exception {
        return Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    static SortedMap<String,String> manifest(Path root) throws Exception {
        var contents = new TreeMap<String,String>();
        try (var paths = Files.walk(root)) {
            for (Path p : (Iterable<Path>)paths.filter(Files::isRegularFile)::iterator) {
                if (!p.getFileName().toString().startsWith(".")) {
                    contents.put(root.relativize(p).toString(), digest(Files.readAllBytes(p)));
                }
            }
        }
        return contents;
    }

    void files() throws Exception {
        Path src = Path.of("tree"), dest = Path.of("copy");
        Random random = new Random(SEED);
        for (int i=0; i<32; i++) {
            Path dir = Files.createDirectories(src.resolve("group"+i%4));
            byte[] bytes = new byte[4096*(i+1)];
            random.nextBytes(bytes);
            Files.write(dir.resolve(i+".bin"),bytes,StandardOpenOption.CREATE_NEW);
        }
        var expected = manifest(src);
        Files.createDirectory(dest);
        DistCpOption o = new DistCpOption();
        o.setSrcPaths(new String[]{src.toUri().toString()});
        o.setDestPath(dest.toUri().toString());
        o.setOverwrite(true);
        o.setMaxFilesPerTask(8);
        var context = new DistCpContext();
        context.setOption(o);
        long start = System.nanoTime();
        new HdfsDistCpAction().run(context);
        long elapsed = System.nanoTime()-start;
        var copied = manifest(dest);
        if (!expected.equals(copied)) throw new AssertionError(copied.keySet());
        Files.delete(dest.resolve(expected.firstKey()));
        var damaged = manifest(dest);
        if (expected.equals(damaged) || damaged.size()!=31) throw new AssertionError("missing file undetected");
        System.out.println("RESULT files "+elapsed+" "+expected+" damaged=REJECTED");
    }

    String keys() throws SQLException {
        try (var r = db.executeQuery("select count(*),min(id),max(id),md5(string_agg(id::text,',' order by id)) from target")) {
            r.next();
            return r.getLong(1)+"/"+r.getLong(2)+"/"+r.getLong(3)+"/"+r.getString(4);
        }
    }

    void overwrite() throws Exception {
        db.execute("create table target(id bigint primary key)");
        db.execute("insert into target select generate_series(1,10000)");
        String before = keys();
        var frame = spark.range(10001,30001,1,2);
        long start = System.nanoTime();
        frame.write().mode("overwrite")
            .format("com.superior.datatunnel.plugin.jdbc.support.DataTunnelJdbcRelationProvider")
            .option("dataSourceType","POSTGRESQL").option("url",url).option("user","postgres")
            .option("columns","*").option("dbtable","target").option("truncate","true").save();
        long elapsed = System.nanoTime()-start;
        String after = keys();
        if (!before.startsWith("10000/1/10000/") || !after.startsWith("20000/10001/30000/"))
            throw new AssertionError(before+" "+after);
        System.out.println("RESULT overwrite "+elapsed+" "+before+" "+after);
    }

    void transfer(String name, boolean skew) throws Exception {
        String key = skew ? "case when id%10=0 then id else 1 end" : "id";
        int width = skew ? 8 : 1;
        db.execute("create table "+name+" as select id, "+key+" as p, repeat(md5((id+"+SEED+")::text),"
                +width+") as payload from generate_series(1,"+ROWS+") id");
        db.execute("analyze "+name);
        for (int run=0; run<4; run++) {
            var opt = new JdbcDataTunnelSourceOption();
            opt.setDataSourceType(DataSourceType.POSTGRESQL);
            opt.setSchemaName("public");
            opt.setTableName(name);
            opt.setColumns(new String[]{"id","p","payload"});
            opt.setJdbcUrl(url);
            opt.setUsername("postgres");
            opt.setPassword("");
            opt.setPartitionColumn("p");
            opt.setNumPartitions(4);
            var context = new DataTunnelContext();
            context.setSourceOption(opt);
            context.setSourceType(DataSourceType.POSTGRESQL);
            durations.clear();
            long start = System.nanoTime();
            var data = new JdbcDataTunnelSource().read(context);
            long planned = System.nanoTime();
            data.createOrReplaceTempView("sample_input");
            Row check = spark.sql("select count(*),count(distinct id),min(id),max(id),sum(length(payload)),"
                +"sum(case when p=("+key+") and payload=repeat(md5(cast(id+"+SEED+" as string)),"
                +width+") then 0 else 1 end) from sample_input").first();
            long end = System.nanoTime();
            spark.sparkContext().listenerBus().waitUntilEmpty(30000);
            if (check.getLong(0)!=ROWS || check.getLong(1)!=ROWS || check.getInt(2)!=1 ||
                    check.getInt(3)!=ROWS || check.getLong(4)!=32L*width*ROWS || check.getLong(5)!=0)
                throw new AssertionError(check);
            durations.sort(null);
            long p95=durations.get((int)Math.ceil(0.95*durations.size())-1);
            System.out.printf(Locale.ROOT,"RESULT %s %d %d %d %d %.2f %.2f %s%n",name,run,planned-start,
                end-start,p95,ROWS*1e9/(end-start),check.getLong(4)*1e9/(end-start),check);
        }
    }

    public static void main(String[] args) throws Exception {
        var spark = SparkSession.builder().master("local[2]").appName("M04")
                .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","4")
                .config("spark.sql.session.timeZone","UTC").getOrCreate();
        String url = "jdbc:postgresql://127.0.0.1:"+Integer.parseInt(args[0])+"/postgres";
        try (var c = DriverManager.getConnection(url,"postgres",""); var db = c.createStatement()) {
            System.out.println("RESULT runtime "+spark.version()+" "+System.getProperty("java.version")+" "+SEED);
            var test = new Baseline(spark,url,db);
            test.files();
            test.overwrite();
            test.transfer("narrow",false);
            test.transfer("skewed",true);
        } finally { spark.stop(); }
    }
}
