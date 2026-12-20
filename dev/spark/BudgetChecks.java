import com.superior.datatunnel.core.SparkJobs;
import com.superior.datatunnel.sdk.JobSql;
import java.sql.DriverManager;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.*;
import org.apache.spark.sql.SparkSession;

public class BudgetChecks {
    public static void main(String[] args) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + Integer.parseInt(args[0]) + "/m5";
        String base = "b" + UUID.randomUUID().toString().replace("-","");
        var pool = Executors.newFixedThreadPool(2);
        var budget = new SparkJobs.ConnectionBudget(8);
        try (var db = DriverManager.getConnection(url, "postgres", ""); var sql = db.createStatement();
             var spark = SparkSession.builder().master("local[4]").appName("budget")
                     .config("spark.ui.enabled","false").getOrCreate()) {
            for (String suffix : new String[]{"a","b"}) {
                sql.execute("create view " + base + suffix
                        + " as select i id from generate_series(1,50) i where pg_sleep(0.01) is not null");
                sql.execute("create table " + base + suffix + "out (id int primary key)");
            }
            try {
                SparkJobs.bind(spark, name -> {
                    var props = new Properties();
                    props.setProperty("user","postgres");
                    props.setProperty("ApplicationName",base+name);
                    return new SparkJobs.Endpoint("postgresql",url,props,2,false);
                },(n,k)->null,3,budget);
                String command = "DATATUNNEL OPTIONS(jobId='budget') SOURCE('postgresql') OPTIONS(datasource='src',"
                        + "tableName='"+base+"X',columns=['id']) SINK('postgresql') OPTIONS(datasource='dst',"
                        + "tableName='"+base+"Xout',columns=['id'])";
                var a = JobSql.parse(command.replace("X","a"));
                var b = JobSql.parse(command.replace("X","b"));
                int peak=0, reads=0, writes=0;
                for (int attempt=0; attempt<2; attempt++) {
                    var first=pool.submit(()->SparkJobs.submit(spark,a));
                    var second=pool.submit(()->SparkJobs.submit(spark,b));
                    long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(120);
                    boolean refused=false;
                    while (!first.isDone() || !second.isDone()) {
                        if (System.nanoTime()>deadline) throw new AssertionError("timeout");
                        if (budget.available()==2 && !refused) {
                            try {
                                SparkJobs.submit(spark,a);
                                throw new AssertionError("too many jobs admitted");
                            } catch (IllegalStateException exhausted) {
                                if (!exhausted.getMessage().contains("budget exhausted")) throw exhausted;
                                refused=true;
                            }
                            SparkJobs.inspect(spark,b);
                        }
                        try (var r=sql.executeQuery("select count(*), count(*) filter(where application_name='"
                                +base+"src'), count(*) filter(where application_name='"+base
                                +"dst') from pg_stat_activity where application_name like '"+base+"%'")) {
                            r.next();
                            peak=Math.max(peak,r.getInt(1));
                            reads=Math.max(reads,r.getInt(2));
                            writes=Math.max(writes,r.getInt(3));
                            if (peak>8) throw new AssertionError("budget exceeded");
                            if (attempt==0 && r.getInt(2)>=2) spark.sparkContext().cancelAllJobs();
                        }
                        Thread.sleep(10);
                    }
                    int cancelled=0;
                    for (var job : java.util.List.of(first,second)) {
                        try {
                            if (job.get().readRows!=50L) throw new AssertionError();
                        } catch (ExecutionException e) {
                            if (attempt!=0 || !e.getCause().toString().toLowerCase().contains("cancel")) throw e;
                            cancelled++;
                        }
                    }
                    if (budget.available()!=8 || !refused || (attempt==0 && cancelled==0)) throw new AssertionError("lease");
                    if (attempt==0) sql.execute("truncate "+base+"aout,"+base+"bout");
                }
                if (reads<2 || writes<1) throw new AssertionError("no concurrency");
                System.out.println("PASS peak="+peak+" readers="+reads+" writers="+writes+" released="+budget.available());
            } finally {
                SparkJobs.unbind(spark);
                sql.execute("drop view "+base+"a,"+base+"b");
                sql.execute("drop table "+base+"aout,"+base+"bout");
            }
        } finally { pool.shutdownNow(); }
    }
}
