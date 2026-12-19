import java.util.*;
import java.util.concurrent.*;
import org.apache.spark.TaskContext;
import org.apache.spark.scheduler.*;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.types.DataTypes;

public class ExecutionChecks {
    public static void main(String[] args) throws Exception {
        var spark = SparkSession.builder().master("local[2,2]").appName("attempts")
                .config("spark.ui.enabled","false").config("spark.sql.adaptive.enabled","false")
                .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions")
                .getOrCreate();
        var ids = new ConcurrentHashMap<String,String>();
        var pool = Executors.newFixedThreadPool(2);
        try {
            spark.sparkContext().addSparkListener(new SparkListener() {
                @Override public void onJobStart(SparkListenerJobStart e) {
                    var group=e.properties().getProperty("spark.jobGroup.id");
                    if (group!=null) ids.put(group,e.properties().getProperty("spark.sql.execution.id"));
                }
            });
            spark.udf().register("try_once",(UDF1<Long,Long>)id -> {
                if (id==0 && TaskContext.get().attemptNumber()==0) throw new IllegalStateException("first attempt");
                return id;
            },DataTypes.LongType);
            var barrier = new CyclicBarrier(2);
            var tasks = new ArrayList<Future<Long>>();
            for (int size: new int[]{3,11}) {
                tasks.add(pool.submit(() -> {
                    spark.sparkContext().setJobGroup("input"+size,"test",false);
                    barrier.await(30,TimeUnit.SECONDS);
                    String expr=size==3?"try_once(id)":"id";
                    return spark.sql("select sum("+expr+") from range(0,"+size+",1,1)").first().getLong(0);
                }));
            }
            if (tasks.get(0).get()!=3L || tasks.get(1).get()!=55L) throw new AssertionError("wrong result");
            spark.sparkContext().listenerBus().waitUntilEmpty(30000);
            if (ids.size()!=2 || new HashSet<>(ids.values()).size()!=2) throw new AssertionError(ids);
            System.out.println("EXECUTIONS "+ids.get("input3")+" "+ids.get("input11"));
        } finally {
            pool.shutdownNow();
            spark.stop();
        }
    }
}
