import com.superior.datatunnel.common.util.*;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.api.java.JavaSparkContext;
import java.util.*;

public class IsolationProbe {
    static String inspect() throws Exception {
        var registry=new ConnectorRegistry(org.apache.spark.package$.MODULE$.SPARK_VERSION(),scala.util.Properties.versionNumberString());
        var values=new ArrayList<String>();
        for(Object plugin:List.of(registry.source("spark"),registry.sink("log"))){
            Class<?> dep=plugin.getClass().getClassLoader().loadClass("sample.Dependency");
            values.add((String)dep.getMethod("version").invoke(null));
        }
        if(!values.equals(List.of("hive","log")))throw new AssertionError(values);
        return values.toString()+ModuleSpace.origins();
    }
    public static void main(String[] args)throws Exception{
        try(var session=SparkSession.builder().getOrCreate();
            var scope=ModuleSpace.open(session.sparkContext().getConf().get("spark.datatunnel.modules"))){
            var driver=inspect();
            var tasks=JavaSparkContext.fromSparkContext(session.sparkContext()).parallelize(List.of(1,2),2)
                .map(x->inspect()).collect();
            if(!tasks.equals(List.of(driver,driver)))throw new AssertionError(tasks);
            System.out.println("Driver and executor agree "+driver);
        }
    }
}
