package demo;

import com.superior.datatunnel.api.ConnectorProvider;
import com.superior.datatunnel.api.DataTunnelContext;
import com.superior.datatunnel.api.DataTunnelSource;
import com.superior.datatunnel.api.model.BaseSourceOption;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class Sample implements ConnectorProvider, DataTunnelSource {
    public String identifier() { return "sample"; }
    public Set<String> aliases() { return Set.of("demo-read"); }
    public String sparkLine() { return Target.SPARK; }
    public String scalaBinary() { return Target.SCALA; }
    public Class<BaseSourceOption> getOptionClass() { return BaseSourceOption.class; }

    public Dataset<Row> read(DataTunnelContext context) {
        return context.getSparkSession().range(41, 43).toDF("id");
    }
}
