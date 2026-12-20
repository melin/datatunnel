package demo;

import com.superior.datatunnel.api.ConnectorProvider;
import com.superior.datatunnel.api.DataTunnelContext;
import com.superior.datatunnel.api.DataTunnelSource;
import com.superior.datatunnel.api.model.BaseSourceOption;
import java.util.Set;
import java.util.List;
import java.util.Map;
import com.superior.datatunnel.api.OptionSchema;
import com.superior.datatunnel.api.OptionSchema.Field;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class Sample implements ConnectorProvider, DataTunnelSource {
    public String identifier() { return "sample"; }
    public Set<String> aliases() { return Set.of("demo-read"); }
    public String sparkLine() { return Target.SPARK; }
    public String scalaBinary() { return Target.SCALA; }
    public static class Options extends BaseSourceOption {
        public String mode = "all";
        public Integer start;
        public String token;
    }

    public Class<Options> getOptionClass() { return Options.class; }

    public OptionSchema options(String direction) {
        if (!"Source".equals(direction)) throw new IllegalArgumentException("Source only");
        return new OptionSchema(direction,List.of(
            new Field("columns","array","读取列",true,false,null,List.of(),Map.of()),
            new Field("mode","string","范围",false,false,"all",List.of("all","from"),Map.of()),
            new Field("start","integer","起点",false,false,null,List.of(),Map.of("mode","from")),
            new Field("token","string","凭据引用",false,true,null,List.of(),Map.of())));
    }

    public Dataset<Row> read(DataTunnelContext context) {
        var opts = (Options)context.getSourceOption();
        return context.getSparkSession().range("from".equals(opts.mode) ? opts.start : 41, 43).toDF("id");
    }
}
