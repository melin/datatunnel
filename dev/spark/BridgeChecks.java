import com.superior.datatunnel.core.SparkLine$;
import com.superior.datatunnel.plugin.jdbc.JdbcFailure;
import org.apache.spark.sql.catalyst.parser.ParserInterface;
import org.apache.spark.sql.jdbc.KingbaseDialect$;
import java.sql.SQLException;
import java.util.Arrays;

public class BridgeChecks {
    public static void main(String[] args) throws Exception {
        boolean legacy=args[0].equals("3.5");
        Class<?> parser=Class.forName("com.superior.datatunnel.core.DataTunnelSqlParser");
        for (Class<?> cls : new Class<?>[]{ParserInterface.class,parser}) {
            boolean routine=Arrays.stream(cls.getMethods()).anyMatch(m->m.getName().equals("parseRoutineParam"));
            if (routine==legacy) throw new AssertionError(cls);
        }
        SparkLine$.MODULE$.check(args[0]+".0");
        try {
            SparkLine$.MODULE$.check(legacy?"4.1.2":"3.5.8");
            throw new AssertionError("accepted wrong runtime");
        } catch (IllegalArgumentException expected) {
            System.out.println("incompatible bridge rejected "+expected.getMessage());
        }
        var dialect=KingbaseDialect$.MODULE$;
        if (!dialect.canHandle("jdbc:kingbase8://localhost/test") || dialect.canHandle("jdbc:postgresql://localhost/test"))
            throw new AssertionError("dialect URL");
        var classify=Arrays.stream(dialect.getClass().getMethods()).filter(m->m.getName().equals("classifyException")
            && m.getParameterCount()==(legacy?2:5)).findFirst().orElseThrow();
        for (String state : new String[]{"23505","08006"}) {
            var error=new SQLException("fixture",state);
            var params=scala.collection.immutable.Map$.MODULE$.<String,String>empty()
                .updated("url","jdbc:kingbase8://localhost/test").updated("tableName","t");
            Throwable wrapped=(Throwable)classify.invoke(dialect,legacy?new Object[]{"fixture",error}:
                new Object[]{error,"FAILED_JDBC.ALTER_TABLE",params,"fixture",false});
            var info=JdbcFailure.from(wrapped);
            System.out.println("dialect "+state+" "+info.getCategory()+" "+info.getSqlState());
            if (!state.equals(info.getSqlState()) || info.getCategory()!=(state.startsWith("23") ?
                    JdbcFailure.Category.CONSTRAINT : JdbcFailure.Category.CONNECTION)) throw new AssertionError(wrapped);
        }
    }
}
