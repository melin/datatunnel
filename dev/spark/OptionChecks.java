import com.superior.datatunnel.api.OptionSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;

public class OptionChecks {
    public static void main(String[] args) throws Exception {
        var schema = new demo.Sample().options("Source");
        var tree = new ObjectMapper().valueToTree(schema.jsonSchema());
        var props = tree.path("properties");
        var markdown = schema.markdown();
        if (!"Source".equals(tree.path("title").asText()) || !tree.path("required").get(0).asText().equals("columns")
                || !props.path("mode").path("default").asText().equals("all")
                || !props.path("mode").path("enum").get(1).asText().equals("from")
                || !props.path("token").path("writeOnly").asBoolean()
                || !tree.at("/allOf/0/then/required/0").asText().equals("start")
                || !markdown.contains("Source | mode | 范围 | string [all, from] | 否 | all")
                || !markdown.contains("起点 | integer 必填条件 {mode=from}")) throw new AssertionError(tree);
        var secret = new OptionSchema("Sink", List.of(new OptionSchema.Field("password","string","密码",
                true,true,"private-default",List.of(),Map.of())));
        if (secret.markdown().contains("private-default") || secret.jsonSchema().toString().contains("private-default")
                || !secret.fields.get(0).displayDefault().isEmpty()) throw new AssertionError("secret disclosed");
        schema.validate(Map.of("columns",List.of("id"),"mode","from","start",1));
        for (var values : List.of(Map.of("columns",List.of("id"),"mode","bad"),
                Map.of("columns",List.of("id"),"mode","from"), Map.of("mode","all"))) {
            try {
                schema.validate(values);
                throw new AssertionError("invalid options");
            } catch (IllegalArgumentException expected) {
                if (!expected.getMessage().contains("option")) throw expected;
            }
        }
        System.out.println("OPTIONS metadata=consistent redacted");
    }
}
