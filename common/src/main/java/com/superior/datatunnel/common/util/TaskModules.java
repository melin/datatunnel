package com.superior.datatunnel.common.util;

import java.util.Map;
import org.apache.spark.TaskFailedReason;
import org.apache.spark.api.plugin.*;

public final class TaskModules implements SparkPlugin {
    @Override
    public DriverPlugin driverPlugin() {
        return null;
    }

    @Override
    public ExecutorPlugin executorPlugin() {
        return new ExecutorPlugin() {
            private final ThreadLocal<ModuleSpace> scopes = new ThreadLocal<>();
            private String refs;

            @Override
            public void init(PluginContext context, Map<String, String> extra) {
                refs = context.conf().get("spark.datatunnel.modules");
            }

            @Override
            public void onTaskStart() {
                scopes.set(ModuleSpace.open(refs));
            }

            @Override
            public void onTaskSucceeded() {
                var scope = scopes.get();
                scopes.remove();
                if (scope != null) {
                    scope.close();
                }
            }

            @Override
            public void onTaskFailed(TaskFailedReason reason) {
                onTaskSucceeded();
            }
        };
    }
}
