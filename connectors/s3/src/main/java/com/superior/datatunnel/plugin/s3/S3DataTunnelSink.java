package com.superior.datatunnel.plugin.s3;

import com.superior.datatunnel.api.*;
import com.superior.datatunnel.api.model.DataTunnelSinkOption;
import com.superior.datatunnel.common.enums.FileFormat;
import java.io.IOException;
import java.util.Locale;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * @author melin 2021/7/27 11:06 上午
 */
public class S3DataTunnelSink implements DataTunnelSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3DataTunnelSink.class);

    @Override
    public void sink(Dataset<Row> dataset, DataTunnelContext context) throws IOException {
        S3DataTunnelSinkOption sinkOption = (S3DataTunnelSinkOption) context.getSinkOption();

        DataSourceType type = context.getSinkType();
        if ((type == DataSourceType.MINIO || type == DataSourceType.OSS)
                && StringUtils.isBlank(sinkOption.getEndpoint())) {
            throw new DataTunnelException(type + " requires an explicit endpoint");
        }
        if (type != DataSourceType.S3
                && StringUtils.isBlank(sinkOption.getRegion())
                && StringUtils.isBlank(sinkOption.getEndpoint())) {
            throw new DataTunnelException("region 和 endpoint 不能同时为空");
        }
        Configuration hadoopConf = new Configuration(false);
        sinkOption.getProperties().forEach((key, value) -> {
            if (key.startsWith("fs.")) {
                hadoopConf.set(key, value);
            }
        });

        String format = sinkOption.getFormat().name().toLowerCase();
        if (FileFormat.EXCEL == sinkOption.getFormat()) {
            format = "com.crealytics.spark.excel";
        }

        if (sinkOption.getFileCount() != null) {
            dataset = dataset.coalesce(sinkOption.getFileCount());
        }

        DataFrameWriter writer = dataset.write()
                .format(format)
                .mode(sinkOption.getWriteMode().name().toLowerCase());

        sinkOption.getProperties().forEach((key, value) -> {
            if (!key.startsWith("fs.")) {
                writer.option(key, value);
            }
        });

        setObjConfig(type, sinkOption, hadoopConf);
        if (type == DataSourceType.MINIO || type == DataSourceType.OSS || type == DataSourceType.S3) {
            String scheme = type == DataSourceType.OSS ? "oss" : "s3a";
            hadoopConf.setBoolean("fs." + scheme + ".impl.disable.cache", true);
        }
        for (var entry : hadoopConf) {
            writer.option(entry.getKey(), entry.getValue());
        }

        if ("csv".equalsIgnoreCase(format)) {
            writer.option("sep", sinkOption.getSep());
            writer.option("encoding", sinkOption.getEncoding());
            writer.option("header", sinkOption.isHeader());
        }
        if (StringUtils.isNotBlank(sinkOption.getLineSep())) {
            writer.option("lineSep", sinkOption.getLineSep());
        }

        writer.option("timestampFormat", sinkOption.getTimestampFormat());
        writer.option("compression", sinkOption.getCompression().name().toLowerCase(Locale.ROOT));
        writer.save(sinkOption.getPath());
    }

    private void setObjConfig(DataSourceType sinkType, S3DataTunnelSinkOption sinkOption, Configuration hadoopConf) {
        if (sinkType == DataSourceType.S3 || sinkType == DataSourceType.MINIO) {
            if (StringUtils.isNotBlank(sinkOption.getAccessKey())) {
                hadoopConf.set(S3Configs.AWS_ACCESS_KEY, sinkOption.getAccessKey());
            }
            if (StringUtils.isNotBlank(sinkOption.getSecretKey())) {
                hadoopConf.set(S3Configs.AWS_SECRET_KEY, sinkOption.getSecretKey());
            }
            if (StringUtils.isNotBlank(sinkOption.getRegion())) {
                hadoopConf.set(S3Configs.AWS_REGION, sinkOption.getRegion());
            }
            if (StringUtils.isNotBlank(sinkOption.getEndpoint())) {
                hadoopConf.set(S3Configs.AWS_ENDPOINT, sinkOption.getEndpoint());
            }
            if (StringUtils.isNotBlank(sinkOption.getFsClientImpl())) {
                hadoopConf.set(S3Configs.AWS_S3A_CLIENT_IMPL, sinkOption.getFsClientImpl());
            } else {
                hadoopConf.set(S3Configs.AWS_S3A_CLIENT_IMPL, "org.apache.hadoop.fs.s3a.S3AFileSystem");
            }
        } else if (sinkType == DataSourceType.OSS) {
            if (StringUtils.isNotBlank(sinkOption.getAccessKey())) {
                hadoopConf.set(S3Configs.OSS_ACCESS_KEY, sinkOption.getAccessKey());
            }
            if (StringUtils.isNotBlank(sinkOption.getSecretKey())) {
                hadoopConf.set(S3Configs.OSS_SECRET_KEY, sinkOption.getSecretKey());
            }
            if (StringUtils.isNotBlank(sinkOption.getEndpoint())) {
                hadoopConf.set(S3Configs.OSS_ENDPOINT, sinkOption.getEndpoint());
            }
            if (StringUtils.isNotBlank(sinkOption.getFsClientImpl())) {
                hadoopConf.set(S3Configs.OSS_S3A_CLIENT_IMPL, sinkOption.getFsClientImpl());
            } else {
                hadoopConf.set(S3Configs.OSS_S3A_CLIENT_IMPL, "org.apache.hadoop.fs.aliyun.oss.AliyunOSSFileSystem");
            }

            hadoopConf.set("fs.AbstractFileSystem.oss.impl", "org.apache.hadoop.fs.aliyun.oss.OSS");
        } else if (sinkType == DataSourceType.OBS) {
            if (StringUtils.isNotBlank(sinkOption.getAccessKey())) {
                hadoopConf.set(S3Configs.OBS_ACCESS_KEY, sinkOption.getAccessKey());
            }
            if (StringUtils.isNotBlank(sinkOption.getSecretKey())) {
                hadoopConf.set(S3Configs.OBS_SECRET_KEY, sinkOption.getSecretKey());
            }
            if (StringUtils.isNotBlank(sinkOption.getEndpoint())) {
                hadoopConf.set(S3Configs.OBS_ENDPOINT, sinkOption.getEndpoint());
            }
            if (StringUtils.isNotBlank(sinkOption.getFsClientImpl())) {
                hadoopConf.set(S3Configs.OBS_S3A_CLIENT_IMPL, sinkOption.getFsClientImpl());
            } else {
                hadoopConf.set(S3Configs.OBS_S3A_CLIENT_IMPL, "org.apache.hadoop.fs.obs.OBSFileSystem");
            }

            hadoopConf.set("fs.AbstractFileSystem.obs.impl", "org.apache.hadoop.fs.obs.OBS");
        } else {
            throw new IllegalArgumentException(this.getClass().getSimpleName() + " not support type: " + sinkType);
        }
    }

    @Override
    public Class<? extends DataTunnelSinkOption> getOptionClass() {
        return S3DataTunnelSinkOption.class;
    }
}
