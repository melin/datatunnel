## 5.0.0-SNAPSHOT 工程基线

在仓库根目录使用 JDK 17、Maven 3.9.x 和 Git 完整检出。当前基线为 Spark 3.5.8、Scala 2.12.18。构建会运行 Spotless、Checkstyle 和已有测试。DistCp 本地 Spark 测试需要能在回环地址监听。

```sh
mvn -B -ntp validate
SPARK_LOCAL_IP=127.0.0.1 mvn -B -ntp clean verify
```

构件位于 `assembly/target/datatunnel-5.0.0-SNAPSHOT.tar.gz`。尚未认证 Spark 4.1。旧的 Spark 4 方言源文件保留在 `connectors/jdbc/src/main/spark-4/`，不在本次编译路径中。

### 重放 M0.1 检查

以下脚本使用 Python 3.11 及以上版本，从本地 HEAD 新建隔离检出，未提交的编辑不会进入检出。默认完整检查使用两个空 Maven 本地仓库，比较有效 POM 中的插件版本，核对 DistCp 测试报告和构件摘要。插件检查对正常模块执行 validate，随后分别注入 Java、Scala 格式和 Checkstyle 反例，验证插件、文件名和源码未被改写。

```sh
python3.11 dev/verify-build.py --plugins-only
python3.11 dev/verify-build.py --jobs 3
```

可用 `--settings /path/to/settings.xml` 指定第三方依赖镜像。镜像必须包含依赖和版本范围元数据，禁止使用本机预装的 DataTunnel 父工程。只有插件检查模式允许用 `--repository` 复用已有 Maven 仓库。临时目录中包含两份工作区、日志与缓存，核对结果后可回收。不要提交本机 settings 或原始日志。

如确需格式化，在独立变更中显式运行 `mvn spotless:apply` 并审查差异。日常构建不自动格式化或跳过测试。

### 构建AWS EMR Serverless镜像(AMD64) (美东)
```
docker logout public.ecr.aws
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin 654654620044.dkr.ecr.us-east-1.amazonaws.com
docker buildx build -f Dockerfile-AWS --platform linux/amd64 -t cyberdata/emr-spark .
docker tag cyberdata/emr-spark:latest 654654620044.dkr.ecr.us-east-1.amazonaws.com/cyberdata/emr-spark:latest
docker push 654654620044.dkr.ecr.us-east-1.amazonaws.com/cyberdata/emr-spark:latest
```

ruixin image (新加坡)
```
docker logout public.ecr.aws
aws ecr get-login-password --region ap-southeast-1 --profile ruixin_southeast | docker login --username AWS --password-stdin 753463419839.dkr.ecr.ap-southeast-1.amazonaws.com

docker buildx build -f Dockerfile-AWS --platform linux/amd64 -t cyberdata .
docker tag cyberdata:latest 753463419839.dkr.ecr.ap-southeast-1.amazonaws.com/cyberdata:latest
docker push 753463419839.dkr.ecr.ap-southeast-1.amazonaws.com/cyberdata:latest
```

ruixin image (美东)
```
docker logout public.ecr.aws
aws ecr get-login-password --region us-east-1 --profile ruixin_us_east | docker login --username AWS --password-stdin 257394478466.dkr.ecr.us-east-1.amazonaws.com/cyberdata

docker buildx build -f Dockerfile-AWS --platform linux/amd64 -t cyberdata .
docker tag cyberdata:latest 257394478466.dkr.ecr.us-east-1.amazonaws.com/cyberdata:latest
docker push 257394478466.dkr.ecr.us-east-1.amazonaws.com/cyberdata:latest

```

redtiger image (美东)
```
# 需要权限: ecr:InitiateLayerUpload 
docker logout public.ecr.aws
aws ecr get-login-password --region us-east-1 --profile redtiger | docker login --username AWS --password-stdin 537124946315.dkr.ecr.us-east-1.amazonaws.com

docker buildx build -f Dockerfile-AWS --platform linux/amd64 -t data-warehouse/cyberdata .
docker tag data-warehouse/cyberdata:latest 537124946315.dkr.ecr.us-east-1.amazonaws.com/data-warehouse/cyberdata:latest
docker push 537124946315.dkr.ecr.us-east-1.amazonaws.com/data-warehouse/cyberdata:latest
```

cyberdata image
```
docker login --username admin --password-stdin 172.88.0.30:5220
docker buildx build -f Dockerfile-Apache --platform linux/amd64 -t cyberdata-spark:3.5 .
docker tag cyberdata-spark:3.5 172.88.0.30:5220/deps/cyberdata-spark:3.5
docker push 172.88.0.30:5220/deps/cyberdata-spark:3.5
```

### EMR Serverless ECR 仓库镜像需要添加权限

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ECRRepositoryPolicy-EMRServerless",
      "Effect": "Allow",
      "Principal": {
        "Service": "emr-serverless.amazonaws.com",
        "AWS": "提交用户ARN"
      },
      "Action": [
        "ecr:BatchCheckLayerAvailability",
        "ecr:BatchGetImage",
        "ecr:CompleteLayerUpload",
        "ecr:DescribeImages",
        "ecr:DescribeRepositories",
        "ecr:GetDownloadUrlForLayer",
        "ecr:InitiateLayerUpload",
        "ecr:PutImage",
        "ecr:UploadLayerPart"
      ]
    }
  ]
}
```