---
schemaVersion: '1.0'
id: TR-CONN-001
type: technical
title: 发行能力盘点
domain: CONN
revision: 1
feature: FEAT-CONN
approvalStatus: REVIEWING
priority: P0
targetVersion: 5.0.0
origin: NEW
sources:
- Q41
- Q50
- Q83
dependsOn: []
components:
- connectors
- common
---

# TR-CONN-001 · 发行能力盘点

## 使用场景与规则

同一版本的 README、SPI 与发行包。按标识和方向生成差异清单时，能分辨声明、已注册和已实测三种事实。声明有写入而安装包仅含读取时，该写入标为缺口并附包名。

## 范围

适用于 5.0.0 的连接器体系。源码、说明和发行物三列分别记录，未经执行的方向不得列为通过。未通过验证的运行环境不在本条支持声明内。

## 验收标准

### AC-TR-CONN-001-01 按标识和方向生成差异清单

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** 同一版本的 README、SPI 与发行包。

**When** 按标识和方向生成差异清单。

**Then** 能分辨声明、已注册和已实测三种事实。

### AC-TR-CONN-001-02 声明有写入而安装包仅含读取

```yaml
required: true
verification:
- review
environments:
- host
```

**Given** 同一版本的 README、SPI 与发行包。

**When** 声明有写入而安装包仅含读取。

**Then** 该写入标为缺口并附包名。
