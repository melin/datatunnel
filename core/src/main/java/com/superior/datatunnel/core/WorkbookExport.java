package com.superior.datatunnel.core;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** Single-sheet text workbook for distributions without the external Excel provider. */
public final class WorkbookExport {
    private static final String REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";

    private static final String SHEET = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";

    private WorkbookExport() {}

    public static void write(Dataset<Row> data, String destination, boolean overwrite) throws IOException {
        var conf = data.sparkSession().sparkContext().hadoopConfiguration();
        var path = new Path(destination);
        var fs = path.getFileSystem(conf);
        var target = fs.makeQualified(path);
        var temp = new Path(target.getParent(), ".dt-" + UUID.randomUUID());
        if (fs.exists(target) && (!overwrite || fs.getFileStatus(target).isDirectory())) {
            throw new IOException("Cannot append to an existing workbook without the Excel provider");
        }
        try {
            try (var zip = new ZipOutputStream(fs.create(temp, false))) {
                entry(
                        zip,
                        "[Content_Types].xml",
                        "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\">"
                                + "<Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/>"
                                + "<Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/>"
                                + "<Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/></Types>");
                entry(zip, "_rels/.rels", link("officeDocument", "xl/workbook.xml"));
                entry(
                        zip,
                        "xl/workbook.xml",
                        "<workbook xmlns=\"" + SHEET + "\" xmlns:r=\"" + REL
                                + "\"><sheets><sheet name=\"Data\" sheetId=\"1\" r:id=\"r1\"/></sheets></workbook>");
                entry(zip, "xl/_rels/workbook.xml.rels", link("worksheet", "worksheets/sheet1.xml"));
                entry(zip, "xl/worksheets/sheet1.xml", "<worksheet xmlns=\"" + SHEET + "\"><sheetData>");
                row(zip, data.columns());
                var rows = data.toLocalIterator();
                int count = 1;
                while (rows.hasNext()) {
                    if (++count > 1048576) {
                        throw new IOException("XLSX row limit exceeded");
                    }
                    Row record = rows.next();
                    String[] cells = new String[record.size()];
                    for (int i = 0; i < cells.length; i++) {
                        cells[i] = record.isNullAt(i) ? "" : record.get(i).toString();
                    }
                    row(zip, cells);
                }
                zip.write("</sheetData></worksheet>".getBytes(StandardCharsets.UTF_8));
            }
            FileContext.getFileContext(target.toUri(), conf)
                    .rename(temp, target, overwrite ? Options.Rename.OVERWRITE : Options.Rename.NONE);
        } finally {
            fs.delete(temp, false);
        }
    }

    private static String link(String type, String target) {
        return "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
                + "<Relationship Id=\"r1\" Type=\"" + REL + "/" + type + "\" Target=\"" + target
                + "\"/></Relationships>";
    }

    private static void entry(ZipOutputStream zip, String name, String xml) throws IOException {
        zip.putNextEntry(new ZipEntry(name));
        zip.write(xml.getBytes(StandardCharsets.UTF_8));
    }

    private static void row(ZipOutputStream zip, String[] cells) throws IOException {
        if (cells.length > 16384) {
            throw new IOException("XLSX column limit exceeded");
        }
        var xml = new StringBuilder("<row>");
        for (String text : cells) {
            if (text.length() > 32767
                    || text.codePoints()
                            .anyMatch(c -> (c < 32 && c != 9 && c != 10 && c != 13) || c == 65534 || c == 65535)) {
                throw new IOException("Invalid XLSX cell");
            }
            xml.append("<c t=\"inlineStr\"><is><t xml:space=\"preserve\">")
                    .append(text.replace("&", "&amp;")
                            .replace("<", "&lt;")
                            .replace(">", "&gt;")
                            .replace("\r", "&#13;"))
                    .append("</t></is></c>");
        }
        zip.write(xml.append("</row>").toString().getBytes(StandardCharsets.UTF_8));
    }
}
