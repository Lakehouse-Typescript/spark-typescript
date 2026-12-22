package tpch;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public final class SparkCollector {
  private static final ObjectMapper JSON = new ObjectMapper();

  private SparkCollector() {}

  public static String collect(SparkSession spark, String sql) throws IOException {
    long start = System.nanoTime();
    Dataset<Row> frame = spark.sql(sql);
    List<Row> rows = frame.collectAsList();
    double elapsedMs = (System.nanoTime() - start) / 1_000_000.0;

    List<List<Object>> values = new ArrayList<>(rows.size());
    for (Row row : rows) {
      List<Object> fields = new ArrayList<>(row.size());
      for (int index = 0; index < row.size(); index++) {
        Object value = row.get(index);
        if (value instanceof BigDecimal decimal) {
          value = Map.of("$decimal", decimal.toPlainString());
        } else if (value instanceof java.sql.Date || value instanceof LocalDate) {
          value = value.toString();
        }
        fields.add(value);
      }
      values.add(fields);
    }
    return JSON.writeValueAsString(Map.of(
        "elapsedMs", elapsedMs,
        "columns", Arrays.asList(frame.columns()),
        "rows", values));
  }
}
