/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.nvidia.spark.rapids.parquet;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.bloomfilterlevel.BloomFilterImpl;
import org.apache.parquet.filter2.predicate.LogicalInverseRewriter;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.SchemaCompatibilityValidator;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.filter2.statisticslevel.StatisticsFilter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.PrimitiveComparator;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fast, zero-HashSet-expansion Parquet row-group filter matching parquet-mr 1.13 semantics
 * (StatisticsFilter -> DictionaryFilter -> BloomFilter) without mutating Hadoop Configuration
 * or expanding dictionaries into boxed HashSets.
 */
@SuppressWarnings("deprecation")
public final class FastParquetRowGroupFilter {
  private static final Logger LOG = LoggerFactory.getLogger(FastParquetRowGroupFilter.class);
  private static final Object NULL_DICT_SENTINEL = new Object();

  private FastParquetRowGroupFilter() {}

  public static FilterPredicate rewriteAndValidate(
      FilterPredicate predicate,
      org.apache.parquet.schema.MessageType fileSchema) {
    if (predicate == null) {
      return null;
    }
    FilterPredicate pred = LogicalInverseRewriter.rewrite(predicate);
    SchemaCompatibilityValidator.validate(pred, fileSchema);
    return pred;
  }

  @SuppressWarnings("deprecation")
  public static List<BlockMetaData> filterBlocks(
      Configuration conf,
      ParquetMetadata footer,
      Path filePath,
      FilterPredicate predicate) throws IOException {
    List<BlockMetaData> blocks = footer.getBlocks();
    if (blocks.isEmpty() || predicate == null) {
      return blocks;
    }
    FilterPredicate pred = rewriteAndValidate(predicate, footer.getFileMetaData().getSchema());
    return filterBlocksPreValidated(conf, footer, filePath, pred);
  }

  @SuppressWarnings("deprecation")
  public static List<BlockMetaData> filterBlocksPreValidated(
      Configuration conf,
      ParquetMetadata footer,
      Path filePath,
      FilterPredicate pred) throws IOException {
    List<BlockMetaData> blocks = footer.getBlocks();
    if (blocks.isEmpty() || pred == null) {
      return blocks;
    }

    boolean useStats = conf.getBoolean(ParquetInputFormat.STATS_FILTERING_ENABLED, true);
    boolean useDict = conf.getBoolean(ParquetInputFormat.DICTIONARY_FILTERING_ENABLED, true);
    boolean useBloom = conf.getBoolean(ParquetInputFormat.BLOOM_FILTERING_ENABLED, true);

    List<BlockMetaData> surviving = new ArrayList<>(blocks.size());
    if (useStats) {
      for (int i = 0; i < blocks.size(); i++) {
        BlockMetaData block = blocks.get(i);
        if (!StatisticsFilter.canDrop(pred, block.getColumns())) {
          surviving.add(block);
        }
      }
    } else {
      surviving.addAll(blocks);
    }

    if (surviving.isEmpty() || (!useDict && !useBloom)) {
      return surviving;
    }

    // Lazily open ParquetFileReader only if a dictionary page or bloom filter actually needs I/O.
    ParquetFileReader reader = null;
    try {
      List<BlockMetaData> result = new ArrayList<>(surviving.size());
      for (int i = 0; i < surviving.size(); i++) {
        BlockMetaData block = surviving.get(i);
        boolean dropped = false;
        if (useDict) {
          final BlockMetaData currentBlock = block;
          final ParquetFileReader[] readerRef = new ParquetFileReader[]{reader};
          LazyDictStore lazyStore = new LazyDictStore(conf, footer, filePath, surviving, currentBlock, readerRef);
          dropped = FastDictionaryFilter.canDrop(pred, block.getColumns(), lazyStore);
          reader = readerRef[0];
        }
        if (!dropped && useBloom && hasAnyBloomFilter(block)) {
          if (reader == null) {
            reader = openNoFilterReader(conf, footer, filePath, surviving);
          }
          dropped = BloomFilterImpl.canDrop(pred, block.getColumns(), reader.getBloomFilterDataReader(block));
        }
        if (!dropped) {
          result.add(block);
        }
      }
      return result;
    } finally {
      if (reader != null) {
        reader.close();
      }
    }
  }

  private static boolean hasAnyBloomFilter(BlockMetaData block) {
    List<ColumnChunkMetaData> cols = block.getColumns();
    for (int i = 0; i < cols.size(); i++) {
      if (cols.get(i).getBloomFilterOffset() >= 0) {
        return true;
      }
    }
    return false;
  }

  @SuppressWarnings("deprecation")
  private static ParquetFileReader openNoFilterReader(
      Configuration conf,
      ParquetMetadata footer,
      Path filePath,
      List<BlockMetaData> blocks) throws IOException {
    Configuration readerConf = conf;
    if (conf.get(ParquetInputFormat.FILTER_PREDICATE) != null) {
      readerConf = new Configuration(conf);
      readerConf.unset(ParquetInputFormat.FILTER_PREDICATE);
    }
    return new ParquetFileReader(readerConf, footer.getFileMetaData(), filePath,
        blocks, Collections.emptyList());
  }

  private static final class LazyDictStore implements DictionaryPageReadStore {
    private final Configuration conf;
    private final ParquetMetadata footer;
    private final Path filePath;
    private final List<BlockMetaData> allBlocks;
    private final BlockMetaData block;
    private final ParquetFileReader[] readerRef;
    private DictionaryPageReadStore delegate;

    LazyDictStore(Configuration conf, ParquetMetadata footer, Path filePath,
                  List<BlockMetaData> allBlocks, BlockMetaData block,
                  ParquetFileReader[] readerRef) {
      this.conf = conf;
      this.footer = footer;
      this.filePath = filePath;
      this.allBlocks = allBlocks;
      this.block = block;
      this.readerRef = readerRef;
    }

    @Override
    public DictionaryPage readDictionaryPage(ColumnDescriptor descriptor) {
      if (delegate == null) {
        if (readerRef[0] == null) {
          try {
            readerRef[0] = openNoFilterReader(conf, footer, filePath, allBlocks);
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        }
        delegate = readerRef[0].getDictionaryReader(block);
      }
      return delegate.readDictionaryPage(descriptor);
    }
  }

  private static final class FastDictionaryFilter implements FilterPredicate.Visitor<Boolean> {
    private final Map<ColumnPath, ColumnChunkMetaData> columns;
    private final DictionaryPageReadStore dictionaries;
    private final Map<ColumnPath, Object> dictCache = new HashMap<>(4);

    static boolean canDrop(
        FilterPredicate pred,
        List<ColumnChunkMetaData> columns,
        DictionaryPageReadStore dictionaries) {
      return pred.accept(new FastDictionaryFilter(columns, dictionaries));
    }

    private FastDictionaryFilter(List<ColumnChunkMetaData> colList,
                                 DictionaryPageReadStore dictionaries) {
      this.columns = new HashMap<>((int) (colList.size() / 0.75f) + 1);
      for (int i = 0; i < colList.size(); i++) {
        ColumnChunkMetaData c = colList.get(i);
        this.columns.put(c.getPath(), c);
      }
      this.dictionaries = dictionaries;
    }

    private ColumnChunkMetaData getColumnChunk(ColumnPath path) {
      return columns.get(path);
    }

    private static boolean hasNonDictionaryPages(ColumnChunkMetaData meta) {
      EncodingStats stats = meta.getEncodingStats();
      if (stats != null) {
        return stats.hasNonDictionaryEncodedPages();
      }
      Set<Encoding> encs = meta.getEncodings();
      if (!encs.contains(Encoding.PLAIN_DICTIONARY)) {
        return true;
      }
      for (Encoding e : encs) {
        if (e != Encoding.PLAIN_DICTIONARY && e != Encoding.RLE && e != Encoding.BIT_PACKED) {
          return true;
        }
      }
      return false;
    }

    private static boolean hasNulls(ColumnChunkMetaData meta) {
      Statistics<?> stats = meta.getStatistics();
      return stats == null || !stats.isNumNullsSet() || stats.getNumNulls() > 0;
    }

    private Dictionary getDictionary(ColumnChunkMetaData meta) throws IOException {
      ColumnPath path = meta.getPath();
      Object cached = dictCache.get(path);
      if (cached != null) {
        return cached == NULL_DICT_SENTINEL ? null : (Dictionary) cached;
      }
      ColumnDescriptor desc = new ColumnDescriptor(
          path.toArray(), meta.getPrimitiveType(), -1, -1);
      DictionaryPage page;
      try {
        page = dictionaries.readDictionaryPage(desc);
      } catch (RuntimeException e) {
        if (e.getCause() instanceof IOException) {
          throw (IOException) e.getCause();
        }
        throw e;
      }
      if (page == null) {
        dictCache.put(path, NULL_DICT_SENTINEL);
        return null;
      }
      Dictionary dict = page.getEncoding().initDictionary(desc, page);
      dictCache.put(path, dict != null ? dict : NULL_DICT_SENTINEL);
      return dict;
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.Eq<T> eq) {
      T value = eq.getValue();
      if (value == null) {
        return false;
      }
      ColumnChunkMetaData meta = getColumnChunk(eq.getColumn().getColumnPath());
      if (meta == null) {
        return true;
      }
      if (hasNonDictionaryPages(meta)) {
        return false;
      }
      Statistics<?> stats = meta.getStatistics();
      if (stats != null && stats.hasNonNullValue()) {
        if (stats instanceof IntStatistics && value instanceof Integer) {
          int target = ((Integer) value).intValue();
          IntStatistics is = (IntStatistics) stats;
          if (is.getMin() == target || is.getMax() == target) {
            return false;
          }
        } else if (stats instanceof LongStatistics && value instanceof Long) {
          long target = ((Long) value).longValue();
          LongStatistics ls = (LongStatistics) stats;
          if (ls.getMin() == target || ls.getMax() == target) {
            return false;
          }
        }
      }
      try {
        Dictionary dict = getDictionary(meta);
        if (dict == null) {
          return false;
        }
        int maxId = dict.getMaxId();
        PrimitiveTypeName typeName = meta.getPrimitiveType().getPrimitiveTypeName();
        switch (typeName) {
          case INT32: {
            int target = ((Integer) value).intValue();
            for (int i = 0; i <= maxId; i++) {
              if (dict.decodeToInt(i) == target) return false;
            }
            return true;
          }
          case INT64: {
            long target = ((Long) value).longValue();
            for (int i = 0; i <= maxId; i++) {
              if (dict.decodeToLong(i) == target) return false;
            }
            return true;
          }
          case FLOAT: {
            float target = ((Float) value).floatValue();
            for (int i = 0; i <= maxId; i++) {
              if (Float.compare(dict.decodeToFloat(i), target) == 0) return false;
            }
            return true;
          }
          case DOUBLE: {
            double target = ((Double) value).doubleValue();
            for (int i = 0; i <= maxId; i++) {
              if (Double.compare(dict.decodeToDouble(i), target) == 0) return false;
            }
            return true;
          }
          case BINARY:
          case FIXED_LEN_BYTE_ARRAY: {
            Binary target = (Binary) value;
            for (int i = 0; i <= maxId; i++) {
              if (target.equals(dict.decodeToBinary(i))) return false;
            }
            return true;
          }
          default:
            return false;
        }
      } catch (IOException e) {
        LOG.warn("Failed to process dictionary for filter evaluation.", e);
        return false;
      }
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.NotEq<T> notEq) {
      ColumnChunkMetaData meta = getColumnChunk(notEq.getColumn().getColumnPath());
      T value = notEq.getValue();
      if (value == null && meta == null) {
        return true;
      }
      if (value == null || meta == null) {
        return false;
      }
      if (hasNulls(meta) || hasNonDictionaryPages(meta)) {
        return false;
      }
      Statistics<?> stats = meta.getStatistics();
      if (stats != null && stats.hasNonNullValue()) {
        if (stats instanceof IntStatistics) {
          IntStatistics is = (IntStatistics) stats;
          if (is.getMin() != is.getMax()) {
            return false;
          }
        } else if (stats instanceof LongStatistics) {
          LongStatistics ls = (LongStatistics) stats;
          if (ls.getMin() != ls.getMax()) {
            return false;
          }
        }
      }
      try {
        Dictionary dict = getDictionary(meta);
        if (dict == null) {
          return false;
        }
        int maxId = dict.getMaxId();
        if (maxId < 0) {
          return false;
        }
        PrimitiveTypeName typeName = meta.getPrimitiveType().getPrimitiveTypeName();
        switch (typeName) {
          case INT32: {
            int target = ((Integer) value).intValue();
            for (int i = 0; i <= maxId; i++) {
              if (dict.decodeToInt(i) != target) return false;
            }
            return true;
          }
          case INT64: {
            long target = ((Long) value).longValue();
            for (int i = 0; i <= maxId; i++) {
              if (dict.decodeToLong(i) != target) return false;
            }
            return true;
          }
          case FLOAT: {
            float target = ((Float) value).floatValue();
            for (int i = 0; i <= maxId; i++) {
              if (Float.compare(dict.decodeToFloat(i), target) != 0) return false;
            }
            return true;
          }
          case DOUBLE: {
            double target = ((Double) value).doubleValue();
            for (int i = 0; i <= maxId; i++) {
              if (Double.compare(dict.decodeToDouble(i), target) != 0) return false;
            }
            return true;
          }
          case BINARY:
          case FIXED_LEN_BYTE_ARRAY: {
            Binary target = (Binary) value;
            for (int i = 0; i <= maxId; i++) {
              if (!target.equals(dict.decodeToBinary(i))) return false;
            }
            return true;
          }
          default:
            return false;
        }
      } catch (IOException e) {
        LOG.warn("Failed to process dictionary for filter evaluation.", e);
        return false;
      }
    }

    private static final int OP_LT = 0;
    private static final int OP_LTEQ = 1;
    private static final int OP_GT = 2;
    private static final int OP_GTEQ = 3;

    private static boolean matchesCompare(int cmpRes, int op) {
      switch (op) {
        case OP_LT:   return cmpRes < 0;
        case OP_LTEQ: return cmpRes <= 0;
        case OP_GT:   return cmpRes > 0;
        case OP_GTEQ: return cmpRes >= 0;
        default:      return true;
      }
    }

    @SuppressWarnings("unchecked")
    private <T extends Comparable<T>> Boolean visitCompare(
        ColumnPath colPath, T value, int op) {
      ColumnChunkMetaData meta = getColumnChunk(colPath);
      if (meta == null) {
        return true;
      }
      if (hasNonDictionaryPages(meta)) {
        return false;
      }
      Statistics<?> stats = meta.getStatistics();
      if (stats != null && stats.hasNonNullValue()) {
        PrimitiveComparator<T> cmp = meta.getPrimitiveType().comparator();
        if (stats instanceof IntStatistics && value instanceof Integer) {
          int target = ((Integer) value).intValue();
          IntStatistics is = (IntStatistics) stats;
          int bound = (op == OP_LT || op == OP_LTEQ) ? is.getMin() : is.getMax();
          if (matchesCompare(cmp.compare(bound, target), op)) {
            return false;
          }
        } else if (stats instanceof LongStatistics && value instanceof Long) {
          long target = ((Long) value).longValue();
          LongStatistics ls = (LongStatistics) stats;
          long bound = (op == OP_LT || op == OP_LTEQ) ? ls.getMin() : ls.getMax();
          if (matchesCompare(cmp.compare(bound, target), op)) {
            return false;
          }
        }
      }
      try {
        Dictionary dict = getDictionary(meta);
        if (dict == null) {
          return false;
        }
        int maxId = dict.getMaxId();
        PrimitiveComparator<T> cmp = meta.getPrimitiveType().comparator();
        PrimitiveTypeName typeName = meta.getPrimitiveType().getPrimitiveTypeName();
        switch (typeName) {
          case INT32: {
            int target = ((Integer) value).intValue();
            for (int i = 0; i <= maxId; i++) {
              if (matchesCompare(cmp.compare(dict.decodeToInt(i), target), op)) return false;
            }
            return true;
          }
          case INT64: {
            long target = ((Long) value).longValue();
            for (int i = 0; i <= maxId; i++) {
              if (matchesCompare(cmp.compare(dict.decodeToLong(i), target), op)) return false;
            }
            return true;
          }
          case FLOAT: {
            float target = ((Float) value).floatValue();
            for (int i = 0; i <= maxId; i++) {
              if (matchesCompare(cmp.compare(dict.decodeToFloat(i), target), op)) return false;
            }
            return true;
          }
          case DOUBLE: {
            double target = ((Double) value).doubleValue();
            for (int i = 0; i <= maxId; i++) {
              if (matchesCompare(cmp.compare(dict.decodeToDouble(i), target), op)) return false;
            }
            return true;
          }
          case BINARY:
          case FIXED_LEN_BYTE_ARRAY: {
            PrimitiveComparator<Binary> binCmp = (PrimitiveComparator<Binary>) cmp;
            Binary target = (Binary) value;
            for (int i = 0; i <= maxId; i++) {
              if (matchesCompare(binCmp.compare(dict.decodeToBinary(i), target), op)) return false;
            }
            return true;
          }
          default:
            return false;
        }
      } catch (IOException e) {
        LOG.warn("Failed to process dictionary for filter evaluation.", e);
        return false;
      }
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.Lt<T> lt) {
      return visitCompare(lt.getColumn().getColumnPath(), lt.getValue(), OP_LT);
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.LtEq<T> ltEq) {
      return visitCompare(ltEq.getColumn().getColumnPath(), ltEq.getValue(), OP_LTEQ);
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.Gt<T> gt) {
      return visitCompare(gt.getColumn().getColumnPath(), gt.getValue(), OP_GT);
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.GtEq<T> gtEq) {
      return visitCompare(gtEq.getColumn().getColumnPath(), gtEq.getValue(), OP_GTEQ);
    }

    private static int[] toSortedInts(Set<?> values) {
      int[] arr = new int[values.size()];
      int idx = 0;
      for (Object o : values) {
        arr[idx++] = ((Integer) o).intValue();
      }
      if (arr.length > 8) {
        Arrays.sort(arr);
      }
      return arr;
    }

    private static boolean containsInt(int[] arr, int v) {
      if (arr.length <= 8) {
        for (int i = 0; i < arr.length; i++) {
          if (arr[i] == v) return true;
        }
        return false;
      }
      return Arrays.binarySearch(arr, v) >= 0;
    }

    private static long[] toSortedLongs(Set<?> values) {
      long[] arr = new long[values.size()];
      int idx = 0;
      for (Object o : values) {
        arr[idx++] = ((Long) o).longValue();
      }
      if (arr.length > 8) {
        Arrays.sort(arr);
      }
      return arr;
    }

    private static boolean containsLong(long[] arr, long v) {
      if (arr.length <= 8) {
        for (int i = 0; i < arr.length; i++) {
          if (arr[i] == v) return true;
        }
        return false;
      }
      return Arrays.binarySearch(arr, v) >= 0;
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.In<T> in) {
      Set<T> values = in.getValues();
      if (values.contains(null)) {
        return false;
      }
      ColumnChunkMetaData meta = getColumnChunk(in.getColumn().getColumnPath());
      if (meta == null) {
        return true;
      }
      if (hasNonDictionaryPages(meta)) {
        return false;
      }
      if (values.isEmpty()) {
        return true;
      }
      Statistics<?> stats = meta.getStatistics();
      if (stats != null && stats.hasNonNullValue()) {
        if (stats instanceof IntStatistics) {
          IntStatistics is = (IntStatistics) stats;
          if (values.contains(is.getMin()) || values.contains(is.getMax())) {
            return false;
          }
        } else if (stats instanceof LongStatistics) {
          LongStatistics ls = (LongStatistics) stats;
          if (values.contains(ls.getMin()) || values.contains(ls.getMax())) {
            return false;
          }
        }
      }
      try {
        Dictionary dict = getDictionary(meta);
        if (dict == null) {
          return false;
        }
        int maxId = dict.getMaxId();
        if (values.isEmpty()) {
          return true;
        }
        PrimitiveTypeName typeName = meta.getPrimitiveType().getPrimitiveTypeName();
        switch (typeName) {
          case INT32: {
            int[] targets = toSortedInts(values);
            for (int i = 0; i <= maxId; i++) {
              if (containsInt(targets, dict.decodeToInt(i))) return false;
            }
            return true;
          }
          case INT64: {
            long[] targets = toSortedLongs(values);
            for (int i = 0; i <= maxId; i++) {
              if (containsLong(targets, dict.decodeToLong(i))) return false;
            }
            return true;
          }
          case FLOAT: {
            for (int i = 0; i <= maxId; i++) {
              if (values.contains(dict.decodeToFloat(i))) return false;
            }
            return true;
          }
          case DOUBLE: {
            for (int i = 0; i <= maxId; i++) {
              if (values.contains(dict.decodeToDouble(i))) return false;
            }
            return true;
          }
          case BINARY:
          case FIXED_LEN_BYTE_ARRAY: {
            for (int i = 0; i <= maxId; i++) {
              if (values.contains(dict.decodeToBinary(i))) return false;
            }
            return true;
          }
          default:
            return false;
        }
      } catch (IOException e) {
        LOG.warn("Failed to process dictionary for filter evaluation.", e);
        return false;
      }
    }

    @Override
    public <T extends Comparable<T>> Boolean visit(Operators.NotIn<T> notIn) {
      Set<T> values = notIn.getValues();
      ColumnChunkMetaData meta = getColumnChunk(notIn.getColumn().getColumnPath());
      if (values.size() == 1 && values.contains(null) && meta == null) {
        return true;
      }
      if (values.contains(null) || meta == null) {
        return false;
      }
      if (hasNulls(meta) || hasNonDictionaryPages(meta)) {
        return false;
      }
      Statistics<?> stats = meta.getStatistics();
      if (stats != null && stats.hasNonNullValue()) {
        if (stats instanceof IntStatistics) {
          IntStatistics is = (IntStatistics) stats;
          if (!values.contains(is.getMin()) || !values.contains(is.getMax())) {
            return false;
          }
        } else if (stats instanceof LongStatistics) {
          LongStatistics ls = (LongStatistics) stats;
          if (!values.contains(ls.getMin()) || !values.contains(ls.getMax())) {
            return false;
          }
        }
      }
      try {
        Dictionary dict = getDictionary(meta);
        if (dict == null) {
          return false;
        }
        int maxId = dict.getMaxId();
        PrimitiveTypeName typeName = meta.getPrimitiveType().getPrimitiveTypeName();
        switch (typeName) {
          case INT32: {
            int[] targets = toSortedInts(values);
            for (int i = 0; i <= maxId; i++) {
              if (!containsInt(targets, dict.decodeToInt(i))) return false;
            }
            return true;
          }
          case INT64: {
            long[] targets = toSortedLongs(values);
            for (int i = 0; i <= maxId; i++) {
              if (!containsLong(targets, dict.decodeToLong(i))) return false;
            }
            return true;
          }
          case FLOAT: {
            for (int i = 0; i <= maxId; i++) {
              if (!values.contains(dict.decodeToFloat(i))) return false;
            }
            return true;
          }
          case DOUBLE: {
            for (int i = 0; i <= maxId; i++) {
              if (!values.contains(dict.decodeToDouble(i))) return false;
            }
            return true;
          }
          case BINARY:
          case FIXED_LEN_BYTE_ARRAY: {
            for (int i = 0; i <= maxId; i++) {
              if (!values.contains(dict.decodeToBinary(i))) return false;
            }
            return true;
          }
          default:
            return false;
        }
      } catch (IOException e) {
        LOG.warn("Failed to process dictionary for filter evaluation.", e);
        return false;
      }
    }

    @Override
    public Boolean visit(Operators.And and) {
      return and.getLeft().accept(this) || and.getRight().accept(this);
    }

    @Override
    public Boolean visit(Operators.Or or) {
      return or.getLeft().accept(this) && or.getRight().accept(this);
    }

    @Override
    public Boolean visit(Operators.Not not) {
      throw new IllegalArgumentException(
          "This predicate contains a not! Did you forget to run this predicate through LogicalInverseRewriter?" + not);
    }

    @SuppressWarnings("unchecked")
    private <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visitUserDefined(
        Operators.UserDefined<T, U> udp, boolean inverted) {
      ColumnChunkMetaData meta = getColumnChunk(udp.getColumn().getColumnPath());
      U pred = udp.getUserDefinedPredicate();
      if (meta == null) {
        return inverted ? pred.acceptsNullValue() : !pred.acceptsNullValue();
      }
      if (hasNonDictionaryPages(meta)) {
        return false;
      }
      try {
        Dictionary dict = getDictionary(meta);
        if (dict == null) {
          return false;
        }
        int maxId = dict.getMaxId();
        PrimitiveTypeName typeName = meta.getPrimitiveType().getPrimitiveTypeName();
        switch (typeName) {
          case INT32:
            for (int i = 0; i <= maxId; i++) {
              boolean keep = pred.keep((T) Integer.valueOf(dict.decodeToInt(i)));
              if (keep != inverted) return false;
            }
            return true;
          case INT64:
            for (int i = 0; i <= maxId; i++) {
              boolean keep = pred.keep((T) Long.valueOf(dict.decodeToLong(i)));
              if (keep != inverted) return false;
            }
            return true;
          case FLOAT:
            for (int i = 0; i <= maxId; i++) {
              boolean keep = pred.keep((T) Float.valueOf(dict.decodeToFloat(i)));
              if (keep != inverted) return false;
            }
            return true;
          case DOUBLE:
            for (int i = 0; i <= maxId; i++) {
              boolean keep = pred.keep((T) Double.valueOf(dict.decodeToDouble(i)));
              if (keep != inverted) return false;
            }
            return true;
          case BINARY:
          case FIXED_LEN_BYTE_ARRAY:
            for (int i = 0; i <= maxId; i++) {
              boolean keep = pred.keep((T) dict.decodeToBinary(i));
              if (keep != inverted) return false;
            }
            return true;
          default:
            return false;
        }
      } catch (IOException e) {
        LOG.warn("Failed to process dictionary for filter evaluation.", e);
        return false;
      }
    }

    @Override
    public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visit(
        Operators.UserDefined<T, U> udp) {
      return visitUserDefined(udp, false);
    }

    @Override
    public <T extends Comparable<T>, U extends UserDefinedPredicate<T>> Boolean visit(
        Operators.LogicalNotUserDefined<T, U> udp) {
      return visitUserDefined(udp.getUserDefined(), true);
    }
  }
}
