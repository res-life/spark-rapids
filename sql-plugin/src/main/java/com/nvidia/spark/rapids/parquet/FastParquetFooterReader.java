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

import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Zero-allocation direct Thrift TCompactProtocol Parquet FileMetaData reader.
 * Caches MessageType/ColumnPath[]/PrimitiveType[] by raw schema byte-slice and
 * KeyValueMetaData by raw kv byte-slice so repeated files of the same table allocate
 * zero Strings (eliminating InterningProtocol.readString / readFieldBegin / fromFormatEncodings).
 * Falls back cleanly to ParquetMetadataConverter (returns null) for any unseen schema/kv,
 * nested/encrypted/unusual layout, or unexpected Thrift construct.
 */
@SuppressWarnings("deprecation")
public final class FastParquetFooterReader {

  private static final int MAX_CACHE = 256;

  // Thrift TCompactProtocol field types
  private static final int CT_STOP = 0;
  private static final int CT_BOOLEAN_TRUE = 1;
  private static final int CT_BOOLEAN_FALSE = 2;
  private static final int CT_BYTE = 3;
  private static final int CT_I16 = 4;
  private static final int CT_I32 = 5;
  private static final int CT_I64 = 6;
  private static final int CT_DOUBLE = 7;
  private static final int CT_BINARY = 8;
  private static final int CT_LIST = 9;
  private static final int CT_SET = 10;
  private static final int CT_MAP = 11;
  private static final int CT_STRUCT = 12;

  // Parquet format CompressionCodec enum -> CompressionCodecName
  private static final CompressionCodecName[] CODEC_TABLE = new CompressionCodecName[16];
  static {
    CODEC_TABLE[0] = CompressionCodecName.UNCOMPRESSED;
    CODEC_TABLE[1] = CompressionCodecName.SNAPPY;
    CODEC_TABLE[2] = CompressionCodecName.GZIP;
    CODEC_TABLE[3] = CompressionCodecName.LZO;
    CODEC_TABLE[4] = CompressionCodecName.BROTLI;
    CODEC_TABLE[5] = CompressionCodecName.LZ4;
    CODEC_TABLE[6] = CompressionCodecName.ZSTD;
    CODEC_TABLE[7] = CompressionCodecName.LZ4_RAW;
  }

  // Parquet format Encoding enum -> org.apache.parquet.column.Encoding
  private static final Encoding[] ENC_TABLE = new Encoding[16];
  static {
    ENC_TABLE[0] = Encoding.PLAIN;
    ENC_TABLE[2] = Encoding.PLAIN_DICTIONARY;
    ENC_TABLE[3] = Encoding.RLE;
    ENC_TABLE[4] = Encoding.BIT_PACKED;
    ENC_TABLE[5] = Encoding.DELTA_BINARY_PACKED;
    ENC_TABLE[6] = Encoding.DELTA_LENGTH_BYTE_ARRAY;
    ENC_TABLE[7] = Encoding.DELTA_BYTE_ARRAY;
    ENC_TABLE[8] = Encoding.RLE_DICTIONARY;
    ENC_TABLE[9] = Encoding.BYTE_STREAM_SPLIT;
  }

  private static final ConcurrentHashMap<Integer, Set<Encoding>> ENC_SET_CACHE =
      new ConcurrentHashMap<>(32);

  private static Set<Encoding> getEncodingSet(int mask) {
    Set<Encoding> cached = ENC_SET_CACHE.get(mask);
    if (cached != null) {
      return cached;
    }
    EnumSet<Encoding> es = EnumSet.noneOf(Encoding.class);
    for (int i = 0; i < ENC_TABLE.length; i++) {
      if ((mask & (1 << i)) != 0) {
        Encoding e = ENC_TABLE[i];
        if (e == null) {
          return null;
        }
        es.add(e);
      }
    }
    Set<Encoding> unmod = Collections.unmodifiableSet(es);
    ENC_SET_CACHE.putIfAbsent(mask, unmod);
    return unmod;
  }

  private static final class SchemaEntry {
    final byte[] raw;
    final MessageType schema;
    final ColumnPath[] paths;
    final PrimitiveType[] primTypes;

    SchemaEntry(byte[] raw, MessageType schema, ColumnPath[] paths, PrimitiveType[] primTypes) {
      this.raw = raw;
      this.schema = schema;
      this.paths = paths;
      this.primTypes = primTypes;
    }
  }

  private static final class KvEntry {
    final byte[] raw;
    final Map<String, String> kvMap;

    KvEntry(byte[] raw, Map<String, String> kvMap) {
      this.raw = raw;
      this.kvMap = kvMap;
    }
  }

  private static final class CreatedByEntry {
    final byte[] raw;
    final String value;

    CreatedByEntry(byte[] raw, String value) {
      this.raw = raw;
      this.value = value;
    }
  }

  private static final ConcurrentHashMap<Long, SchemaEntry> SCHEMA_CACHE =
      new ConcurrentHashMap<>(64);
  private static final ConcurrentHashMap<Long, KvEntry> KV_CACHE =
      new ConcurrentHashMap<>(64);
  private static final ConcurrentHashMap<Long, CreatedByEntry> CREATED_BY_CACHE =
      new ConcurrentHashMap<>(16);

  private static long fnv64(byte[] buf, int start, int end) {
    long h = 0xcbf29ce484222325L ^ ((long) (end - start) * 0x9E3779B97F4A7C15L);
    int i = start;
    long base = org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET;
    while (i + 8 <= end) {
      h ^= org.apache.spark.unsafe.Platform.getLong(buf, base + i);
      h *= 0x100000001b3L;
      i += 8;
    }
    while (i < end) {
      h ^= (buf[i] & 0xFFL);
      h *= 0x100000001b3L;
      i++;
    }
    return h ^ (h >>> 33);
  }

  private static boolean sliceEquals(byte[] buf, int start, int end, byte[] expected) {
    int len = end - start;
    if (len != expected.length) {
      return false;
    }
    int i = 0;
    long baseA = org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET + start;
    long baseB = org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET;
    while (i + 8 <= len) {
      if (org.apache.spark.unsafe.Platform.getLong(buf, baseA + i) !=
          org.apache.spark.unsafe.Platform.getLong(expected, baseB + i)) {
        return false;
      }
      i += 8;
    }
    while (i < len) {
      if (buf[start + i] != expected[i]) {
        return false;
      }
      i++;
    }
    return true;
  }

  /** Fast cursor over a byte[] speaking Thrift TCompactProtocol. */
  private static final class Cursor {
    final byte[] b;
    int p;
    final int lim;

    Cursor(byte[] b, int off, int len) {
      this.b = b;
      this.p = off;
      this.lim = off + len;
    }

    int readVarint32() {
      int result = 0;
      int shift = 0;
      while (p < lim) {
        int x = b[p++] & 0xFF;
        result |= (x & 0x7F) << shift;
        if ((x & 0x80) == 0) {
          return result;
        }
        shift += 7;
      }
      return -1;
    }

    long readVarint64() {
      long result = 0L;
      int shift = 0;
      while (p < lim) {
        long x = b[p++] & 0xFFL;
        result |= (x & 0x7FL) << shift;
        if ((x & 0x80L) == 0L) {
          return result;
        }
        shift += 7;
      }
      return -1L;
    }

    int readZigZag32() {
      int n = readVarint32();
      return (n >>> 1) ^ -(n & 1);
    }

    long readZigZag64() {
      long n = readVarint64();
      return (n >>> 1) ^ -(n & 1L);
    }

    byte[] readBinary() {
      int len = readVarint32();
      if (len < 0 || p + len > lim) {
        return null;
      }
      byte[] out = Arrays.copyOfRange(b, p, p + len);
      p += len;
      return out;
    }

    boolean skipBinary() {
      int len = readVarint32();
      if (len < 0 || p + len > lim) {
        return false;
      }
      p += len;
      return true;
    }

    boolean skipValue(int type) {
      switch (type) {
        case CT_BOOLEAN_TRUE:
        case CT_BOOLEAN_FALSE:
          return true;
        case CT_BYTE:
          if (p + 1 > lim) return false;
          p += 1;
          return true;
        case CT_I16:
        case CT_I32:
          return readVarint32() != -1 || p <= lim;
        case CT_I64:
          readVarint64();
          return p <= lim;
        case CT_DOUBLE:
          if (p + 8 > lim) return false;
          p += 8;
          return true;
        case CT_BINARY:
          return skipBinary();
        case CT_STRUCT:
          return skipStruct();
        case CT_LIST:
        case CT_SET: {
          if (p >= lim) return false;
          int hdr = b[p++] & 0xFF;
          int sz = (hdr >>> 4) & 0x0F;
          int etype = hdr & 0x0F;
          if (sz == 15) {
            sz = readVarint32();
            if (sz < 0) return false;
          }
          for (int i = 0; i < sz; i++) {
            if (!skipValue(etype)) return false;
          }
          return true;
        }
        case CT_MAP: {
          int sz = readVarint32();
          if (sz < 0) return false;
          if (sz == 0) return true;
          if (p >= lim) return false;
          int kv = b[p++] & 0xFF;
          int kt = (kv >>> 4) & 0x0F;
          int vt = kv & 0x0F;
          for (int i = 0; i < sz; i++) {
            if (!skipValue(kt) || !skipValue(vt)) return false;
          }
          return true;
        }
        default:
          return false;
      }
    }

    boolean skipStruct() {
      int lastFid = 0;
      while (p < lim) {
        int hdr = b[p++] & 0xFF;
        if (hdr == CT_STOP) {
          return true;
        }
        int delta = (hdr >>> 4) & 0x0F;
        int ftype = hdr & 0x0F;
        if (delta == 0) {
          lastFid = readZigZag32();
        } else {
          lastFid += delta;
        }
        if (!skipValue(ftype)) {
          return false;
        }
      }
      return false;
    }

    int readListHeader(int[] outElemType) {
      if (p >= lim) return -1;
      int hdr = b[p++] & 0xFF;
      int sz = (hdr >>> 4) & 0x0F;
      outElemType[0] = hdr & 0x0F;
      if (sz == 15) {
        sz = readVarint32();
      }
      return sz;
    }
  }

  /**
   * Attempts fast zero-allocation parse of a Parquet FileMetaData Thrift buffer.
   * Returns null if schema/kv cache misses or any unsupported/complex feature is present,
   * in which case the caller falls back to ParquetMetadataConverter and calls learnFromFallback().
   */
  public static ParquetMetadata tryRead(byte[] buf, int off, int len, boolean needStats) {
    Cursor c = new Cursor(buf, off, len);
    int lastFid = 0;
    int[] elemType = new int[1];

    SchemaEntry schemaEntry = null;
    KvEntry kvEntry = null;
    String createdBy = null;
    boolean hasKv = false;
    int rgStart = -1;
    int rgEnd = -1;
    int rgCount = -1;

    while (c.p < c.lim) {
      int hdr = c.b[c.p++] & 0xFF;
      if (hdr == CT_STOP) {
        break;
      }
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid = (delta == 0) ? c.readZigZag32() : (lastFid + delta);
      lastFid = fid;

      if (fid == 2 && ftype == CT_LIST) {
        int sStart = c.p;
        if (!c.skipValue(CT_LIST)) return null;
        int sEnd = c.p;
        long h = fnv64(buf, sStart, sEnd);
        SchemaEntry se = SCHEMA_CACHE.get(h);
        if (se == null || !sliceEquals(buf, sStart, sEnd, se.raw)) {
          return null;
        }
        schemaEntry = se;
      } else if (fid == 4 && ftype == CT_LIST) {
        rgStart = c.p;
        if (!c.skipValue(CT_LIST)) return null;
        rgEnd = c.p;
      } else if (fid == 5 && ftype == CT_LIST) {
        hasKv = true;
        int kStart = c.p;
        if (!c.skipValue(CT_LIST)) return null;
        int kEnd = c.p;
        long h = fnv64(buf, kStart, kEnd);
        KvEntry ke = KV_CACHE.get(h);
        if (ke == null || !sliceEquals(buf, kStart, kEnd, ke.raw)) {
          return null;
        }
        kvEntry = ke;
      } else if (fid == 6 && ftype == CT_BINARY) {
        int cbLen = c.readVarint32();
        if (cbLen < 0 || c.p + cbLen > c.lim) return null;
        int cbStart = c.p;
        int cbEnd = cbStart + cbLen;
        c.p = cbEnd;
        long h = fnv64(buf, cbStart, cbEnd);
        CreatedByEntry cbe = CREATED_BY_CACHE.get(h);
        if (cbe == null || !sliceEquals(buf, cbStart, cbEnd, cbe.raw)) {
          return null;
        }
        createdBy = cbe.value;
      } else if (fid == 8 || fid == 9) {
        // Encrypted footer -> fall back to full ParquetMetadataConverter
        return null;
      } else {
        if (!c.skipValue(ftype)) return null;
      }
    }

    if (schemaEntry == null || rgStart < 0) {
      return null;
    }

    // Parse row_groups now that schemaEntry is guaranteed present!
    Cursor rc = new Cursor(buf, rgStart, rgEnd - rgStart);
    rgCount = rc.readListHeader(elemType);
    if (rgCount < 0 || elemType[0] != CT_STRUCT) {
      return null;
    }

    List<BlockMetaData> blocks = new ArrayList<>(rgCount);
    ColumnPath[] colPaths = schemaEntry.paths;
    PrimitiveType[] primTypes = schemaEntry.primTypes;
    int numCols = colPaths.length;

    for (int r = 0; r < rgCount; r++) {
      BlockMetaData block = parseRowGroup(rc, colPaths, primTypes, numCols, needStats, elemType);
      if (block == null) {
        return null;
      }
      blocks.add(block);
    }

    Map<String, String> kvMap = hasKv ? kvEntry.kvMap : Collections.emptyMap();
    FileMetaData fmd = new FileMetaData(schemaEntry.schema, kvMap, createdBy);
    return new ParquetMetadata(fmd, blocks);
  }

  @SuppressWarnings("deprecation")
  private static BlockMetaData parseRowGroup(
      Cursor c,
      ColumnPath[] colPaths,
      PrimitiveType[] primTypes,
      int expectedCols,
      boolean needStats,
      int[] elemType) {
    BlockMetaData block = new BlockMetaData();
    int lastFid = 0;
    long rowCount = 0L;
    long totalByteSize = 0L;
    int ordinal = -1;

    while (c.p < c.lim) {
      int hdr = c.b[c.p++] & 0xFF;
      if (hdr == CT_STOP) {
        break;
      }
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid = (delta == 0) ? c.readZigZag32() : (lastFid + delta);
      lastFid = fid;

      if (fid == 1 && ftype == CT_LIST) {
        int colCount = c.readListHeader(elemType);
        if (colCount != expectedCols || elemType[0] != CT_STRUCT) {
          return null;
        }
        for (int ci = 0; ci < colCount; ci++) {
          ColumnChunkMetaData col = parseColumnChunk(
              c, colPaths[ci], primTypes[ci], needStats, elemType);
          if (col == null) {
            return null;
          }
          block.addColumn(col);
        }
      } else if (fid == 2 && ftype == CT_I64) {
        totalByteSize = c.readZigZag64();
      } else if (fid == 3 && ftype == CT_I64) {
        rowCount = c.readZigZag64();
      } else if (fid == 7 && ftype == CT_I16) {
        ordinal = c.readZigZag32();
      } else {
        if (!c.skipValue(ftype)) return null;
      }
    }
    block.setRowCount(rowCount);
    block.setTotalByteSize(totalByteSize);
    if (ordinal >= 0) {
      block.setOrdinal(ordinal);
    }
    return block;
  }

  @SuppressWarnings("deprecation")
  private static ColumnChunkMetaData parseColumnChunk(
      Cursor c,
      ColumnPath colPath,
      PrimitiveType primType,
      boolean needStats,
      int[] elemType) {
    int lastFid = 0;
    ColumnChunkMetaData result = null;

    while (c.p < c.lim) {
      int hdr = c.b[c.p++] & 0xFF;
      if (hdr == CT_STOP) {
        break;
      }
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid = (delta == 0) ? c.readZigZag32() : (lastFid + delta);
      lastFid = fid;

      if (fid == 3 && ftype == CT_STRUCT) {
        result = parseColumnMetaData(c, colPath, primType, needStats, elemType);
        if (result == null) return null;
      } else if (fid == 8 || fid == 9) {
        // Encrypted column chunk -> fallback
        return null;
      } else {
        if (!c.skipValue(ftype)) return null;
      }
    }
    return result;
  }

  @SuppressWarnings("deprecation")
  private static ColumnChunkMetaData parseColumnMetaData(
      Cursor c,
      ColumnPath colPath,
      PrimitiveType primType,
      boolean needStats,
      int[] elemType) {
    int lastFid = 0;
    int encMask = 0;
    int codecId = -1;
    long numValues = 0L;
    long totalUncomp = 0L;
    long totalComp = 0L;
    long dataPageOff = 0L;
    long dictPageOff = 0L;
    Statistics<?> stats = null;

    while (c.p < c.lim) {
      int hdr = c.b[c.p++] & 0xFF;
      if (hdr == CT_STOP) {
        break;
      }
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid = (delta == 0) ? c.readZigZag32() : (lastFid + delta);
      lastFid = fid;

      switch (fid) {
        case 2: // encodings: list<i32>
          if (ftype != CT_LIST) return null;
          int encN = c.readListHeader(elemType);
          if (encN < 0 || elemType[0] != CT_I32) return null;
          for (int i = 0; i < encN; i++) {
            int eid = c.readZigZag32();
            if (eid < 0 || eid >= 16) return null;
            encMask |= (1 << eid);
          }
          break;
        case 4: // codec: i32
          if (ftype != CT_I32) return null;
          codecId = c.readZigZag32();
          break;
        case 5: // num_values: i64
          if (ftype != CT_I64) return null;
          numValues = c.readZigZag64();
          break;
        case 6: // total_uncompressed_size: i64
          if (ftype != CT_I64) return null;
          totalUncomp = c.readZigZag64();
          break;
        case 7: // total_compressed_size: i64
          if (ftype != CT_I64) return null;
          totalComp = c.readZigZag64();
          break;
        case 9: // data_page_offset: i64
          if (ftype != CT_I64) return null;
          dataPageOff = c.readZigZag64();
          break;
        case 11: // dictionary_page_offset: i64
          if (ftype != CT_I64) return null;
          dictPageOff = c.readZigZag64();
          break;
        case 12: // statistics: struct
          if (ftype != CT_STRUCT) return null;
          if (!needStats) {
            if (!c.skipStruct()) return null;
          } else {
            stats = parseStatistics(c, primType);
            if (stats == null) return null;
          }
          break;
        default:
          // Includes field 1 (type), field 3 (path_in_schema - skipped!), field 13 (encoding_stats)
          if (!c.skipValue(ftype)) return null;
          break;
      }
    }

    if (codecId < 0 || codecId >= CODEC_TABLE.length || CODEC_TABLE[codecId] == null) {
      return null;
    }
    Set<Encoding> encSet = getEncodingSet(encMask);
    if (encSet == null) {
      return null;
    }
    return ColumnChunkMetaData.get(
        colPath,
        primType,
        CODEC_TABLE[codecId],
        null, // encodingStats unused by cuDF & FastParquetRowGroupFilter
        encSet,
        stats,
        dataPageOff,
        dictPageOff,
        numValues,
        totalComp,
        totalUncomp);
  }

  private static Statistics<?> parseStatistics(Cursor c, PrimitiveType primType) {
    int lastFid = 0;
    byte[] minVal = null;
    byte[] maxVal = null;
    byte[] oldMin = null;
    byte[] oldMax = null;
    long nullCount = -1L;

    while (c.p < c.lim) {
      int hdr = c.b[c.p++] & 0xFF;
      if (hdr == CT_STOP) {
        break;
      }
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid = (delta == 0) ? c.readZigZag32() : (lastFid + delta);
      lastFid = fid;

      if (fid == 1 && ftype == CT_BINARY) {
        oldMax = c.readBinary();
        if (oldMax == null) return null;
      } else if (fid == 2 && ftype == CT_BINARY) {
        oldMin = c.readBinary();
        if (oldMin == null) return null;
      } else if (fid == 3 && ftype == CT_I64) {
        nullCount = c.readZigZag64();
      } else if (fid == 5 && ftype == CT_BINARY) {
        maxVal = c.readBinary();
        if (maxVal == null) return null;
      } else if (fid == 6 && ftype == CT_BINARY) {
        minVal = c.readBinary();
        if (minVal == null) return null;
      } else {
        if (!c.skipValue(ftype)) return null;
      }
    }

    byte[] useMin = (minVal != null) ? minVal : oldMin;
    byte[] useMax = (maxVal != null) ? maxVal : oldMax;
    // Only use fast path when modern min_value/max_value present (or unsigned/numeric old min/max
    // for non-binary/non-fixed types where signedness is unambiguous); otherwise fall back cleanly!
    if (minVal == null && maxVal == null && (oldMin != null || oldMax != null)) {
      PrimitiveType.PrimitiveTypeName ptn = primType.getPrimitiveTypeName();
      if (ptn == PrimitiveType.PrimitiveTypeName.BINARY ||
          ptn == PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY ||
          ptn == PrimitiveType.PrimitiveTypeName.INT96) {
        return null;
      }
    }
    return Statistics.getBuilderForReading(primType)
        .withMin(useMin)
        .withMax(useMax)
        .withNumNulls(nullCount)
        .build();
  }

  /**
   * Learns schema/kv/createdBy byte-slices from a ParquetMetadata parsed by ParquetMetadataConverter
   * so all subsequent files of the same table take the zero-String-allocation fast path!
   */
  public static void learnFromFallback(byte[] buf, int off, int len, ParquetMetadata footer) {
    if (footer == null) return;
    FileMetaData fmd = footer.getFileMetaData();
    if (fmd == null) return;
    MessageType schema = fmd.getSchema();
    if (schema == null) return;

    // Only cache flat schemas (no repeated/nested groups -> leaf columns match block columns 1:1)
    List<String[]> rawPaths = schema.getPaths();
    int n = rawPaths.size();
    ColumnPath[] colPaths = new ColumnPath[n];
    PrimitiveType[] primTypes = new PrimitiveType[n];
    for (int i = 0; i < n; i++) {
      String[] sp = rawPaths.get(i);
      if (sp.length != 1) {
        return; // nested schema -> let ParquetMetadataConverter handle
      }
      colPaths[i] = ColumnPath.get(sp);
      primTypes[i] = schema.getType(sp).asPrimitiveType();
    }

    Cursor c = new Cursor(buf, off, len);
    int lastFid = 0;
    while (c.p < c.lim) {
      int hdr = c.b[c.p++] & 0xFF;
      if (hdr == CT_STOP) break;
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid = (delta == 0) ? c.readZigZag32() : (lastFid + delta);
      lastFid = fid;

      if (fid == 2 && ftype == CT_LIST) {
        int sStart = c.p;
        if (!c.skipValue(CT_LIST)) return;
        int sEnd = c.p;
        if (SCHEMA_CACHE.size() < MAX_CACHE) {
          long h = fnv64(buf, sStart, sEnd);
          SCHEMA_CACHE.putIfAbsent(h, new SchemaEntry(
              Arrays.copyOfRange(buf, sStart, sEnd), schema, colPaths, primTypes));
        }
      } else if (fid == 5 && ftype == CT_LIST) {
        int kStart = c.p;
        if (!c.skipValue(CT_LIST)) return;
        int kEnd = c.p;
        if (KV_CACHE.size() < MAX_CACHE) {
          long h = fnv64(buf, kStart, kEnd);
          KV_CACHE.putIfAbsent(h, new KvEntry(
              Arrays.copyOfRange(buf, kStart, kEnd), fmd.getKeyValueMetaData()));
        }
      } else if (fid == 6 && ftype == CT_BINARY) {
        int cbLen = c.readVarint32();
        if (cbLen < 0 || c.p + cbLen > c.lim) return;
        int cbStart = c.p;
        int cbEnd = cbStart + cbLen;
        c.p = cbEnd;
        if (CREATED_BY_CACHE.size() < MAX_CACHE) {
          long h = fnv64(buf, cbStart, cbEnd);
          CREATED_BY_CACHE.putIfAbsent(h, new CreatedByEntry(
              Arrays.copyOfRange(buf, cbStart, cbEnd), fmd.getCreatedBy()));
        }
      } else {
        if (!c.skipValue(ftype)) return;
      }
    }
  }
}
