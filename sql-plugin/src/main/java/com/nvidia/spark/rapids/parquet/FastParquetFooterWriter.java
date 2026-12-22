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
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Direct zero-DTO Thrift TCompactProtocol writer for synthetic merged ParquetMetadata footers
 * consumed by cuDF read_parquet. Caches serialized schema bytes per MessageType and writes
 * RowGroup / ColumnChunk / ColumnMetaData varints directly into a ThreadLocal byte[] buffer
 * (eliminating ParquetMetadataConverter.toParquetMetadata + InterningProtocol.writeI64).
 */
@SuppressWarnings("deprecation")
public final class FastParquetFooterWriter {

  private static final int CT_STOP = 0;
  private static final int CT_I16 = 4;
  private static final int CT_I32 = 5;
  private static final int CT_I64 = 6;
  private static final int CT_BINARY = 8;
  private static final int CT_LIST = 9;
  private static final int CT_STRUCT = 12;

  private static final int MAX_SCHEMA_CACHE = 256;
  private static final ConcurrentHashMap<MessageType, byte[]> SCHEMA_BYTES_CACHE =
      new ConcurrentHashMap<>(64);
  private static final ThreadLocal<IdentityHashMap<ColumnPath, byte[]>> TL_PATH_CACHE =
      ThreadLocal.withInitial(() -> new IdentityHashMap<>(128));

  private static final ThreadLocal<Buf> TL_BUF = ThreadLocal.withInitial(Buf::new);
  private static final ThreadLocal<ParquetMetadataConverter> TL_CONV =
      ThreadLocal.withInitial(ParquetMetadataConverter::new);

  private static final class Buf {
    byte[] b = new byte[65536];
    int p = 0;

    void reset() {
      p = 0;
    }

    void ensure(int extra) {
      int need = p + extra;
      if (need > b.length) {
        int newCap = Math.max(need, b.length * 2);
        b = Arrays.copyOf(b, newCap);
      }
    }

    void writeByte(int v) {
      ensure(1);
      b[p++] = (byte) v;
    }

    void writeBytes(byte[] src, int off, int len) {
      ensure(len);
      System.arraycopy(src, off, b, p, len);
      p += len;
    }

    void writeVarint32(int n) {
      ensure(5);
      while ((n & ~0x7F) != 0) {
        b[p++] = (byte) ((n & 0x7F) | 0x80);
        n >>>= 7;
      }
      b[p++] = (byte) n;
    }

    void writeVarint64(long n) {
      ensure(10);
      while ((n & ~0x7FL) != 0L) {
        b[p++] = (byte) (((int) n & 0x7F) | 0x80);
        n >>>= 7;
      }
      b[p++] = (byte) n;
    }

    void writeZigZag32(int n) {
      writeVarint32((n << 1) ^ (n >> 31));
    }

    void writeZigZag64(long n) {
      writeVarint64((n << 1) ^ (n >> 63));
    }

    void writeFieldHeader(int delta, int type) {
      writeByte((delta << 4) | type);
    }

    void writeListHeader(int elemType, int size) {
      if (size < 15) {
        writeByte((size << 4) | elemType);
      } else {
        writeByte(0xF0 | elemType);
        writeVarint32(size);
      }
    }

    void writeString(String s) {
      byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
      writeVarint32(utf8.length);
      writeBytes(utf8, 0, utf8.length);
    }
  }

  private static int primitiveTypeToThrift(PrimitiveType.PrimitiveTypeName ptn) {
    switch (ptn) {
      case BOOLEAN: return 0;
      case INT32: return 1;
      case INT64: return 2;
      case INT96: return 3;
      case FLOAT: return 4;
      case DOUBLE: return 5;
      case BINARY: return 6;
      case FIXED_LEN_BYTE_ARRAY: return 7;
      default: return -1;
    }
  }

  private static int codecToThrift(CompressionCodecName c) {
    switch (c) {
      case UNCOMPRESSED: return 0;
      case SNAPPY: return 1;
      case GZIP: return 2;
      case LZO: return 3;
      case BROTLI: return 4;
      case LZ4: return 5;
      case ZSTD: return 6;
      case LZ4_RAW: return 7;
      default: return -1;
    }
  }

  private static int encodingToThrift(Encoding e) {
    switch (e) {
      case PLAIN: return 0;
      case PLAIN_DICTIONARY: return 2;
      case RLE: return 3;
      case BIT_PACKED: return 4;
      case DELTA_BINARY_PACKED: return 5;
      case DELTA_LENGTH_BYTE_ARRAY: return 6;
      case DELTA_BYTE_ARRAY: return 7;
      case RLE_DICTIONARY: return 8;
      case BYTE_STREAM_SPLIT: return 9;
      default: return -1;
    }
  }

  /** Serializes a ColumnPath as a TCompactProtocol list<string> and caches it. */
  private static byte[] getPathListBytes(ColumnPath path) {
    IdentityHashMap<ColumnPath, byte[]> cache = TL_PATH_CACHE.get();
    byte[] cached = cache.get(path);
    if (cached != null) {
      return cached;
    }
    String[] parts = path.toArray();
    Buf tmp = new Buf();
    tmp.writeListHeader(CT_BINARY, parts.length);
    for (String part : parts) {
      tmp.writeString(part);
    }
    byte[] out = Arrays.copyOf(tmp.b, tmp.p);
    if (cache.size() < 4096) {
      cache.put(path, out);
    }
    return out;
  }

  /**
   * Serializes ONLY field 2 (schema: list<SchemaElement>) for a MessageType using
   * ParquetMetadataConverter once, then extracts and caches the exact TCompactProtocol list slice!
   */
  private static byte[] getSchemaListBytes(MessageType schema) throws IOException {
    byte[] cached = SCHEMA_BYTES_CACHE.get(schema);
    if (cached != null) {
      return cached;
    }
    org.apache.parquet.hadoop.metadata.FileMetaData dummyFmd =
        new org.apache.parquet.hadoop.metadata.FileMetaData(
            schema, Collections.emptyMap(), null);
    ParquetMetadata dummyPm = new ParquetMetadata(dummyFmd, Collections.emptyList());
    FileMetaData thriftFmd = TL_CONV.get().toParquetMetadata(1, dummyPm);
    ByteArrayOutputStream baos = new ByteArrayOutputStream(1024);
    Util.writeFileMetaData(thriftFmd, baos);
    byte[] raw = baos.toByteArray();

    // Extract the exact TCompactProtocol byte range of field 2 (list<SchemaElement>)
    int[] range = extractField2ListRange(raw);
    if (range == null) {
      return null;
    }
    byte[] slice = Arrays.copyOfRange(raw, range[0], range[1]);
    if (SCHEMA_BYTES_CACHE.size() < MAX_SCHEMA_CACHE) {
      SCHEMA_BYTES_CACHE.putIfAbsent(schema, slice);
    }
    return slice;
  }

  private static int[] extractField2ListRange(byte[] b) {
    int p = 0;
    int lim = b.length;
    int lastFid = 0;
    while (p < lim) {
      int hdr = b[p++] & 0xFF;
      if (hdr == CT_STOP) break;
      int delta = (hdr >>> 4) & 0x0F;
      int ftype = hdr & 0x0F;
      int fid;
      if (delta == 0) {
        int[] r = readVar32(b, p, lim);
        p = r[1];
        fid = (r[0] >>> 1) ^ -(r[0] & 1);
      } else {
        fid = lastFid + delta;
      }
      lastFid = fid;
      int start = p;
      p = skipVal(b, p, lim, ftype);
      if (p < 0) return null;
      if (fid == 2 && ftype == CT_LIST) {
        return new int[]{start, p};
      }
    }
    return null;
  }

  private static int[] readVar32(byte[] b, int p, int lim) {
    int res = 0, shift = 0;
    while (p < lim) {
      int x = b[p++] & 0xFF;
      res |= (x & 0x7F) << shift;
      if ((x & 0x80) == 0) return new int[]{res, p};
      shift += 7;
    }
    return new int[]{-1, -1};
  }

  private static int skipVal(byte[] b, int p, int lim, int type) {
    switch (type) {
      case 1:
      case 2:
        return p;
      case 3:
        return (p + 1 <= lim) ? p + 1 : -1;
      case 4:
      case 5:
        return readVar32(b, p, lim)[1];
      case 6:
        while (p < lim) {
          if ((b[p++] & 0x80) == 0) return p;
        }
        return -1;
      case 7:
        return (p + 8 <= lim) ? p + 8 : -1;
      case 8: {
        int[] r = readVar32(b, p, lim);
        if (r[1] < 0 || r[1] + r[0] > lim) return -1;
        return r[1] + r[0];
      }
      case 9:
      case 10: {
        if (p >= lim) return -1;
        int hdr = b[p++] & 0xFF;
        int sz = (hdr >>> 4) & 0x0F;
        int et = hdr & 0x0F;
        if (sz == 15) {
          int[] r = readVar32(b, p, lim);
          sz = r[0];
          p = r[1];
          if (p < 0) return -1;
        }
        for (int i = 0; i < sz; i++) {
          p = skipVal(b, p, lim, et);
          if (p < 0) return -1;
        }
        return p;
      }
      case 11: {
        int[] r = readVar32(b, p, lim);
        int sz = r[0];
        p = r[1];
        if (p < 0) return -1;
        if (sz == 0) return p;
        if (p >= lim) return -1;
        int kv = b[p++] & 0xFF;
        int kt = (kv >>> 4) & 0x0F;
        int vt = kv & 0x0F;
        for (int i = 0; i < sz; i++) {
          p = skipVal(b, p, lim, kt);
          if (p < 0) return -1;
          p = skipVal(b, p, lim, vt);
          if (p < 0) return -1;
        }
        return p;
      }
      case 12: {
        while (p < lim) {
          int hdr = b[p++] & 0xFF;
          if (hdr == CT_STOP) return p;
          int delta = (hdr >>> 4) & 0x0F;
          int ft = hdr & 0x0F;
          if (delta == 0) {
            p = readVar32(b, p, lim)[1];
            if (p < 0) return -1;
          }
          p = skipVal(b, p, lim, ft);
          if (p < 0) return -1;
        }
        return -1;
      }
      default:
        return -1;
    }
  }

  /**
   * Attempts direct zero-DTO TCompactProtocol serialization of ParquetMetadata into out.
   * Returns true if written, or false to fall back to ParquetMetadataConverter.toParquetMetadata.
   */
  public static boolean tryWrite(ParquetMetadata meta, OutputStream out) throws IOException {
    org.apache.parquet.hadoop.metadata.FileMetaData fmd = meta.getFileMetaData();
    MessageType schema = fmd.getSchema();
    byte[] schemaSlice = getSchemaListBytes(schema);
    if (schemaSlice == null) {
      return false;
    }

    List<BlockMetaData> blocks = meta.getBlocks();
    long totalRows = 0L;
    for (int i = 0, n = blocks.size(); i < n; i++) {
      totalRows += blocks.get(i).getRowCount();
    }

    Buf buf = TL_BUF.get();
    buf.reset();

    // Field 1: version (i32) = 1
    buf.writeFieldHeader(1, CT_I32);
    buf.writeZigZag32(1);

    // Field 2: schema (list<SchemaElement>) — cached byte slice!
    buf.writeFieldHeader(1, CT_LIST);
    buf.writeBytes(schemaSlice, 0, schemaSlice.length);

    // Field 3: num_rows (i64)
    buf.writeFieldHeader(1, CT_I64);
    buf.writeZigZag64(totalRows);

    // Field 4: row_groups (list<RowGroup>)
    buf.writeFieldHeader(1, CT_LIST);
    buf.writeListHeader(CT_STRUCT, blocks.size());

    for (int bIdx = 0, nb = blocks.size(); bIdx < nb; bIdx++) {
      BlockMetaData blk = blocks.get(bIdx);
      List<ColumnChunkMetaData> cols = blk.getColumns();
      int nc = cols.size();

      // RowGroup field 1: columns (list<ColumnChunk>)
      buf.writeFieldHeader(1, CT_LIST);
      buf.writeListHeader(CT_STRUCT, nc);

      long rgFileOffset = -1L;
      long rgCompSize = 0L;
      for (int cIdx = 0; cIdx < nc; cIdx++) {
        ColumnChunkMetaData col = cols.get(cIdx);
        int tType = primitiveTypeToThrift(col.getPrimitiveType().getPrimitiveTypeName());
        int tCodec = codecToThrift(col.getCodec());
        if (tType < 0 || tCodec < 0) {
          return false;
        }
        long startingPos = col.getStartingPos();
        if (cIdx == 0) {
          rgFileOffset = startingPos;
        }
        long compSize = col.getTotalSize();
        rgCompSize += compSize;

        // ColumnChunk field 2: file_offset (i64) = startingPos
        buf.writeFieldHeader(2, CT_I64);
        buf.writeZigZag64(startingPos);

        // ColumnChunk field 3: meta_data (struct ColumnMetaData)
        buf.writeFieldHeader(1, CT_STRUCT);

        // ColumnMetaData field 1: type (i32)
        buf.writeFieldHeader(1, CT_I32);
        buf.writeZigZag32(tType);

        // ColumnMetaData field 2: encodings (list<i32>)
        Set<Encoding> encs = col.getEncodings();
        buf.writeFieldHeader(1, CT_LIST);
        buf.writeListHeader(CT_I32, encs.size());
        for (Encoding e : encs) {
          int te = encodingToThrift(e);
          if (te < 0) return false;
          buf.writeZigZag32(te);
        }

        // ColumnMetaData field 3: path_in_schema (list<string>) — cached bytes!
        byte[] pathBytes = getPathListBytes(col.getPath());
        buf.writeFieldHeader(1, CT_LIST);
        buf.writeBytes(pathBytes, 0, pathBytes.length);

        // ColumnMetaData field 4: codec (i32)
        buf.writeFieldHeader(1, CT_I32);
        buf.writeZigZag32(tCodec);

        // ColumnMetaData field 5: num_values (i64)
        buf.writeFieldHeader(1, CT_I64);
        buf.writeZigZag64(col.getValueCount());

        // ColumnMetaData field 6: total_uncompressed_size (i64)
        buf.writeFieldHeader(1, CT_I64);
        buf.writeZigZag64(col.getTotalUncompressedSize());

        // ColumnMetaData field 7: total_compressed_size (i64)
        buf.writeFieldHeader(1, CT_I64);
        buf.writeZigZag64(compSize);

        // ColumnMetaData field 9: data_page_offset (i64) (delta = 9 - 7 = 2)
        buf.writeFieldHeader(2, CT_I64);
        buf.writeZigZag64(col.getFirstDataPageOffset());

        // ColumnMetaData field 11: dictionary_page_offset (i64) if > 0 (delta = 11 - 9 = 2)
        long dictOff = col.getDictionaryPageOffset();
        if (dictOff > 0L) {
          buf.writeFieldHeader(2, CT_I64);
          buf.writeZigZag64(dictOff);
        }

        // End of ColumnMetaData struct
        buf.writeByte(CT_STOP);
        // End of ColumnChunk struct
        buf.writeByte(CT_STOP);
      }

      // RowGroup field 2: total_byte_size (i64)
      buf.writeFieldHeader(1, CT_I64);
      buf.writeZigZag64(blk.getTotalByteSize());

      // RowGroup field 3: num_rows (i64)
      buf.writeFieldHeader(1, CT_I64);
      buf.writeZigZag64(blk.getRowCount());

      int lastRgFid = 3;
      if (rgFileOffset >= 0L) {
        // RowGroup field 5: file_offset (i64)
        buf.writeFieldHeader(5 - lastRgFid, CT_I64);
        buf.writeZigZag64(rgFileOffset);
        lastRgFid = 5;
      }
      // RowGroup field 6: total_compressed_size (i64)
      buf.writeFieldHeader(6 - lastRgFid, CT_I64);
      buf.writeZigZag64(rgCompSize);
      lastRgFid = 6;
      if (blk.getOrdinal() >= 0) {
        // RowGroup field 7: ordinal (i16)
        buf.writeFieldHeader(7 - lastRgFid, CT_I16);
        buf.writeZigZag32(blk.getOrdinal());
      }
      // End of RowGroup struct
      buf.writeByte(CT_STOP);
    }

    int lastTopFid = 4;
    Map<String, String> kv = fmd.getKeyValueMetaData();
    if (kv != null && !kv.isEmpty()) {
      // Field 5: key_value_metadata (list<KeyValue>)
      buf.writeFieldHeader(5 - lastTopFid, CT_LIST);
      buf.writeListHeader(CT_STRUCT, kv.size());
      for (Map.Entry<String, String> e : kv.entrySet()) {
        // KeyValue field 1: key (string)
        buf.writeFieldHeader(1, CT_BINARY);
        buf.writeString(e.getKey());
        if (e.getValue() != null) {
          // KeyValue field 2: value (string)
          buf.writeFieldHeader(1, CT_BINARY);
          buf.writeString(e.getValue());
        }
        buf.writeByte(CT_STOP);
      }
      lastTopFid = 5;
    }

    String createdBy = fmd.getCreatedBy();
    if (createdBy != null) {
      // Field 6: created_by (string)
      buf.writeFieldHeader(6 - lastTopFid, CT_BINARY);
      buf.writeString(createdBy);
    }

    // End of FileMetaData struct
    buf.writeByte(CT_STOP);

    // Single bulk write into HostMemoryOutputStream!
    out.write(buf.b, 0, buf.p);
    return true;
  }
}
