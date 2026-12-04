/*
 * Copyright (c) 2025-2026, NVIDIA CORPORATION.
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

package com.nvidia.spark.rapids.fileio.hadoop;

import com.nvidia.spark.rapids.fileio.RapidsInputFiles;
import com.nvidia.spark.rapids.jni.fileio.RapidsFileIO;
import com.nvidia.spark.rapids.jni.fileio.RapidsInputFile;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.rapids.GpuBroadcastHadoopConfCache;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.util.SerializableConfiguration;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public class HadoopFileIO implements RapidsFileIO {
  private static final String PARQUET_READ_ALLOCATION_SIZE = "parquet.read.allocation.size";
  private final Broadcast<SerializableConfiguration> broadcastedConf;
  private final SerializableConfiguration fallbackConf;
  private transient volatile ConcurrentHashMap<String, FileSystem> fsCache;
  private transient volatile FileSystem cachedLocalFs;
  private transient volatile int cachedCopyBufferSize;

  public HadoopFileIO(Configuration hadoopConf) {
    Objects.requireNonNull(hadoopConf, "hadoopConf can't be null");
    scala.Option<org.apache.spark.SparkContext> scOpt = org.apache.spark.TaskContext.get() == null
        ? org.apache.spark.SparkContext$.MODULE$.getActive()
        : scala.Option.empty();
    Broadcast<SerializableConfiguration> bc =
        scOpt.isDefined() ? GpuBroadcastHadoopConfCache.getOrCreate(scOpt.get(), hadoopConf) : null;
    this.broadcastedConf = bc;
    this.fallbackConf = bc == null ? new SerializableConfiguration(hadoopConf) : null;
  }

  private Configuration resolvedConf() {
    return broadcastedConf != null ? broadcastedConf.value().value() : fallbackConf.value();
  }

  private FileSystem getCachedFileSystem(Path path) throws IOException {
    URI uri = path.toUri();
    String scheme = uri.getScheme();
    String auth = uri.getAuthority();
    if (("file".equals(scheme) || scheme == null) && auth == null) {
      FileSystem lfs = cachedLocalFs;
      if (lfs == null) {
        lfs = path.getFileSystem(resolvedConf());
        cachedLocalFs = lfs;
      }
      return lfs;
    }
    ConcurrentHashMap<String, FileSystem> cache = fsCache;
    if (cache == null) {
      cache = new ConcurrentHashMap<>(4);
      fsCache = cache;
    }
    String key = (scheme != null ? scheme : "") + "://" + (auth != null ? auth : "");
    FileSystem fs = cache.get(key);
    if (fs == null) {
      fs = path.getFileSystem(resolvedConf());
      cache.putIfAbsent(key, fs);
    }
    return fs;
  }

  private int getCopyBufferSize() {
    int sz = cachedCopyBufferSize;
    if (sz <= 0) {
      sz = resolvedConf().getInt(PARQUET_READ_ALLOCATION_SIZE,
          RapidsInputFile.DEFAULT_READ_VECTORED_COPY_BUFFER_SIZE);
      cachedCopyBufferSize = sz;
    }
    return sz;
  }

  @Override
  public RapidsInputFile newInputFile(String path) throws IOException {
    return this.newInputFile(new Path(path));
  }

  @Override
  public RapidsInputFile newInputFile(Path path) throws IOException {
    return newInputFile(path, -1L);
  }

  public RapidsInputFile newInputFile(Path path, long knownLength) throws IOException {
    String scheme = path.toUri().getScheme();
    if (scheme != null && scheme.startsWith("s3") && RapidsInputFiles.isS3PerfEnabled()) {
      return S3InputFile.create(path, resolvedConf());
    }
    if (scheme != null && (scheme.equals("gs") || scheme.equals("gcs")) &&
        RapidsInputFiles.isGCSPerfEnabled()) {
      return GCSInputFile.create(path, resolvedConf());
    }
    return HadoopInputFile.createWithFs(path, getCachedFileSystem(path),
        getCopyBufferSize(), knownLength);
  }

  @Override
  public HadoopOutputFile newOutputFile(String path) throws IOException {
    Objects.requireNonNull(path, "path can't be null");
    return HadoopOutputFile.create(new Path(path), resolvedConf());
  }
}
