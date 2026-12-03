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
import com.nvidia.spark.rapids.jni.fileio.RapidsOutputFile;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkContext;
import org.apache.spark.TaskContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.rapids.GpuBroadcastHadoopConfCache;
import org.apache.spark.util.SerializableConfiguration;

import java.io.IOException;
import java.util.Objects;

/**
 * Implementation {@code RapidsFileIO} using the hadoop file system.
 * <br/>
 */
public class HadoopFileIO implements RapidsFileIO {
    private final Broadcast<SerializableConfiguration> broadcastedConf;
    private final SerializableConfiguration fallbackConf;

    public HadoopFileIO(Configuration hadoopConf) {
        Objects.requireNonNull(hadoopConf, "hadoopConf can't be null");
        scala.Option<SparkContext> scOpt = TaskContext.get() == null
            ? org.apache.spark.SparkContext$.MODULE$.getActive()
            : scala.Option.empty();
        if (scOpt.isDefined()) {
            this.broadcastedConf = GpuBroadcastHadoopConfCache.getOrCreate(scOpt.get(), hadoopConf);
            this.fallbackConf = null;
        } else {
            this.broadcastedConf = null;
            this.fallbackConf = new SerializableConfiguration(hadoopConf);
        }
    }

    private Configuration resolvedConf() {
        return broadcastedConf != null ? broadcastedConf.value().value() : fallbackConf.value();
    }

    @Override
    public RapidsInputFile newInputFile(String path) throws IOException {
        return this.newInputFile(new Path(path));
    }

    @Override
    public RapidsInputFile newInputFile(Path path) throws IOException {
        String scheme = path.toUri().getScheme();
        Configuration conf = resolvedConf();
        if (scheme != null && scheme.startsWith("s3") && RapidsInputFiles.isS3PerfEnabled()) {
            return S3InputFile.create(path, conf);
        }
        if (scheme != null && (scheme.equals("gs") || scheme.equals("gcs")) &&
                RapidsInputFiles.isGCSPerfEnabled()) {
            return GCSInputFile.create(path, conf);
        }
        return HadoopInputFile.create(path, conf);
    }

    @Override
    public HadoopOutputFile newOutputFile(String path) throws IOException {
        Objects.requireNonNull(path, "path can't be null");
        return HadoopOutputFile.create(new Path(path), resolvedConf());
    }
}
