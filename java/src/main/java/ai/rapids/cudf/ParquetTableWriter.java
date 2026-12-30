/*
 * SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

package ai.rapids.cudf;

import java.io.File;

import static ai.rapids.cudf.References.reachabilityFence;

/** A chunked Parquet writer that can return its footer metadata when closed. */
public final class ParquetTableWriter extends TableWriter {
  static {
    NativeDepsLoader.loadNativeDeps();
  }

  private final HostBufferConsumer consumer;
  private final PqConsumer probe;
  private boolean writeFailed;
  private final HostMemoryAllocator hostMemoryAllocator;

  ParquetTableWriter(ParquetWriterOptions options, File outputFile) {
    super(writeParquetFileBegin(options.getFlatColumnNames(),
        options.getTopLevelChildren(),
        options.getFlatNumChildren(),
        options.getFlatIsNullable(),
        options.getMetadataKeys(),
        options.getMetadataValues(),
        options.getCompressionType().nativeId,
        options.getRowGroupSizeRows(),
        options.getRowGroupSizeBytes(),
        options.getMaxDictionarySize(),
        options.getDictionaryPolicy().nativeId,
        options.getStatisticsFrequency().nativeId,
        options.getStatisticsTruncateLength(),
        options.getFlatIsTimeTypeInt96(),
        options.getFlatPrecision(),
        options.getFlatIsMap(),
        options.getFlatIsBinary(),
        options.getFlatHasParquetFieldId(),
        options.getFlatParquetFieldId(),
        outputFile.getAbsolutePath()));
    this.consumer = null;
    this.probe = null;
    this.hostMemoryAllocator = DefaultHostMemoryAllocator.get();
  }

  ParquetTableWriter(ParquetWriterOptions options, HostBufferConsumer consumer,
      HostMemoryAllocator hostMemoryAllocator) {
    super(0);
    this.probe = PqDiag.ON && consumer != null ? new PqConsumer(consumer) : null;
    this.consumer = probe == null ? consumer : probe;
    this.hostMemoryAllocator = hostMemoryAllocator;
    try {
      this.writerHandle = writeParquetBufferBegin(options.getFlatColumnNames(),
          options.getTopLevelChildren(),
          options.getFlatNumChildren(),
          options.getFlatIsNullable(),
          options.getMetadataKeys(),
          options.getMetadataValues(),
          options.getCompressionType().nativeId,
          options.getRowGroupSizeRows(),
          options.getRowGroupSizeBytes(),
          options.getMaxDictionarySize(),
          options.getDictionaryPolicy().nativeId,
          options.getStatisticsFrequency().nativeId,
          options.getStatisticsTruncateLength(),
          options.getFlatIsTimeTypeInt96(),
          options.getFlatPrecision(),
          options.getFlatIsMap(),
          options.getFlatIsBinary(),
          options.getFlatHasParquetFieldId(),
          options.getFlatParquetFieldId(),
          this.consumer, probe == null ? hostMemoryAllocator : probe.track(hostMemoryAllocator));
    } catch (RuntimeException | Error failure) {
      if (probe != null) {
        probe.clearLive();
        System.err.println("PQA NATIVE_FAILURE dir=OUTPUT id=" + probe.id + " phase=begin");
        PqDiag.end(probe.id, false);
      }
      throw failure;
    }
  }

  @Override
  public void write(Table table) {
    try {
      write(table.getNativeView(), table.getDeviceMemorySize());
    } finally {
      reachabilityFence(table);
    }
  }

  // Used by Table.writeColumnViewsToParquet, which only has a native table-view handle.
  void write(long tableHandle, long tableMemSize) {
    if (writerHandle == 0) {
      throw new IllegalStateException("Writer was already closed");
    }
    if (probe == null) {
      writeParquetChunk(writerHandle, tableHandle, tableMemSize);
      return;
    }
    long previous = PqDiag.enter(probe.id);
    try {
      writeParquetChunk(writerHandle, tableHandle, tableMemSize);
      probe.afterWrite();
    } catch (RuntimeException | Error failure) {
      writeFailed = true;
      probe.clearLive();
      System.err.println("PQA NATIVE_FAILURE dir=OUTPUT id=" + probe.id + " phase=write");
      throw failure;
    } finally {
      PqDiag.leave(previous);
    }
  }

  @Override
  public void close() throws CudfException {
    if (writerHandle != 0) {
      finish(false);
    }
  }

  /**
   * Finish writing and return the Parquet footer metadata.
   *
   * <p>The returned buffer is a metadata-only Parquet file containing the leading {@code PAR1}
   * magic, the serialized file metadata, the footer length, and the trailing {@code PAR1}
   * magic. The caller must close the returned buffer.
   *
   * <p>This is a complete metadata-only Parquet file rather than raw footer bytes. Callers can
   * pass it to a Parquet reader to obtain row-group metadata, offsets, and column metrics without
   * rereading the output file. libcudf creates the buffer from the writer's in-memory metadata
   * during successful finalization; the downstream Parquet reader is responsible for validating
   * the serialized metadata it consumes.
   *
   * @return an owned host buffer containing the Parquet footer metadata
   * @throws CudfException if finalizing the Parquet writer fails
   * @throws IllegalStateException if the writer was already closed
   */
  public HostMemoryBuffer closeAndGetFooter() throws CudfException {
    if (writerHandle == 0) {
      throw new IllegalStateException("Writer was already closed");
    }
    return finish(true);
  }

  private HostMemoryBuffer finish(boolean returnFooter) {
    if (probe == null) {
      return finishWriter(returnFooter);
    }
    boolean success = false;
    try {
      HostMemoryBuffer result = finishWriter(returnFooter);
      success = !writeFailed;
      if (success) probe.logEnd();
      return result;
    } catch (RuntimeException | Error failure) {
      System.err.println("PQA NATIVE_FAILURE dir=OUTPUT id=" + probe.id + " phase=finish");
      throw failure;
    } finally {
      probe.clearLive();
      PqDiag.end(probe.id, success);
    }
  }

  private HostMemoryBuffer finishWriter(boolean returnFooter) {
    long handle = writerHandle;
    writerHandle = 0;
    HostMemoryBuffer footer = null;
    try {
      long previous = probe == null ? 0L : PqDiag.enter(probe.id);
      try {
        if (returnFooter) {
          footer = writeParquetEndAndGetFooter(handle, hostMemoryAllocator);
        } else {
          writeParquetEnd(handle);
        }
      } finally {
        if (probe != null) {
          PqDiag.leave(previous);
        }
      }
    } catch (RuntimeException | Error e) {
      if (consumer != null) {
        try {
          consumer.done();
        } catch (RuntimeException | Error doneError) {
          e.addSuppressed(doneError);
        }
      }
      throw e;
    }

    try {
      if (consumer != null) {
        consumer.done();
      }
    } catch (RuntimeException | Error e) {
      CleanupHelpers.closeAndSuppress(footer, e);
      throw e;
    }
    return footer;
  }

  private static native long writeParquetFileBegin(String[] columnNames,
                                                    int numChildren,
                                                    int[] flatNumChildren,
                                                    boolean[] nullable,
                                                    String[] metadataKeys,
                                                    String[] metadataValues,
                                                    int compression,
                                                    int rowGroupSizeRows,
                                                    long rowGroupSizeBytes,
                                                    long maxDictionarySize,
                                                    int dictionaryPolicy,
                                                    int statsFreq,
                                                    int statisticsTruncateLength,
                                                    boolean[] isInt96,
                                                    int[] precisions,
                                                    boolean[] isMapValues,
                                                    boolean[] isBinaryValues,
                                                    boolean[] hasParquetFieldIds,
                                                    int[] parquetFieldIds,
                                                    String filename) throws CudfException;

  private static native long writeParquetBufferBegin(String[] columnNames,
                                                      int numChildren,
                                                      int[] flatNumChildren,
                                                      boolean[] nullable,
                                                      String[] metadataKeys,
                                                      String[] metadataValues,
                                                      int compression,
                                                      int rowGroupSizeRows,
                                                      long rowGroupSizeBytes,
                                                      long maxDictionarySize,
                                                      int dictionaryPolicy,
                                                      int statsFreq,
                                                      int statisticsTruncateLength,
                                                      boolean[] isInt96,
                                                      int[] precisions,
                                                      boolean[] isMapValues,
                                                      boolean[] isBinaryValues,
                                                      boolean[] hasParquetFieldIds,
                                                      int[] parquetFieldIds,
                                                      HostBufferConsumer consumer,
                                                      HostMemoryAllocator hostMemoryAllocator)
      throws CudfException;

  private static native void writeParquetChunk(long handle, long table, long tableMemSize);

  private static native void writeParquetEnd(long handle);

  private static native HostMemoryBuffer writeParquetEndAndGetFooter(long handle,
      HostMemoryAllocator hostMemoryAllocator);
}
