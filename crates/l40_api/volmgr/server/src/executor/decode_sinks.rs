//! The writers a pulled stream decodes into: optional zstd, decryption, and the streamed-pull
//! admission.

use super::*;

pub(super) use pplx_space_zstd_stream::{CompletingWrite, MaybeZstdDecodingWriter};

pub(super) enum DecryptedFileSinkInner {
    Dense(std::fs::File),
    Classified(Box<SparseFileWriter>),
}

pub(super) struct DecryptedFileSink {
    pub(super) inner: DecryptedFileSinkInner,
    pub(super) writeback: StreamWriteback,
    pub(super) materialized_through: u64,
}

impl DecryptedFileSink {
    pub(super) fn new(
        file: std::fs::File,
        mode: MaterializationMode,
        block_bytes: usize,
        candidate_observer: Arc<std::sync::atomic::AtomicU64>,
        writeback_coordinator: Option<Arc<StreamWritebackCoordinator>>,
        timing: Option<Arc<StreamPullTiming>>,
        priority: JobPriority,
    ) -> std::io::Result<Self> {
        let inner = match mode {
            MaterializationMode::Disabled | MaterializationMode::Shadow => {
                DecryptedFileSinkInner::Dense(file)
            }
            MaterializationMode::Enabled => DecryptedFileSinkInner::Classified(Box::new(
                SparseFileWriter::with_observer(file, block_bytes, candidate_observer)?,
            )),
        };
        Ok(Self {
            inner,
            writeback: StreamWriteback::new(writeback_coordinator, timing, priority),
            materialized_through: 0,
        })
    }

    pub(super) fn expose_classified_debt_before_blocking(&mut self) -> std::io::Result<()> {
        let DecryptedFileSinkInner::Classified(writer) = &mut self.inner else {
            return Ok(());
        };
        writer.materialize_complete_blocks_if_buffered_at_least(1)?;
        self.materialized_through = writer.materialized_through();
        let materialization = writer.take_materialization();
        self.writeback.classify(writer.file(), materialization)
    }
}

impl CompletingWrite for DecryptedFileSink {
    fn complete(self) -> std::io::Result<()> {
        let Self {
            inner,
            mut writeback,
            materialized_through: _,
        } = self;
        let flush_started_at = Instant::now();
        let flush_cpu_started_at = current_thread_cpu_us();
        let result: std::io::Result<(std::fs::File, Option<SparseMaterialization>)> = match inner {
            DecryptedFileSinkInner::Dense(mut file) => {
                file.flush()?;
                Ok((file, None))
            }
            DecryptedFileSinkInner::Classified(writer) => {
                let (file, _, materialization) = writer.finish_with_stats_and_materialization()?;
                Ok((file, Some(materialization)))
            }
        };
        if let Some(timing) = &writeback.timing {
            StreamPullTiming::add_wall_and_thread_cpu(
                &timing.output_writer_us,
                &timing.output_writer_cpu_us,
                flush_started_at,
                flush_cpu_started_at,
            );
        }
        let (file, materialization) = result?;
        if let Some(materialization) = materialization {
            writeback.classify(&file, materialization)?;
        }
        writeback.flush_pending(&file)?;
        Ok(())
    }
}

impl Write for DecryptedFileSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if !self.writeback.try_reserve(buf.len())? {
            if matches!(&self.inner, DecryptedFileSinkInner::Classified(_)) {
                self.expose_classified_debt_before_blocking()?;
            }
            let file = match &self.inner {
                DecryptedFileSinkInner::Dense(file) => file,
                DecryptedFileSinkInner::Classified(writer) => writer.file(),
            };
            self.writeback.flush_pending(file)?;
            self.writeback.reserve(buf.len())?;
        }
        let write_started_at = Instant::now();
        let write_cpu_started_at = current_thread_cpu_us();
        let write_offset = self.materialized_through;
        let result = match &mut self.inner {
            DecryptedFileSinkInner::Dense(file) => file.write(buf).and_then(|written| {
                self.materialized_through =
                    self.materialized_through
                        .checked_add(written as u64)
                        .ok_or_else(|| std::io::Error::other("streamed output exceeds u64::MAX"))?;
                Ok((written, None))
            }),
            DecryptedFileSinkInner::Classified(writer) => writer.write(buf).and_then(|written| {
                writer.materialize_complete_blocks_if_buffered_at_least(
                    STREAM_WRITEBACK_WINDOW_BYTES,
                )?;
                self.materialized_through = writer.materialized_through();
                Ok((written, Some(writer.take_materialization())))
            }),
        };
        if let Some(timing) = &self.writeback.timing {
            StreamPullTiming::add_wall_and_thread_cpu(
                &timing.output_writer_us,
                &timing.output_writer_cpu_us,
                write_started_at,
                write_cpu_started_at,
            );
        }
        let (written, materialization) = match result {
            Ok(result) => result,
            Err(error) => {
                self.writeback.release_unwritten(buf.len());
                return Err(error);
            }
        };
        if let Some(timing) = &self.writeback.timing {
            StreamPullTiming::add(&timing.decoded_output_bytes, written as u64);
        }
        self.writeback.record_written(written);
        self.writeback
            .release_unwritten(buf.len().saturating_sub(written));
        let file = match &self.inner {
            DecryptedFileSinkInner::Dense(file) => file,
            DecryptedFileSinkInner::Classified(writer) => writer.file(),
        };
        if let Some(materialization) = materialization {
            self.writeback.classify(file, materialization)?;
        } else if written != 0 {
            self.writeback
                .classify_dense(file, write_offset, written as u64)?;
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let flush_started_at = Instant::now();
        let flush_cpu_started_at = current_thread_cpu_us();
        let result = match &mut self.inner {
            DecryptedFileSinkInner::Dense(file) => file.flush().map(|()| None),
            DecryptedFileSinkInner::Classified(writer) => {
                writer.flush()?;
                self.materialized_through = writer.materialized_through();
                Ok(Some(writer.take_materialization()))
            }
        };
        if let Some(timing) = &self.writeback.timing {
            StreamPullTiming::add_wall_and_thread_cpu(
                &timing.output_writer_us,
                &timing.output_writer_cpu_us,
                flush_started_at,
                flush_cpu_started_at,
            );
        }
        let materialization = result?;
        let file = match &self.inner {
            DecryptedFileSinkInner::Dense(file) => file,
            DecryptedFileSinkInner::Classified(writer) => writer.file(),
        };
        if let Some(materialization) = materialization {
            self.writeback.classify(file, materialization)?;
        }
        self.writeback.flush_pending(file)?;
        Ok(())
    }
}

pub(super) type StreamSinkSelector =
    Box<dyn FnOnce(std::fs::File, bool) -> std::io::Result<DecryptedFileSink> + Send>;

/// Adapts [`MaybeZstdDecodingWriter`] to the object store's
/// [`pplx_space_object_store::FinishingWrite`] so the ranged download's
/// sequential writer decodes inline (one pass: fetch, decode, write).
/// Sparse selection happens only after the zstd-magic decision so a
/// passthrough stream remains dense.
pub(super) struct StreamDecodeSink {
    pub(super) inner: MaybeZstdDecodingWriter<std::fs::File, DecryptedFileSink, StreamSinkSelector>,
    pub(super) timing: Arc<StreamPullTiming>,
}

impl StreamDecodeSink {
    pub(super) fn new(
        file: std::fs::File,
        mode_if_decompressed: MaterializationMode,
        block_bytes: usize,
        candidate_observer: Arc<std::sync::atomic::AtomicU64>,
        writeback_coordinator: Arc<StreamWritebackCoordinator>,
        timing: Arc<StreamPullTiming>,
        priority: JobPriority,
    ) -> Self {
        let timing_for_sink = Arc::clone(&timing);
        let select_sink: StreamSinkSelector = Box::new(move |file, decompressing| {
            let mode = if decompressing {
                mode_if_decompressed
            } else {
                MaterializationMode::Disabled
            };
            DecryptedFileSink::new(
                file,
                mode,
                block_bytes,
                candidate_observer,
                Some(writeback_coordinator),
                Some(timing_for_sink),
                priority,
            )
        });
        Self {
            inner: MaybeZstdDecodingWriter::with_sink_selector(file, true, select_sink),
            timing,
        }
    }
}

impl Write for StreamDecodeSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let write_started_at = Instant::now();
        let write_cpu_started_at = current_thread_cpu_us();
        let result = self.inner.write(buf);
        StreamPullTiming::add_wall_and_thread_cpu(
            &self.timing.decode_writer_us,
            &self.timing.decode_writer_cpu_us,
            write_started_at,
            write_cpu_started_at,
        );
        if let Ok(written) = &result {
            StreamPullTiming::add(&self.timing.compressed_input_bytes, *written as u64);
        }
        result
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let flush_started_at = Instant::now();
        let flush_cpu_started_at = current_thread_cpu_us();
        let result = self.inner.flush();
        StreamPullTiming::add_wall_and_thread_cpu(
            &self.timing.decode_writer_us,
            &self.timing.decode_writer_cpu_us,
            flush_started_at,
            flush_cpu_started_at,
        );
        result
    }
}

impl pplx_space_object_store::FinishingWrite for StreamDecodeSink {
    fn finish(self: Box<Self>) -> std::io::Result<bool> {
        let StreamDecodeSink { inner, timing } = *self;
        let finish_started_at = Instant::now();
        let finish_cpu_started_at = current_thread_cpu_us();
        let result = inner.finish();
        StreamPullTiming::add_wall_and_thread_cpu(
            &timing.decode_writer_us,
            &timing.decode_writer_cpu_us,
            finish_started_at,
            finish_cpu_started_at,
        );
        result
    }
}

/// Codec admission bridge for streaming-decode pulls: one permit spans the
/// whole overlapped download+decode. The streamed path only runs for
/// ranged-size objects, whose decode cannot be proven small before the
/// bytes arrive (the frame header is not on disk yet), so admission is
/// unconditional — the conservative direction, and exactly what keeps the
/// highly-compressible multi-GiB snapshot class bounded. The artifact-class
/// bypass in `decode_admission` does not apply here: a stream needs more
/// than one download chunk of wire bytes (8 MiB minimum, 32 MiB by default),
/// far above any legitimate `metadata` or `vmstate` object, so such an object
/// is already suspect and keeps its permit.
pub(super) struct StreamedPullAdmission<'a> {
    pub(super) executor: &'a TransferExecutor,
    pub(super) kind: &'a str,
    pub(super) artifact: &'static str,
    pub(super) mode: MaterializationMode,
    pub(super) priority: JobPriority,
}

#[async_trait::async_trait]
impl pplx_space_object_store::DecodeAdmission for StreamedPullAdmission<'_> {
    async fn admit(
        &self,
        _object_size: u64,
    ) -> Result<
        Option<pplx_space_object_store::DecodeGuard>,
        pplx_space_object_store::DecodeAdmissionError,
    > {
        let wait_started = Instant::now();
        // Typed so the failure crosses the object-store boundary as a source
        // error rather than a string.
        let permit = self
            .executor
            .codec
            .acquire(self.executor.codec_priority(self.priority))
            .await
            .map_err(pplx_space_object_store::DecodeAdmissionError::admission)?;
        emit_transfer_phase_duration(
            self.kind,
            self.artifact,
            TransferPhase::DecompressWait,
            self.mode,
            wait_started,
        );
        Ok(Some(Box::new(permit)))
    }
}
