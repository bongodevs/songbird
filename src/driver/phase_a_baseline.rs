use crate::{
    constants::{
        test_data::FILE_WEBM_TARGET, MONO_FRAME_SIZE, SAMPLE_RATE, SAMPLE_RATE_RAW,
        STEREO_FRAME_SIZE, VOICE_PACKET_MAX,
    },
    driver::{
        opus::{
            packet, Application, Bitrate, Channels, Decoder as OpusDecoder, Encoder as OpusEncoder,
        },
        scheduler::{
            Config as SchedulerConfig, Mode as SchedulerMode, ParkedMixer, StatBlock, TaskId,
            Worker, WorkerId,
        },
        tasks::mixer::Mixer,
        test_config::{OutputMode, TickMessage},
    },
    input::{
        codecs::{get_codec_registry, OpusDecoder as SymphOpusDecoder},
        AsyncAdapterStream, AsyncReadOnlySource, AudioStream, AudioStreamError, Compose, File,
        Input,
    },
    tracks::Track,
    Config as DriverConfig,
};
use async_trait::async_trait;
use std::{
    future::Future,
    hint::black_box,
    io::Result as IoResult,
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};
use symphonia_core::{
    audio::{AudioBufferRef, Signal},
    codecs::{CodecParameters, Decoder as SymphDecoder, DecoderOptions, CODEC_TYPE_OPUS},
    formats::Packet,
    io::MediaSource,
};
use tokio::{
    io::{AsyncRead, ReadBuf},
    runtime::Handle,
    time::Instant as TokInstant,
};

struct StallingReader {
    data: Vec<u8>,
    pos: usize,
    stall_at: usize,
    stall_duration: Duration,
    sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    stalled_once: bool,
}

impl AsyncRead for StallingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        if !self.stalled_once && self.pos >= self.stall_at {
            if self.sleep.is_none() {
                self.sleep = Some(Box::pin(tokio::time::sleep(self.stall_duration)));
            }
            if let Some(sleep) = self.sleep.as_mut() {
                match sleep.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(()) => {
                        self.stalled_once = true;
                        self.sleep = None;
                    },
                }
            }
        }

        if self.pos >= self.data.len() || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let upper = if self.stalled_once {
            self.data.len()
        } else {
            self.stall_at.min(self.data.len())
        };
        let avail = upper.saturating_sub(self.pos);
        let to_copy = avail.min(buf.remaining());
        if to_copy == 0 {
            return Poll::Ready(Ok(()));
        }
        buf.put_slice(&self.data[self.pos..self.pos + to_copy]);
        self.pos += to_copy;
        Poll::Ready(Ok(()))
    }
}

struct StallingCompose {
    data: Vec<u8>,
    stall_at: usize,
    stall_duration: Duration,
}

#[async_trait]
impl Compose for StallingCompose {
    fn create(&mut self) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
        let reader = StallingReader {
            data: self.data.clone(),
            pos: 0,
            stall_at: self.stall_at,
            stall_duration: self.stall_duration,
            sleep: None,
            stalled_once: false,
        };
        let async_src = AsyncReadOnlySource::new(reader);
        let stream = AsyncAdapterStream::new(Box::new(async_src), 32 * 1024);
        Ok(AudioStream {
            input: Box::new(stream) as Box<dyn MediaSource>,
        })
    }

    async fn create_async(
        &mut self,
    ) -> Result<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
        self.create()
    }

    fn should_create_async(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct JitterStats {
    count: usize,
    median_ms: f64,
    p99_ms: f64,
    p999_ms: f64,
    max_ms: f64,
    total_freeze_ms: f64,
}

fn compute_jitter(times: &[Instant]) -> JitterStats {
    if times.len() < 2 {
        return JitterStats {
            count: times.len(),
            median_ms: 0.0,
            p99_ms: 0.0,
            p999_ms: 0.0,
            max_ms: 0.0,
            total_freeze_ms: 0.0,
        };
    }
    let mut jitters: Vec<f64> = Vec::with_capacity(times.len() - 1);
    let mut total_freeze_ms = 0.0f64;
    for w in times.windows(2) {
        let dt_ms = w[1].duration_since(w[0]).as_secs_f64() * 1000.0;
        if dt_ms >= 40.0 {
            total_freeze_ms += dt_ms - 20.0;
        }
        jitters.push((dt_ms - 20.0).abs());
    }
    jitters.sort_by(f64::total_cmp);
    let len = jitters.len();
    JitterStats {
        count: times.len(),
        median_ms: jitters[len / 2],
        p99_ms: jitters[(len * 99) / 100],
        p999_ms: jitters[(len * 999) / 1000],
        max_ms: jitters[len - 1],
        total_freeze_ms,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase_a_baseline_8_guilds_jitter() {
    let sched_cfg = SchedulerConfig {
        strategy: SchedulerMode::MaxPerThread(NonZeroUsize::new(8).unwrap()),
        move_expensive_tasks: false,
    };
    let stats = Arc::new(StatBlock::default());
    let (sched_tx, _sched_rx) = flume::unbounded();
    let mut worker = Worker::new(WorkerId::new(), sched_cfg, sched_tx, stats.clone());
    stats.add_worker();

    let webm_bytes = std::fs::read(FILE_WEBM_TARGET).expect("failed to read test webm resource");
    let mut next_id = TaskId::new();
    let mut handles = Vec::with_capacity(8);
    let mut listeners_keep = Vec::with_capacity(8);
    let mut rx_tasks = Vec::with_capacity(8);
    let mut ready_rx = Vec::with_capacity(8);

    for idx in 0..8usize {
        let (pkt_tx, pkt_rx) = flume::unbounded::<TickMessage<Vec<u8>>>();
        let (mut mixer, listeners) = Mixer::mock(Handle::current(), false);
        listeners_keep.push(listeners);
        mixer.config = Arc::new(
            DriverConfig::default()
                .use_softclip(false)
                .override_connection(Some(OutputMode::Rtp(pkt_tx))),
        );

        let track = if idx < 7 {
            let mut t = Track::from(Input::from(File::new(FILE_WEBM_TARGET)));
            t.loops = crate::tracks::LoopState::Infinite;
            t
        } else {
            let compose = StallingCompose {
                data: webm_bytes.clone(),
                stall_at: 32 * 1024,
                stall_duration: Duration::from_secs(10),
            };
            Track::from(Input::Lazy(Box::new(compose)))
        };
        let (handle, ctx) = track.into_context();
        mixer.add_track(ctx).unwrap();
        handles.push(handle);

        let send_mixer = ParkedMixer {
            mixer: Box::new(mixer),
            ssrc: idx as u32 + 1,
            rtp_sequence: idx as u16 + 1,
            rtp_timestamp: idx as u32 + 1,
            park_time: TokInstant::now().into(),
            last_cost: None,
            cull_handle: None,
        };
        stats.add_idle_mixer();
        stats.move_mixer_to_live();
        worker.schedule_mixer(next_id.incr(), send_mixer).unwrap();

        let (first_tx, first_rx) = tokio::sync::oneshot::channel::<Instant>();
        ready_rx.push(first_rx);
        let task = tokio::spawn(async move {
            let mut stamps = Vec::with_capacity(1024);
            let mut first_tx = Some(first_tx);
            while let Ok(msg) = pkt_rx.recv_async().await {
                if let TickMessage::El(_) = msg {
                    let now = Instant::now();
                    if let Some(tx) = first_tx.take() {
                        let _ = tx.send(now);
                    }
                    stamps.push(now);
                }
            }
            stamps
        });
        rx_tasks.push(task);
    }

    for rx in ready_rx {
        rx.await
            .expect("guild failed to start producing RTP packets");
    }
    assert_eq!(
        stats.worker_threads(),
        1,
        "expected single MaxPerThread(8) worker thread"
    );
    assert_eq!(stats.live_mixers(), 8, "expected 8 live mixers on worker");

    let window_start = Instant::now() + Duration::from_millis(200);
    tokio::time::sleep(Duration::from_secs(13)).await;
    drop(handles);
    drop(worker);
    drop(listeners_keep);

    let mut healthy_all_jitters = Vec::new();
    for (idx, task) in rx_tasks.into_iter().enumerate() {
        let stamps = task.await.unwrap();
        let window: Vec<Instant> = stamps.into_iter().filter(|t| *t >= window_start).collect();
        let j = compute_jitter(&window);
        if idx < 7 {
            for w in window.windows(2) {
                healthy_all_jitters
                    .push((w[1].duration_since(w[0]).as_secs_f64() * 1000.0 - 20.0).abs());
            }
        }
        println!(
            "guild={idx} role={} packets={} median_jitter_ms={:.3} p99_jitter_ms={:.3} p99.9_jitter_ms={:.3} max_jitter_ms={:.3} total_freeze_ms={:.3}",
            if idx < 7 { "healthy" } else { "stalled_10s" },
            j.count,
            j.median_ms,
            j.p99_ms,
            j.p999_ms,
            j.max_ms,
            j.total_freeze_ms
        );
        assert!(j.count > 0, "guild {idx} produced no packets");
    }
    healthy_all_jitters.sort_by(f64::total_cmp);
    let h_len = healthy_all_jitters.len();
    let freeze_total: f64 = healthy_all_jitters.iter().filter(|&&j| j >= 20.0).sum();
    println!(
        "healthy_aggregate(0..7): samples={h_len} median_ms={:.3} p99_ms={:.3} p99.9_ms={:.3} max_ms={:.3} freeze_ms={freeze_total:.3}",
        healthy_all_jitters[h_len / 2],
        healthy_all_jitters[(h_len * 99) / 100],
        healthy_all_jitters[(h_len * 999) / 1000],
        healthy_all_jitters[h_len - 1]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase_b_async_8_guilds_jitter_and_not_ready_freeze() {
    let sched_cfg = SchedulerConfig {
        strategy: SchedulerMode::MaxPerThread(NonZeroUsize::new(8).unwrap()),
        move_expensive_tasks: false,
    };
    let stats = Arc::new(StatBlock::default());
    let (sched_tx, _sched_rx) = flume::unbounded();
    let mut worker = Worker::new(WorkerId::new(), sched_cfg, sched_tx, stats.clone());
    stats.add_worker();

    let webm_bytes = std::fs::read(FILE_WEBM_TARGET).expect("failed to read test webm resource");
    let mut next_id = TaskId::new();
    let mut handles = Vec::with_capacity(8);
    let mut listeners_keep = Vec::with_capacity(8);
    let mut rx_tasks = Vec::with_capacity(8);
    let mut ready_rx = Vec::with_capacity(8);

    for idx in 0..8usize {
        let (pkt_tx, pkt_rx) = flume::unbounded::<TickMessage<Vec<u8>>>();
        let (mut mixer, listeners) = Mixer::mock(Handle::current(), false);
        listeners_keep.push(listeners);
        mixer.config = Arc::new(
            DriverConfig::default()
                .use_softclip(false)
                .async_frame_buffering(true)
                .frame_buffer_duration(Duration::from_millis(500))
                .override_connection(Some(OutputMode::Rtp(pkt_tx))),
        );

        let track = if idx < 7 {
            let mut t = Track::from(Input::from(File::new(FILE_WEBM_TARGET)));
            t.loops = crate::tracks::LoopState::Infinite;
            t
        } else {
            let compose = StallingCompose {
                data: webm_bytes.clone(),
                stall_at: 32 * 1024,
                stall_duration: Duration::from_secs(10),
            };
            Track::from(Input::Lazy(Box::new(compose)))
        };
        let (handle, ctx) = track.into_context();
        mixer.add_track(ctx).unwrap();
        handles.push(handle);

        let send_mixer = ParkedMixer {
            mixer: Box::new(mixer),
            ssrc: idx as u32 + 101,
            rtp_sequence: idx as u16 + 1,
            rtp_timestamp: idx as u32 + 1,
            park_time: TokInstant::now().into(),
            last_cost: None,
            cull_handle: None,
        };
        stats.add_idle_mixer();
        stats.move_mixer_to_live();
        worker.schedule_mixer(next_id.incr(), send_mixer).unwrap();

        let (first_tx, first_rx) = tokio::sync::oneshot::channel::<Instant>();
        ready_rx.push(first_rx);
        let task = tokio::spawn(async move {
            let mut stamps = Vec::with_capacity(1024);
            let mut first_tx = Some(first_tx);
            while let Ok(msg) = pkt_rx.recv_async().await {
                if let TickMessage::El(_) = msg {
                    let now = Instant::now();
                    if let Some(tx) = first_tx.take() {
                        let _ = tx.send(now);
                    }
                    stamps.push(now);
                }
            }
            stamps
        });
        rx_tasks.push(task);
    }

    for rx in ready_rx {
        rx.await
            .expect("guild failed to start producing RTP packets");
    }
    assert_eq!(stats.worker_threads(), 1);
    assert_eq!(stats.live_mixers(), 8);

    let window_start = Instant::now() + Duration::from_millis(200);
    // Let initial 32KiB + 500ms buffer drain (~2.5s), verify Guild 7 position freezes during NotReady.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let g7_pos_a = handles[7].get_info().await.unwrap().position;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let g7_pos_b = handles[7].get_info().await.unwrap().position;
    assert_eq!(
        g7_pos_a, g7_pos_b,
        "Guild 7 position must remain frozen during NotReady stall"
    );

    // Wait remaining stall + recovery (~8s -> total ~13s).
    tokio::time::sleep(Duration::from_secs(8)).await;
    let g7_pos_recovered = handles[7].get_info().await.unwrap().position;
    assert!(
        g7_pos_recovered > g7_pos_b,
        "Guild 7 must resume advancing after stall recovery"
    );

    drop(handles);
    drop(worker);
    drop(listeners_keep);

    let mut healthy_all_jitters = Vec::new();
    for (idx, task) in rx_tasks.into_iter().enumerate() {
        let stamps = task.await.unwrap();
        let window: Vec<Instant> = stamps.into_iter().filter(|t| *t >= window_start).collect();
        let j = compute_jitter(&window);
        if idx < 7 {
            for w in window.windows(2) {
                healthy_all_jitters
                    .push((w[1].duration_since(w[0]).as_secs_f64() * 1000.0 - 20.0).abs());
            }
            println!(
                "async guild={idx} role=healthy packets={} median_jitter_ms={:.3} p99_jitter_ms={:.3} p99.9_jitter_ms={:.3} max_jitter_ms={:.3} total_freeze_ms={:.3}",
                j.count, j.median_ms, j.p99_ms, j.p999_ms, j.max_ms, j.total_freeze_ms
            );
            assert_eq!(
                j.total_freeze_ms, 0.0,
                "healthy guild {idx} experienced freeze"
            );
            assert!(
                j.p99_ms < 20.0,
                "healthy guild {idx} p99 >= 20ms: {:.3}",
                j.p99_ms
            );
        } else {
            println!(
                "async guild={idx} role=stalled_10s packets={} median_jitter_ms={:.3} p99_jitter_ms={:.3} p99.9_jitter_ms={:.3} max_jitter_ms={:.3} total_freeze_ms={:.3}",
                j.count, j.median_ms, j.p99_ms, j.p999_ms, j.max_ms, j.total_freeze_ms
            );
            assert!(
                j.max_ms >= 2000.0,
                "expected stalled guild 7 to pause during NotReady"
            );
        }
        assert!(j.count > 0);
    }
    healthy_all_jitters.sort_by(f64::total_cmp);
    let h_len = healthy_all_jitters.len();
    let h_med = healthy_all_jitters[h_len / 2];
    let h_p99 = healthy_all_jitters[(h_len * 99) / 100];
    let h_p999 = healthy_all_jitters[(h_len * 999) / 1000];
    let h_max = healthy_all_jitters[h_len - 1];
    println!(
        "async healthy_aggregate(0..7): samples={h_len} median_ms={h_med:.3} p99_ms={h_p99:.3} p99.9_ms={h_p999:.3} max_ms={h_max:.3}"
    );
    assert!(h_med <= 2.0, "healthy median jitter > 2ms: {h_med:.3}");
    assert!(h_p99 < 20.0, "healthy p99 jitter >= 20ms: {h_p99:.3}");
    assert!(h_p999 < 20.0, "healthy p99.9 jitter >= 20ms: {h_p999:.3}");
    assert!(h_max < 20.0, "healthy max jitter >= 20ms: {h_max:.3}");
}

fn make_stereo_sine_frames(num_frames: usize) -> Vec<[f32; STEREO_FRAME_SIZE]> {
    let mut frames = Vec::with_capacity(num_frames);
    let two_pi = std::f32::consts::TAU;
    for f in 0..num_frames {
        let mut buf = [0.0f32; STEREO_FRAME_SIZE];
        for i in 0..MONO_FRAME_SIZE {
            let sample_idx = (f * MONO_FRAME_SIZE + i) as f32;
            let t = sample_idx / SAMPLE_RATE_RAW as f32;
            buf[i * 2] = (two_pi * 440.0 * t).sin() * 0.5;
            buf[i * 2 + 1] = (two_pi * 880.0 * t).sin() * 0.4;
        }
        frames.push(buf);
    }
    frames
}

fn encode_frames(frames: &[[f32; STEREO_FRAME_SIZE]]) -> Vec<Vec<u8>> {
    let mut enc = OpusEncoder::new(SAMPLE_RATE, Channels::Stereo, Application::Audio).unwrap();
    enc.set_bitrate(Bitrate::Bits(128_000)).unwrap();
    let mut scratch = [0u8; VOICE_PACKET_MAX];
    frames
        .iter()
        .map(|pcm| {
            let len = enc.encode_float(pcm, &mut scratch).unwrap();
            scratch[..len].to_vec()
        })
        .collect()
}

#[test]
fn phase_a_bench_opus_passthrough_vs_reencode() {
    const N: usize = 1_000;
    let src_frames = make_stereo_sine_frames(N);
    let packets = encode_frames(&src_frames);

    // 1) Passthrough memcpy (+ opus sample-count validation matching mix_logic.rs)
    let mut rtp_payload = [0u8; VOICE_PACKET_MAX];
    let t_pass = Instant::now();
    for pkt in &packets {
        let samples = packet::get_nb_samples(pkt, SAMPLE_RATE).unwrap();
        rtp_payload[..pkt.len()].copy_from_slice(pkt);
        black_box((samples, &rtp_payload[..pkt.len()]));
    }
    let pass_nanos = t_pass.elapsed().as_nanos() as f64;
    let pass_micros = (pass_nanos / N as f64) / 1_000.0;

    // 2) Full Symphonia OpusDecoder + interleaving + opus-rs Encoder::encode_float
    let _ = get_codec_registry();
    let mut params = CodecParameters::new();
    params.for_codec(CODEC_TYPE_OPUS);
    let mut sym_dec = SymphOpusDecoder::try_new(&params, &DecoderOptions::default()).unwrap();
    let mut re_enc = OpusEncoder::new(SAMPLE_RATE, Channels::Stereo, Application::Audio).unwrap();
    re_enc.set_bitrate(Bitrate::Bits(128_000)).unwrap();
    let mut interleaved = vec![0.0f32; STEREO_FRAME_SIZE];
    let mut out_pkt = [0u8; VOICE_PACKET_MAX];

    let t_re = Instant::now();
    for (idx, pkt) in packets.iter().enumerate() {
        let spkt = Packet::new_from_slice(
            0,
            (idx * MONO_FRAME_SIZE) as u64,
            MONO_FRAME_SIZE as u64,
            pkt,
        );
        let decoded = sym_dec.decode(&spkt).unwrap();
        let AudioBufferRef::F32(buf) = decoded else {
            panic!("expected f32 buffer");
        };
        let n = buf.frames();
        let ch0 = buf.chan(0);
        let ch1 = buf.chan(1);
        for i in 0..n {
            interleaved[i * 2] = ch0[i];
            interleaved[i * 2 + 1] = ch1[i];
        }
        let len = re_enc
            .encode_float(&interleaved[..n * 2], &mut out_pkt)
            .unwrap();
        black_box(&out_pkt[..len]);
    }
    let re_nanos = t_re.elapsed().as_nanos() as f64;
    let re_micros = (re_nanos / N as f64) / 1_000.0;

    let cpu_pct_per_track = (re_micros / 20_000.0) * 100.0;
    println!(
        "phase_a_opus_bench (opt={}): passthrough={:.3} us/frame | decode+reencode={:.2} us/frame ({:.2}% of 20ms per track, {:.1}% for 8 tracks) | ratio={:.1}x",
        if cfg!(debug_assertions) { "debug" } else { "release" },
        pass_micros,
        re_micros,
        cpu_pct_per_track,
        cpu_pct_per_track * 8.0,
        re_micros / pass_micros.max(0.001)
    );
}

#[derive(Debug)]
struct DiffMetrics {
    max_abs: f32,
    rms_err: f64,
    snr_db: f64,
}

fn compare_pcm(reference: &[f32], candidate: &[f32]) -> DiffMetrics {
    assert_eq!(reference.len(), candidate.len());
    let mut max_abs = 0.0f32;
    let mut err_sq = 0.0f64;
    let mut sig_sq = 0.0f64;
    for (&r, &c) in reference.iter().zip(candidate.iter()) {
        let d = r - c;
        max_abs = max_abs.max(d.abs());
        err_sq += f64::from(d) * f64::from(d);
        sig_sq += f64::from(r) * f64::from(r);
    }
    let rms_err = (err_sq / reference.len() as f64).sqrt();
    let snr_db = if err_sq <= 1e-18 {
        180.0
    } else {
        10.0 * (sig_sq / err_sq).log10()
    };
    DiffMetrics {
        max_abs,
        rms_err,
        snr_db,
    }
}

#[test]
fn phase_a_verify_opus_decoder_state_restoration() {
    const TOTAL: usize = 30;
    const TARGET: usize = 15;
    let src_frames = make_stereo_sine_frames(TOTAL);
    let packets = encode_frames(&src_frames);

    // 1) Continuous ground truth using opus-rs Decoder directly
    let mut ref_dec = OpusDecoder::new(SAMPLE_RATE, Channels::Stereo).unwrap();
    let mut ref_pcm = Vec::with_capacity(TOTAL);
    for pkt in &packets {
        let mut out = vec![0.0f32; STEREO_FRAME_SIZE];
        let n = ref_dec.decode_float(pkt, &mut out, false).unwrap();
        out.truncate(n * 2);
        ref_pcm.push(out);
    }

    println!("=== Direct opus-rs Decoder state restoration at target frame {TARGET} ===");
    for k in [0usize, 1, 2, 3, 4, 6, 8, 12] {
        let mut dec = OpusDecoder::new(SAMPLE_RATE, Channels::Stereo).unwrap();
        let _ = dec.reset_state();
        let mut tmp = vec![0.0f32; STEREO_FRAME_SIZE];
        for pkt in &packets[(TARGET - k)..TARGET] {
            let _ = dec.decode_float(pkt, &mut tmp, false).unwrap();
        }
        let mut out_t = vec![0.0f32; STEREO_FRAME_SIZE];
        let _ = dec
            .decode_float(&packets[TARGET], &mut out_t, false)
            .unwrap();
        let mut out_next = vec![0.0f32; STEREO_FRAME_SIZE];
        let _ = dec
            .decode_float(&packets[TARGET + 1], &mut out_next, false)
            .unwrap();

        let m0 = compare_pcm(&ref_pcm[TARGET], &out_t);
        let m1 = compare_pcm(&ref_pcm[TARGET + 1], &out_next);
        println!(
            "opus-rs replay_k={k}: frame[{TARGET}] max_abs={:.6} rms={:.6} snr={:.2} dB | frame[{}] max_abs={:.6} rms={:.6} snr={:.2} dB",
            m0.max_abs, m0.rms_err, m0.snr_db,
            TARGET + 1, m1.max_abs, m1.rms_err, m1.snr_db
        );
    }

    // 2) Same verification through Symphonia OpusDecoder wrapper (used on decode worker)
    let mut params = CodecParameters::new();
    params.for_codec(CODEC_TYPE_OPUS);
    let mut sym_ref = SymphOpusDecoder::try_new(&params, &DecoderOptions::default()).unwrap();
    let mut sym_ref_pcm = Vec::with_capacity(TOTAL);
    for (idx, pkt) in packets.iter().enumerate() {
        let spkt = Packet::new_from_slice(
            0,
            (idx * MONO_FRAME_SIZE) as u64,
            MONO_FRAME_SIZE as u64,
            pkt,
        );
        let AudioBufferRef::F32(b) = sym_ref.decode(&spkt).unwrap() else {
            panic!()
        };
        let mut out = vec![0.0f32; STEREO_FRAME_SIZE];
        for i in 0..b.frames() {
            out[i * 2] = b.chan(0)[i];
            out[i * 2 + 1] = b.chan(1)[i];
        }
        sym_ref_pcm.push(out);
    }

    println!(
        "=== Symphonia OpusDecoder reset() + replay_k state restoration at frame {TARGET} ==="
    );
    for k in [0usize, 1, 2, 3, 4, 6, 8, 12] {
        let mut sym = SymphOpusDecoder::try_new(&params, &DecoderOptions::default()).unwrap();
        let p0 = Packet::new_from_slice(0, 0, MONO_FRAME_SIZE as u64, &packets[0]);
        let _ = sym.decode(&p0).unwrap();
        sym.reset();

        for (offset, pkt) in packets[(TARGET - k)..TARGET].iter().enumerate() {
            let idx = (TARGET - k) + offset;
            let sp = Packet::new_from_slice(
                0,
                (idx * MONO_FRAME_SIZE) as u64,
                MONO_FRAME_SIZE as u64,
                pkt,
            );
            let _ = sym.decode(&sp).unwrap();
        }
        let sp_t = Packet::new_from_slice(
            0,
            (TARGET * MONO_FRAME_SIZE) as u64,
            MONO_FRAME_SIZE as u64,
            &packets[TARGET],
        );
        let AudioBufferRef::F32(bt) = sym.decode(&sp_t).unwrap() else {
            panic!()
        };
        let mut out_t = vec![0.0f32; STEREO_FRAME_SIZE];
        for i in 0..bt.frames() {
            out_t[i * 2] = bt.chan(0)[i];
            out_t[i * 2 + 1] = bt.chan(1)[i];
        }
        let m0 = compare_pcm(&sym_ref_pcm[TARGET], &out_t);
        println!(
            "symphonia-opus replay_k={k}: frame[{TARGET}] max_abs={:.6} rms={:.6} snr={:.2} dB",
            m0.max_abs, m0.rms_err, m0.snr_db
        );
    }
}
