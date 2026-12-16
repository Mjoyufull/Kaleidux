use super::{MonitorStageTimings, PerformanceMetrics};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Default)]
pub(crate) struct RssBreakdown {
    pub(crate) anonymous: Option<f64>,
    pub(crate) file: Option<f64>,
    pub(crate) shared: Option<f64>,
    pub(crate) kernel_peak: Option<f64>,
    pub(crate) pss: Option<[Option<f64>; 5]>,
}

#[derive(Clone, Copy)]
struct MemorySample {
    time: Instant,
    rss: f64,
    breakdown: RssBreakdown,
}

#[derive(Default)]
pub(super) struct MemoryHistory {
    first: Option<MemorySample>,
    peak: f64,
    recent: VecDeque<MemorySample>,
}

fn change(current: MemorySample, previous: MemorySample) -> String {
    format!(
        "{:+.2}MiB/{:.1}s",
        current.rss - previous.rss,
        current.time.duration_since(previous.time).as_secs_f64()
    )
}

fn amount(value: Option<f64>) -> String {
    value.map_or_else(|| "N/A".to_owned(), |value| format!("{value:.2}MiB"))
}

impl PerformanceMetrics {
    pub fn record_gpu_utilization(&self, percent: f64) {
        if !self.detailed_enabled() {
            return;
        }
        let mut samples = self.gpu_util_samples.lock();
        samples.push_back((std::time::Instant::now(), percent));
        if samples.len() > 100 {
            samples.pop_front();
        }
    }

    pub fn get_avg_gpu_utilization(&self) -> Option<f64> {
        let samples = self.gpu_util_samples.lock();
        if samples.is_empty() {
            return None;
        }
        let sum: f64 = samples.iter().map(|(_, p)| *p).sum();
        Some(sum / samples.len() as f64)
    }

    pub(crate) fn record_memory_usage(&self, mb: f64, breakdown: RssBreakdown) {
        if !self.detailed_enabled() {
            return;
        }
        let sample = MemorySample {
            time: Instant::now(),
            rss: mb,
            breakdown,
        };
        let mut samples = self.memory_samples.lock();
        samples.first.get_or_insert(sample);
        samples.peak = samples
            .peak
            .max(mb)
            .max(breakdown.kernel_peak.unwrap_or(0.0));
        samples.recent.push_back(sample);
        if samples.recent.len() > 8 {
            samples.recent.pop_front();
        }
    }

    pub fn record_monitor_stage_timings(&self, timings: MonitorStageTimings) {
        if !self.detailed_enabled() {
            return;
        }
        Self::push_sample(
            &self.monitor_refresh_cpu_samples,
            timings.refresh_cpu.as_secs_f64() * 1000.0,
            20,
        );
        Self::push_sample(
            &self.monitor_refresh_memory_samples,
            timings.refresh_memory.as_secs_f64() * 1000.0,
            20,
        );
        Self::push_sample(
            &self.monitor_process_samples,
            timings.process_refresh.as_secs_f64() * 1000.0,
            20,
        );
        Self::push_sample(
            &self.monitor_gpu_samples,
            timings.gpu_query.as_secs_f64() * 1000.0,
            20,
        );
        Self::push_sample(
            &self.monitor_logging_samples,
            timings.logging.as_secs_f64() * 1000.0,
            20,
        );
    }

    pub fn get_monitor_stage_summary(&self) -> String {
        format!(
            "refresh_cpu={:.2}ms refresh_memory={:.2}ms process={:.2}ms gpu={:.2}ms logging={:.2}ms",
            Self::average_samples(&self.monitor_refresh_cpu_samples),
            Self::average_samples(&self.monitor_refresh_memory_samples),
            Self::average_samples(&self.monitor_process_samples),
            Self::average_samples(&self.monitor_gpu_samples),
            Self::average_samples(&self.monitor_logging_samples)
        )
    }

    pub fn get_memory_info(&self) -> String {
        let samples = self.memory_samples.lock();
        let (Some(first), Some(&now)) = (samples.first, samples.recent.back()) else {
            return "current=N/A peak=N/A".to_owned();
        };
        let previous = samples.recent.iter().rev().nth(1).copied().unwrap_or(now);
        let minute = samples
            .recent
            .iter()
            .copied()
            .find(|sample| now.time.duration_since(sample.time) <= Duration::from_secs(65))
            .unwrap_or(now);
        let mut report = format!(
            "current={} peak={} since_first={} last_sample={} recent={} anon={} file={} shmem={}",
            amount(Some(now.rss)),
            amount(Some(samples.peak)),
            change(now, first),
            change(now, previous),
            change(now, minute),
            amount(now.breakdown.anonymous),
            amount(now.breakdown.file),
            amount(now.breakdown.shared)
        );
        if let Some([total, anonymous, file, shared, swap]) = now.breakdown.pss {
            use std::fmt::Write;
            let _ = write!(
                report,
                " pss={} pss_anon={} pss_file={} pss_shmem={} swap_pss={}",
                amount(total),
                amount(anonymous),
                amount(file),
                amount(shared),
                amount(swap)
            );
        }
        report
    }

    pub fn record_startup_start(&self) {
        let mut metrics = self.startup_metrics.lock();
        metrics.startup_start = Some(std::time::Instant::now());
    }

    pub fn record_gstreamer_init(&self, duration: Duration) {
        let mut metrics = self.startup_metrics.lock();
        metrics.gstreamer_init_duration = Some(duration);
    }

    pub fn record_wgpu_init(&self, duration: Duration) {
        let mut metrics = self.startup_metrics.lock();
        metrics.wgpu_init_duration = Some(duration);
    }
}
