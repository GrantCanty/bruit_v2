//! Low-frequency resource observations of this process, never other processes.
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct ProcessResources {
    /// OS high-water mark, not current resident memory.
    pub peak_rss_bytes: u64,
    pub user_cpu_us: u64,
    pub system_cpu_us: u64,
    pub minor_page_faults: u64,
    pub major_page_faults: u64,
    pub voluntary_context_switches: u64,
    pub involuntary_context_switches: u64,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn snapshot() -> Option<ProcessResources> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes a complete rusage on success. RUSAGE_SELF
    // requests only this process, and the pointer is valid and aligned.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: the successful call above initialized the output.
    let usage = unsafe { usage.assume_init() };
    let micros = |t: libc::timeval| {
        (t.tv_sec.max(0) as u64)
            .saturating_mul(1_000_000)
            .saturating_add(t.tv_usec.max(0) as u64)
    };
    let rss_scale = if cfg!(target_os = "linux") { 1024 } else { 1 };
    Some(ProcessResources {
        peak_rss_bytes: (usage.ru_maxrss.max(0) as u64).saturating_mul(rss_scale),
        user_cpu_us: micros(usage.ru_utime),
        system_cpu_us: micros(usage.ru_stime),
        minor_page_faults: usage.ru_minflt.max(0) as u64,
        major_page_faults: usage.ru_majflt.max(0) as u64,
        voluntary_context_switches: usage.ru_nvcsw.max(0) as u64,
        involuntary_context_switches: usage.ru_nivcsw.max(0) as u64,
    })
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn snapshot() -> Option<ProcessResources> {
    None
}
