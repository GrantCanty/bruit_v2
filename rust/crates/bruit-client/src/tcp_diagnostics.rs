//! Read-only, low-frequency Linux TCP_INFO observations. Never read socket data,
//! clear SO_ERROR, change socket options, or decide whether a session is healthy.
use serde::Serialize;
use tokio::net::TcpStream;

#[derive(Clone, Debug, Serialize)]
pub struct TcpSample {
    pub session_elapsed_ms: u64,
    pub info: Option<TcpInfo>,
    pub unavailable_reason: Option<&'static str>,
    pub os_error: Option<i32>,
    /// Only kernel socket bytes, excluding TLS/WebSocket user-space buffers.
    pub kernel_receive_queue_bytes: Option<u32>,
    pub receive_queue_os_error: Option<i32>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TcpInfo {
    pub state_code: u8,
    pub state: &'static str,
    pub rtt_us: u32,
    pub rtt_variance_us: u32,
    pub retransmission_timeout_us: u32,
    pub total_retransmitted_segments: u32,
    pub retransmit_timeouts: u8,
    pub unacked_segments: u32,
    pub last_data_received_age_ms: u32,
    pub last_ack_received_age_ms: u32,
}

pub fn sample(stream: &TcpStream, session_elapsed_ms: u64) -> TcpSample {
    let mut result = TcpSample {
        session_elapsed_ms,
        info: None,
        unavailable_reason: None,
        os_error: None,
        kernel_receive_queue_bytes: None,
        receive_queue_os_error: None,
    };
    sample_platform(stream, &mut result);
    result
}

#[cfg(not(target_os = "linux"))]
fn sample_platform(_: &TcpStream, result: &mut TcpSample) {
    result.unavailable_reason = Some("unsupported_platform");
}

#[cfg(target_os = "linux")]
fn sample_platform(stream: &TcpStream, result: &mut TcpSample) {
    use std::os::fd::AsRawFd;
    let mut queued: libc::c_int = 0;
    // SAFETY: FIONREAD only observes queued bytes; it does not consume data or
    // clear the pending socket error. The output pointer is valid and writable.
    if unsafe { libc::ioctl(stream.as_raw_fd(), libc::FIONREAD, &mut queued) } == 0 {
        result.kernel_receive_queue_bytes = Some(queued.max(0) as u32);
    } else {
        result.receive_queue_os_error = std::io::Error::last_os_error().raw_os_error();
    }
    // SAFETY: libc::tcp_info consists of integer fields; zero is valid for all
    // fields. Initializing the whole buffer also covers older kernel prefixes.
    let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
    let mut length = std::mem::size_of_val(&info) as libc::socklen_t;
    // SAFETY: stream owns a live descriptor for this call, buffer and length are
    // valid writable pointers of the declared sizes. TCP_INFO is read-only.
    let code = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            (&mut info as *mut libc::tcp_info).cast(),
            &mut length,
        )
    };
    if code != 0 {
        result.unavailable_reason = Some("getsockopt_failed");
        result.os_error = std::io::Error::last_os_error().raw_os_error();
        return;
    }
    // New libc headers may describe a larger structure than the running kernel.
    // Every field we expose is in the prefix ending at tcpi_total_retrans.
    let required =
        std::mem::offset_of!(libc::tcp_info, tcpi_total_retrans) + std::mem::size_of::<u32>();
    if (length as usize) < required {
        result.unavailable_reason = Some("short_tcp_info_prefix");
        return;
    }
    result.info = Some(TcpInfo {
        state_code: info.tcpi_state,
        state: match info.tcpi_state {
            1 => "established",
            2 => "syn_sent",
            3 => "syn_received",
            4 => "fin_wait_1",
            5 => "fin_wait_2",
            6 => "time_wait",
            7 => "closed",
            8 => "close_wait",
            9 => "last_ack",
            10 => "listen",
            11 => "closing",
            _ => "unknown",
        },
        rtt_us: info.tcpi_rtt,
        rtt_variance_us: info.tcpi_rttvar,
        retransmission_timeout_us: info.tcpi_rto,
        total_retransmitted_segments: info.tcpi_total_retrans,
        retransmit_timeouts: info.tcpi_retransmits,
        unacked_segments: info.tcpi_unacked,
        last_data_received_age_ms: info.tcpi_last_data_recv,
        last_ack_received_age_ms: info.tcpi_last_ack_recv,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn observation_does_not_consume_data_and_handles_remote_fin() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        server.write_all(b"preserve these bytes").await.unwrap();
        let observed = sample(&client, 123);
        assert_eq!(observed.session_elapsed_ms, 123);
        #[cfg(target_os = "linux")]
        {
            assert_eq!(observed.info.as_ref().unwrap().state, "established");
            assert_eq!(observed.unavailable_reason, None);
        }
        #[cfg(not(target_os = "linux"))]
        assert_eq!(observed.unavailable_reason, Some("unsupported_platform"));
        let mut bytes = [0; 20];
        client.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"preserve these bytes");
        drop(server);
        assert_eq!(client.read(&mut bytes).await.unwrap(), 0);
        let closed = sample(&client, 456);
        #[cfg(target_os = "linux")]
        assert_eq!(closed.info.as_ref().unwrap().state, "close_wait");
        #[cfg(not(target_os = "linux"))]
        assert_eq!(closed.unavailable_reason, Some("unsupported_platform"));
    }
}
