//! Local IPC transport: loopback TCP (`tcp://127.0.0.1:<port>`) and Unix
//! domain sockets (`unix://<path>`).

use std::io::{self, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::Child;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
#[cfg(unix)]
use std::path::PathBuf;

use crate::error::IpcError;

/// Transport selected for the local host-to-guest IPC channel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TransportKind {
    /// Unix domain socket on Unix, authenticated loopback TCP on Windows.
    #[default]
    Auto,
    /// Authenticated loopback TCP (`127.0.0.1:<ephemeral>`).
    Tcp,
    /// Unix domain socket in a private temporary directory.
    #[cfg(unix)]
    Unix,
}

pub(crate) enum DuplexReader {
    Tcp(BufReader<TcpStream>),
    #[cfg(unix)]
    Unix(BufReader<UnixStream>),
}

impl Read for DuplexReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            DuplexReader::Tcp(r) => r.read(buf),
            #[cfg(unix)]
            DuplexReader::Unix(r) => r.read(buf),
        }
    }
}

/// A full-duplex connected stream split into reader, writer, and a wake/close
/// trigger for interrupting blocked reads during shutdown.
pub(crate) struct DuplexStream {
    pub(crate) reader: DuplexReader,
    pub(crate) writer: Box<dyn Write + Send>,
    pub(crate) closer: Arc<dyn Fn() + Send + Sync>,
}

impl DuplexStream {
    pub(crate) fn from_tcp(stream: TcpStream) -> io::Result<Self> {
        let _ = stream.set_nodelay(true);
        let reader_stream = stream.try_clone()?;
        let closer_stream = stream.try_clone()?;
        Ok(Self {
            reader: DuplexReader::Tcp(BufReader::with_capacity(16 * 1024, reader_stream)),
            writer: Box::new(stream),
            closer: Arc::new(move || {
                let _ = closer_stream.shutdown(Shutdown::Both);
            }),
        })
    }

    #[cfg(unix)]
    pub(crate) fn from_unix(stream: UnixStream) -> io::Result<Self> {
        let reader_stream = stream.try_clone()?;
        let closer_stream = stream.try_clone()?;
        Ok(Self {
            reader: DuplexReader::Unix(BufReader::with_capacity(16 * 1024, reader_stream)),
            writer: Box::new(stream),
            closer: Arc::new(move || {
                let _ = closer_stream.shutdown(Shutdown::Both);
            }),
        })
    }

    pub(crate) fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &self.reader {
            DuplexReader::Tcp(r) => r.get_ref().set_read_timeout(timeout),
            #[cfg(unix)]
            DuplexReader::Unix(r) => r.get_ref().set_read_timeout(timeout),
        }
    }
}

/// A bound listener waiting for the spawned guest process to connect.
pub(crate) enum Listener {
    Tcp {
        listener: TcpListener,
        endpoint: String,
    },
    #[cfg(unix)]
    Unix {
        listener: UnixListener,
        endpoint: String,
        socket_path: PathBuf,
        dir_path: PathBuf,
    },
}

impl Listener {
    pub(crate) fn bind(kind: TransportKind) -> io::Result<Self> {
        let resolved = match kind {
            #[cfg(unix)]
            TransportKind::Auto => TransportKind::Unix,
            #[cfg(not(unix))]
            TransportKind::Auto => TransportKind::Tcp,
            other => other,
        };
        match resolved {
            TransportKind::Tcp => {
                let listener = TcpListener::bind("127.0.0.1:0")?;
                let addr = listener.local_addr()?;
                listener.set_nonblocking(true)?;
                Ok(Listener::Tcp {
                    listener,
                    endpoint: format!("tcp://127.0.0.1:{}", addr.port()),
                })
            }
            #[cfg(unix)]
            TransportKind::Unix => {
                use std::os::unix::fs::PermissionsExt;
                use std::sync::atomic::{AtomicU64, Ordering};

                static SEQ: AtomicU64 = AtomicU64::new(1);
                let seq = SEQ.fetch_add(1, Ordering::Relaxed);
                let pid = std::process::id();
                let dir_name = format!("yc-{pid}-{seq}");
                let candidate = std::env::temp_dir().join(&dir_name);
                // Keep socket paths safely below macOS SUN_LEN (104 bytes) and
                // Linux SUN_LEN (108 bytes) even when TMPDIR is deeply nested.
                let dir_path = if candidate.join("s.sock").as_os_str().len() > 96 {
                    PathBuf::from("/tmp").join(&dir_name)
                } else {
                    candidate
                };
                std::fs::create_dir_all(&dir_path)?;
                let _ = std::fs::set_permissions(&dir_path, std::fs::Permissions::from_mode(0o700));
                let socket_path = dir_path.join("s.sock");
                let listener = UnixListener::bind(&socket_path)?;
                let _ =
                    std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600));
                listener.set_nonblocking(true)?;
                let endpoint = format!("unix://{}", socket_path.display());
                Ok(Listener::Unix {
                    listener,
                    endpoint,
                    socket_path,
                    dir_path,
                })
            }
            TransportKind::Auto => unreachable!("resolved above"),
        }
    }

    pub(crate) fn endpoint(&self) -> &str {
        match self {
            Listener::Tcp { endpoint, .. } => endpoint,
            #[cfg(unix)]
            Listener::Unix { endpoint, .. } => endpoint,
        }
    }

    /// Wait for the child to connect, failing fast if the child exits early.
    /// Reaps the child and joins `stderr_thread` on every error path.
    pub(crate) fn accept_for_child(
        &self,
        child: &mut Child,
        deadline: Instant,
        stderr_buf: &Arc<Mutex<String>>,
        stderr_thread: &mut Option<JoinHandle<()>>,
    ) -> Result<DuplexStream, IpcError> {
        loop {
            match self.try_accept() {
                Ok(Some(stream)) => return Ok(stream),
                Ok(None) => {}
                Err(err) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    if let Some(t) = stderr_thread.take() {
                        let _ = t.join();
                    }
                    return Err(IpcError::Transport(err));
                }
            }
            match child.try_wait() {
                Ok(Some(status)) => {
                    if let Some(t) = stderr_thread.take() {
                        let _ = t.join();
                    }
                    let stderr = stderr_buf.lock().unwrap().clone();
                    return Err(IpcError::ProcessExited {
                        status: status.code(),
                        stderr,
                    });
                }
                Ok(None) => {}
                Err(err) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    if let Some(t) = stderr_thread.take() {
                        let _ = t.join();
                    }
                    return Err(IpcError::Transport(err));
                }
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(t) = stderr_thread.take() {
                    let _ = t.join();
                }
                let stderr = stderr_buf.lock().unwrap().clone();
                return Err(IpcError::StartupTimeout { stderr });
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn try_accept(&self) -> io::Result<Option<DuplexStream>> {
        match self {
            Listener::Tcp { listener, .. } => match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false)?;
                    Ok(Some(DuplexStream::from_tcp(stream)?))
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => Ok(None),
                Err(err) => Err(err),
            },
            #[cfg(unix)]
            Listener::Unix { listener, .. } => match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false)?;
                    Ok(Some(DuplexStream::from_unix(stream)?))
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => Ok(None),
                Err(err) => Err(err),
            },
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Listener::Unix {
            socket_path,
            dir_path,
            ..
        } = self
        {
            let _ = std::fs::remove_file(socket_path);
            let _ = std::fs::remove_dir(dir_path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn tcp_listener_accepts_stream_with_read_timeout_and_closer() {
        let listener = Listener::bind(TransportKind::Tcp).expect("bind tcp");
        let endpoint = listener.endpoint().to_owned();
        let addr = endpoint.strip_prefix("tcp://").expect("tcp scheme");
        let client = TcpStream::connect(addr).expect("connect tcp");
        // A completed client connect can precede server-side readiness.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut server = loop {
            if let Some(stream) = listener.try_accept().expect("accept") {
                break stream;
            }
            assert!(Instant::now() < deadline, "timed out accepting client");
            std::thread::sleep(Duration::from_millis(5));
        };
        server
            .set_read_timeout(Some(Duration::from_millis(50)))
            .expect("set timeout");
        let mut buf = [0u8; 4];
        let err = server.reader.read(&mut buf).expect_err("should timeout");
        assert!(matches!(
            err.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        ));
        server.set_read_timeout(None).expect("clear timeout");
        server.writer.write_all(b"ping").expect("write");
        let mut client = client;
        client.read_exact(&mut buf).expect("read ping");
        assert_eq!(&buf, b"ping");
        (server.closer)();
    }
}
