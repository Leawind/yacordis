//! Local IPC transport: loopback TCP (`tcp://127.0.0.1:<port>`) and Unix
//! domain sockets (`unix://<path>`).

use std::io::{self, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::Child;
use std::sync::{Arc, Mutex};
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

/// A full-duplex connected stream split into reader, writer, and a wake/close
/// trigger for interrupting blocked reads during shutdown.
pub(crate) struct DuplexStream {
    pub(crate) reader: Box<dyn Read + Send>,
    pub(crate) writer: Box<dyn Write + Send>,
    pub(crate) closer: Arc<dyn Fn() + Send + Sync>,
}

impl DuplexStream {
    pub(crate) fn from_tcp(stream: TcpStream) -> io::Result<Self> {
        let _ = stream.set_nodelay(true);
        let reader_stream = stream.try_clone()?;
        let closer_stream = stream.try_clone()?;
        Ok(Self {
            reader: Box::new(BufReader::with_capacity(16 * 1024, reader_stream)),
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
            reader: Box::new(BufReader::with_capacity(16 * 1024, reader_stream)),
            writer: Box::new(stream),
            closer: Arc::new(move || {
                let _ = closer_stream.shutdown(Shutdown::Both);
            }),
        })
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
    pub(crate) fn accept_for_child(
        &self,
        child: &mut Child,
        timeout: Duration,
        stderr_buf: &Arc<Mutex<String>>,
    ) -> Result<DuplexStream, IpcError> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.try_accept() {
                Ok(Some(stream)) => return Ok(stream),
                Ok(None) => {}
                Err(err) => return Err(IpcError::Transport(err)),
            }
            if let Some(status) = child.try_wait().map_err(IpcError::Transport)? {
                let stderr = capture_stderr(stderr_buf);
                return Err(IpcError::ProcessExited {
                    status: status.code(),
                    stderr,
                });
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                let stderr = capture_stderr(stderr_buf);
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

fn capture_stderr(stderr_buf: &Arc<Mutex<String>>) -> String {
    // Allow a brief grace moment for the stderr reader thread to drain final lines.
    std::thread::sleep(Duration::from_millis(15));
    stderr_buf.lock().unwrap().clone()
}
