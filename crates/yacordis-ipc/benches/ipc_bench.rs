use std::hint::black_box;
use std::io::Cursor;
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::json;
use yacordis_ipc::{MAX_FRAME_BYTES, read_frame, write_frame};

fn bench_ipc_frame(c: &mut Criterion) {
    let mut group = c.benchmark_group("ipc_frame");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    let header = json!({
        "type": "host_call",
        "req_id": 1,
        "frame_id": 1,
        "op": "blob_write",
    });

    for size in [0usize, 1024, 65536] {
        let binary = vec![0xABu8; size];
        let mut buf = Vec::with_capacity(size + 128);
        group.throughput(Throughput::Bytes((size + 64) as u64));
        group.bench_with_input(BenchmarkId::new("mem_roundtrip", size), &size, |b, _| {
            b.iter(|| {
                buf.clear();
                write_frame(&mut buf, black_box(&header), black_box(&binary)).expect("write frame");
                let mut cursor = Cursor::new(&buf);
                let frame = read_frame(&mut cursor, MAX_FRAME_BYTES)
                    .expect("read frame")
                    .expect("frame present");
                black_box(frame)
            });
        });
    }

    for size in [0usize, 4096] {
        let binary = vec![0xCDu8; size];
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let mut client = TcpStream::connect(addr).expect("connect loopback");
        client.set_nodelay(true).expect("client nodelay");
        let (mut server, _) = listener.accept().expect("accept loopback");
        server.set_nodelay(true).expect("server nodelay");

        let echo = std::thread::spawn(move || {
            while let Ok(Some(frame)) = read_frame(&mut server, MAX_FRAME_BYTES) {
                if write_frame(&mut server, &frame.header, &frame.binary).is_err() {
                    break;
                }
            }
        });

        group.throughput(Throughput::Bytes((size + 64) as u64));
        group.bench_with_input(BenchmarkId::new("tcp_roundtrip", size), &size, |b, _| {
            b.iter(|| {
                write_frame(&mut client, black_box(&header), black_box(&binary))
                    .expect("write frame");
                let frame = read_frame(&mut client, MAX_FRAME_BYTES)
                    .expect("read frame")
                    .expect("frame present");
                black_box(frame)
            });
        });

        drop(client);
        echo.join().expect("join echo thread");
    }

    group.finish();
}

criterion_group!(benches, bench_ipc_frame);
criterion_main!(benches);
