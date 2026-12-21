#![allow(clippy::unwrap_used)] // Test helpers outside `#[test]` fns; panics are the assertions.

//! [`SegmentReader::with_paced_read_ahead`]: read-ahead follows the bytes the caller
//! takes, bounded range or not, counted in the real size of each segment ahead.

use std::io::SeekFrom;
use std::sync::Arc;
use std::time::Duration;

use infinidysk_core::trace::{Event, Step, Trace};
use infinidysk_nntp::{Client, Downloads, Endpoint, Pool, PoolConfig, Provider, TlsMode};
use infinidysk_stream::{Layout, Pace, Segment, SegmentReader};
use infinidysk_testkit::{Corpus, LoopbackServer, post};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

const K128: usize = 128 * 1024;
const MIB: usize = 1024 * 1024;
/// The open-ended opening floor for articles under 1 MiB.
const FLOOR: usize = 8_000_000;

/// A file posted as runs of `(count, size)` articles, served by one loopback provider.
struct File {
    data: Vec<u8>,
    sizes: Vec<usize>,
    ids: Vec<String>,
    server: LoopbackServer,
    client: Arc<Client>,
    layout: Arc<Layout>,
}

impl File {
    async fn serve(runs: &[(usize, usize)], connections: usize) -> Self {
        let total: usize = runs.iter().map(|(n, size)| n * size).sum();
        let data = Corpus::generate(1025, 1, total).data;
        let (mut articles, mut segments, mut sizes, mut at) = (vec![], vec![], vec![], 0);
        let mut ids = vec![];
        for (run, &(count, size)) in runs.iter().enumerate() {
            let posted = post(
                &format!("run{run}"),
                "paced.bin",
                &data[at..at + count * size],
                size,
            );
            for article in &posted {
                segments.push(Segment {
                    message_id: article.message_id.clone(),
                    size: size as u64,
                    expect: None,
                    trusted: false,
                });
                sizes.push(size);
                ids.push(article.message_id.clone());
            }
            articles.extend(posted);
            at += count * size;
        }
        let server = LoopbackServer::start(articles).await.unwrap();
        let config = PoolConfig {
            max_connections: connections,
            pipeline_depth: 4,
            idle_timeout: Duration::from_secs(5),
            min_connections: 0,
        };
        let endpoint = Endpoint::new(
            "127.0.0.1",
            server.addr().port(),
            TlsMode::Plain,
            None,
            Duration::from_secs(5),
        )
        .unwrap();
        let client = Client::new([Provider {
            pool: Pool::new(endpoint, config, Downloads::new(32)).unwrap(),
            key: "p0".into(),
            name: String::new(),
            priority: 0,
            backbone: None,
        }]);
        Self {
            data,
            sizes,
            ids,
            server,
            client: Arc::new(client),
            layout: Arc::new(Layout::new(segments)),
        }
    }

    fn reader(&self, prefetch: usize, paced: bool, trace: &Arc<Trace>) -> SegmentReader {
        SegmentReader::new(Arc::clone(&self.client), Arc::clone(&self.layout), prefetch)
            .with_paced_read_ahead(paced)
            .with_trace(Arc::clone(trace))
    }

    fn start(&self, index: usize) -> usize {
        self.sizes[..index].iter().sum()
    }
}

/// Segments queued so far, ascending.
fn queued(trace: &Trace) -> Vec<u32> {
    let mut queued: Vec<u32> = trace
        .records()
        .0
        .iter()
        .filter_map(|r| match r.event {
            Event::Segment {
                segment,
                step: Step::Queued,
                hedge: false,
            } => Some(segment),
            _ => None,
        })
        .collect();
    queued.sort_unstable();
    queued.dedup();
    queued
}

fn last_queued(trace: &Trace) -> usize {
    *queued(trace).last().unwrap() as usize
}

/// Reads `len` bytes at `at` and checks them against the file.
async fn read_at(reader: &mut SegmentReader, file: &File, at: usize, len: usize) {
    reader.seek(SeekFrom::Start(at as u64)).await.unwrap();
    let mut buf = vec![0; len];
    reader.read_exact(&mut buf).await.unwrap();
    assert!(buf == file.data[at..at + len], "bytes at {at} differ");
}

/// A bounded range opens at the floor, not whole: the 8 MB the open-ended ramp queues at
/// its opening (one segment past the floor's 61 once the first fetch is in).
#[tokio::test]
async fn a_paced_bounded_range_opens_at_the_floor_instead_of_whole() {
    let file = File::serve(&[(300, K128)], 4).await;
    let range = 256 * K128; // 32 MiB, as players ask
    let mut last = vec![];
    for paced in [false, true] {
        let trace = Arc::new(Trace::new(100_000));
        let mut reader = file.reader(256, paced, &trace);
        reader.set_end(range as u64);
        read_at(&mut reader, &file, 0, 1).await;
        last.push(last_queued(&trace));
    }
    assert_eq!(last[0], 255, "the default queues the range whole");
    assert!(
        (FLOOR / K128..=FLOOR / K128 + 1).contains(&last[1]),
        "paced queued up to {}",
        last[1]
    );
}

#[tokio::test]
async fn a_client_that_takes_1_mib_and_hangs_up_sent_only_the_window() {
    let file = File::serve(&[(300, K128)], 32).await;
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(256, true, &trace);
    reader.set_end((256 * K128) as u64);
    read_at(&mut reader, &file, 0, MIB).await;
    // 1 MiB delivered: 2.5 MiB is below the floor, so the window is still the floor's
    // worth of segments past the one being read.
    let last = last_queued(&trace);
    assert!(
        last <= MIB / K128 + FLOOR / K128,
        "queued up to segment {last}"
    );
    drop(reader);
    tokio::time::sleep(Duration::from_millis(200)).await;
    // No request can reach the provider that was never queued, whatever the host speed.
    assert!(file.server.body_commands() <= last + 1);
}

/// Round 2 finding 1: a cold range that fits in the opening is queued whole at once,
/// exactly as before, so playback never waits on a second provider round trip.
#[tokio::test]
async fn a_short_bounded_range_is_queued_whole_as_before() {
    let file = File::serve(&[(300, K128)], 20).await;
    let (from, to) = (64, 96); // 4 MiB, away from both ends
    let mut seen = vec![];
    for paced in [false, true] {
        let trace = Arc::new(Trace::new(100_000));
        let mut reader = file.reader(256, paced, &trace);
        reader.set_end((to * K128) as u64);
        read_at(&mut reader, &file, from * K128, 1).await;
        seen.push(queued(&trace));
    }
    assert_eq!(seen[0], (64..96).collect::<Vec<u32>>());
    assert_eq!(seen[1], seen[0]);
}

#[tokio::test]
async fn paced_read_ahead_grows_with_the_bytes_read() {
    let file = File::serve(&[(400, K128)], 4).await;
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(384, true, &trace);
    reader.set_end((384 * K128) as u64);
    read_at(&mut reader, &file, 0, 8 * MIB).await;
    // 2.5x of 8 MiB past the segment being read: about 160 segments, not the floor's 61.
    // The window may trail by an article: it is extended as the reader moves on.
    let last = last_queued(&trace);
    let want = 8 * MIB / K128 + 20 * MIB / K128;
    assert!(
        (want - 3..=want).contains(&last),
        "queued up to segment {last}"
    );
    // Reading on reaches the range end, with every byte right.
    let mut rest = vec![0; 384 * K128 - 8 * MIB];
    reader.read_exact(&mut rest).await.unwrap();
    assert!(rest == file.data[8 * MIB..384 * K128]);
}

/// Round 2 finding 2: a 1 MiB article followed by 128 KiB ones. An open seek into the
/// small run opens as the open-ended reader always did (a few articles), and then grows
/// by the bytes read, not by a count taken from the first article's size.
#[tokio::test]
async fn a_seek_into_small_articles_after_a_large_one_grows_in_bytes() {
    let file = File::serve(&[(1, MIB), (200, K128)], 4).await;
    let opening = Arc::new(Trace::new(100_000));
    read_at(
        &mut file.reader(256, false, &opening),
        &file,
        file.start(11),
        1,
    )
    .await;
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(256, true, &trace);
    read_at(&mut reader, &file, file.start(11), 1).await;
    assert_eq!(
        last_queued(&trace),
        last_queued(&opening),
        "the open-ended opening"
    );
    let mut buf = vec![0; MIB];
    reader.read_exact(&mut buf).await.unwrap();
    // 1 MiB delivered: the floor's 8 MB of 128 KiB articles past the one being read.
    let at = file.start(11) + 1 + MIB;
    let head = 1 + (at - MIB) / K128;
    assert!(
        last_queued(&trace) >= head + FLOOR / K128,
        "queued {}",
        last_queued(&trace)
    );
}

/// Round 2 finding 2, the other way: 128 KiB articles, then 768,000-byte ones. A seek
/// into the large run queues about the floor in bytes, not 62 large articles.
#[tokio::test]
async fn a_seek_into_large_articles_after_small_ones_queues_the_floor_in_bytes() {
    const LARGE: usize = 768_000;
    let file = File::serve(&[(64, K128), (60, LARGE)], 4).await;
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(256, true, &trace);
    reader.set_end(file.start(124) as u64 - 1);
    let at = file.start(64);
    read_at(&mut reader, &file, at, 1).await;
    let last = last_queued(&trace);
    assert_eq!(last, 64 + FLOOR.div_ceil(LARGE) - 1);
}

/// Round 2 finding 3: prewarm still sees the caller's real range end, not the window.
/// 1 MiB articles open 16 of them; the 64 MiB range warms all 32 connections.
#[tokio::test]
async fn prewarm_sees_the_real_range_end() {
    let file = File::serve(&[(80, MIB)], 32).await;
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(64, true, &trace);
    reader.set_end((64 * MIB) as u64);
    read_at(&mut reader, &file, 0, 1).await;
    assert!(
        (15..=16).contains(&last_queued(&trace)),
        "queued up to {}",
        last_queued(&trace)
    );
    for _ in 0..500 {
        if file.server.peak_connections() >= 32 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(file.server.peak_connections(), 32);
}

/// An open range no longer opens its whole prefetch once one segment is read: it grows
/// with the bytes read. Its opening never queues more than the default's.
#[tokio::test]
async fn a_paced_open_range_grows_with_the_bytes_read_instead_of_opening_fully() {
    let file = File::serve(&[(400, K128)], 4).await;
    let mut seen = vec![];
    for paced in [false, true] {
        let trace = Arc::new(Trace::new(100_000));
        let mut reader = file.reader(256, paced, &trace);
        read_at(&mut reader, &file, 3 * K128 + 5, 1).await;
        let opening = last_queued(&trace);
        let mut buf = vec![0; 2 * K128];
        reader.read_exact(&mut buf).await.unwrap();
        seen.push((opening, last_queued(&trace)));
    }
    // The opening never queues more than the default's, which opens fully as soon as
    // the first article arrives.
    assert!(seen[1].0 <= seen[0].0, "{seen:?}");
    // Then the whole prefetch before, the 8 MB floor past the segment being read now.
    assert!(seen[0].1 >= 5 + 256 - 1, "{seen:?}");
    assert!(
        (5 + FLOOR / K128..=6 + FLOOR / K128).contains(&seen[1].1),
        "{seen:?}"
    );
}

/// Reads `range` whole on a fresh paced reader sharing `pace`, then reads `take` bytes of
/// the next range from where it starts, on another fresh reader. Returns the segments the
/// second reader queued by its first byte.
async fn second_range(
    file: &File,
    pace: &Pace,
    first: (usize, usize),
    take: usize,
    next: (usize, usize),
) -> Vec<u32> {
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(256, true, &trace).with_pace(pace);
    reader.set_end(first.1 as u64);
    read_at(&mut reader, file, first.0, take).await;
    drop(reader);
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(256, true, &trace).with_pace(pace);
    reader.set_end(next.1 as u64);
    read_at(&mut reader, file, next.0, 1).await;
    queued(&trace)
}

/// Players read a file as consecutive ranges, each on a fresh reader. A range that starts
/// where the last one was read to keeps the window that one grew, so it opens like the
/// default bounded range (the whole range) instead of at the floor again.
#[tokio::test]
async fn a_range_that_continues_the_last_one_keeps_its_window() {
    let file = File::serve(&[(600, K128)], 4).await;
    let range = 256 * K128; // 32 MiB
    let pace = Pace::default();
    let queued = second_range(&file, &pace, (0, range), range, (range, 2 * range)).await;
    assert_eq!(queued, (256..512).collect::<Vec<u32>>());
}

/// Only a range read to its end and continued exactly there keeps the window: the next
/// range after one cut at 16 MiB, or overlapping ranges cut at 10 MiB and 7 MiB apart,
/// open at the floor.
#[tokio::test]
async fn a_cut_or_overlapping_range_opens_at_the_floor() {
    let file = File::serve(&[(600, K128)], 4).await;
    let range = 256 * K128;
    // The floor past the first article, and one more once its fetch is in.
    let floor = FLOOR / K128 + 2;
    for (take, next) in [(16 * MIB, range), (10 * MIB, 7 * MIB)] {
        let pace = Pace::default();
        let queued = second_range(&file, &pace, (0, range), take, (next, next + range)).await;
        let first = next / K128;
        assert!(
            queued.len() <= floor && queued[0] as usize == first,
            "after {take} taken, a range at {next} queued {}..={}",
            queued[0],
            queued.last().unwrap()
        );
    }
}

/// The segments a reader over `range` queues at its opening, the first one held back by
/// the provider so nothing it does later counts.
async fn opening(file: &Arc<File>, range: (usize, usize), paced: bool) -> Vec<u32> {
    let trace = Arc::new(Trace::new(100_000));
    let mut reader = file.reader(42, paced, &trace);
    reader.set_end(range.1 as u64);
    let mut at = 0;
    let index = file.sizes.iter().position(|&size| {
        at += size;
        at > range.0
    });
    let (arrived, release) = file.server.hold_article(&file.ids[index.unwrap()]);
    let read = tokio::spawn({
        let file = Arc::clone(file);
        async move { read_at(&mut reader, &file, range.0, 1).await }
    });
    arrived.await.unwrap();
    let queued = queued(&trace);
    release.send(()).unwrap();
    read.await.unwrap();
    queued
}

/// An 8 MB range that starts late in a 768,000-byte article spans 12 articles, one more
/// than 8 MB counted from that article's start. It is queued whole at once, as without
/// the option, instead of its last article waiting until the first one has arrived.
#[tokio::test]
async fn an_unaligned_range_within_the_floor_is_queued_whole() {
    const LARGE: usize = 768_000;
    let file = Arc::new(File::serve(&[(40, LARGE)], 20).await);
    let from = 10 * LARGE + 700_000;
    let default = opening(&file, (from, from + FLOOR), false).await;
    assert_eq!(default, (10..22).collect::<Vec<u32>>());
    assert_eq!(opening(&file, (from, from + FLOOR), true).await, default);
}

/// A longer range from the same place opens at the floor counted from its first article,
/// as an aligned one does: 11 articles, not one more for starting late in the first.
#[tokio::test]
async fn an_unaligned_long_range_opens_at_the_floor() {
    const LARGE: usize = 768_000;
    let file = Arc::new(File::serve(&[(60, LARGE)], 20).await);
    let from = 10 * LARGE + 700_000;
    let queued = opening(&file, (from, from + 32 * MIB), true).await;
    // 8 MB from article 10's start ends in article 20.
    assert_eq!(queued, (10..21).collect::<Vec<u32>>());
}
