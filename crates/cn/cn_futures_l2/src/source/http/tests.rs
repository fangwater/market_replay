use super::*;
use crate::source::{last_trad_day, read_tail, TailState};
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread::{self, JoinHandle};

const HEAD: &str =
    "InstruID,TradDay,ActionDay,UpdateTime,Volume,Turnover,LastPrice,OpenInt,SeqNo\n";
const FIRST: &str = "sn2701,20261211,20261211,09:00:00.5,1,10,100,5,1\n";
const SECOND: &str = "sn2701,20261211,20261211,09:00:01,2,20,101,5,2\n";

struct Server {
    address: SocketAddr,
    worker: Option<JoinHandle<()>>,
}

impl Server {
    fn new(
        handle: impl Fn(&str, &str, Option<(usize, usize)>, &mut TcpStream) + Send + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut lines = BufReader::new(&stream).lines();
                let Some(Ok(request)) = lines.next() else {
                    break;
                };
                let mut words = request.split_whitespace();
                let method = words.next().unwrap();
                let path = words.next().unwrap();
                let mut range = None;
                for line in lines {
                    let line = line.unwrap().to_lowercase();
                    if line.is_empty() {
                        break;
                    }
                    if let Some(bounds) = line.strip_prefix("range: bytes=") {
                        let (a, b) = bounds.split_once('-').unwrap();
                        range = Some((a.parse().unwrap(), b.parse().unwrap()));
                    }
                }
                handle(method, path, range, &mut stream);
            }
        });
        Self {
            address,
            worker: Some(worker),
        }
    }
    fn source(&self) -> Archive {
        Archive::new(&format!("http://{}/", self.address)).unwrap()
    }
    fn files(get: impl Fn(&str) -> String + Send + 'static) -> Self {
        Self::new(move |method, path, range, stream| {
            let data = get(path);
            let len = data.len();
            if let Some((a, b)) = range {
                write!(
                    stream,
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{b}/{len}\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                    b - a + 1,
                    &data[a..=b]
                )
                .unwrap();
            } else {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                if method == "GET" {
                    stream.write_all(data.as_bytes()).unwrap();
                }
            }
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = TcpStream::connect(self.address);
        self.worker.take().unwrap().join().unwrap();
    }
}

#[test]
fn incremental_restart_and_rewrite() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let original = dir.path().join("origin");
    let file = dir.path().join("copy");
    let p = original.clone();
    let server = Server::files(move |_| fs::read_to_string(&p).unwrap());
    let archive = server.source();
    let day = parse_day("20261211")?;
    let sync = || archive.append(&file, &archive.probe(day, Exchange::Xsge.msg_stem(), None)?);
    let first = format!("{HEAD}{FIRST}");
    let both = format!("{first}{SECOND}");
    fs::write(&original, &both[..both.len() - 4])?;
    sync()?;
    assert_eq!(fs::read_to_string(&file)?, first);
    let mut state = TailState::default();
    let mut rows = vec![];
    let products = ["SN".into()];
    read_tail(&file, day, 0, &products, &mut state, &mut rows)?;
    assert_eq!(rows.len(), 1);
    fs::write(&original, &both)?;
    sync()?;
    sync()?;
    assert_eq!(fs::read_to_string(&file)?, both);
    assert_eq!(last_trad_day(&file)?, Some(day));
    read_tail(&file, day, 0, &products, &mut state, &mut rows)?;
    assert_eq!(rows.len(), 2);
    fs::write(&original, &first)?;
    assert!(sync().is_err());
    fs::write(&original, both.replace("101", "102"))?;
    assert!(sync().is_err());
    assert_eq!(fs::read_to_string(&file)?, both);
    Ok(())
}

#[test]
fn require_exact_partial_content() {
    for (status, range, text) in [
        ("200 OK", "1-3/4", "abc"),
        ("206 Partial Content", "0-2/4", "abc"),
        ("206 Partial Content", "1-3/4", "ab"),
        ("206 Partial Content", "1-3/3", "abc"),
    ] {
        let server = Server::new(move |_, _, _, s| {
            write!(s,"HTTP/1.1 {status}\r\nContent-Range: bytes {range}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",text.len()).unwrap();
        });
        let archive = server.source();
        assert!(archive.range(&archive.base, 1, 4, 4).is_err());
    }
}

#[test]
fn cache_exclusive_and_prunes_only_owned_data() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let a = Archive::new("http://example.invalid/msg/")?;
    fs::write(root.join("unrelated"), "preserve")?;
    assert!(a.lock(root).is_err());
    assert_eq!(fs::read_dir(root)?.count(), 1);
    let sub = root.join("cache");
    let cache = a.lock(&sub)?;
    assert!(a.lock(&sub).is_err());
    let old = sub.join("20261101");
    fs::create_dir(&old)?;
    let path = old.join(Exchange::Xdce.msg_stem());
    fs::write(&path, "")?;
    fs::write(old.join("keep"), "")?;
    cache.prune(parse_day("20261214")?, 16)?;
    assert!(!path.exists() && old.join("keep").exists());
    drop(cache);
    assert!(Archive::new("http://example.invalid/else/")?
        .lock(&sub)
        .is_err());
    Ok(())
}

#[test]
fn friday_night_and_saturday_tail_are_both_required() -> Result<()> {
    for (night, saturday) in [(true, true), (false, true), (true, false)] {
        let server = Server::files(move |path| match path {
            "/" => concat!(
                r#"<a href="20261211/"><a href="20261211_bak/">"#,
                r#"<a href="20261212/"><a href="20261214/"></html>"#,
            )
            .into(),
            "/20261211/" | "/20261214/" => {
                r#"<a href="mdl_21_1_0.csv"><a href="mdl_22_1_0.csv"></html>"#.into()
            }
            "/20261212/" if saturday => r#"<a href="mdl_22_1_0.csv"></html>"#.into(),
            "/20261212/" => "</html>".into(),
            "/20261211/mdl_22_1_0.csv" if night => {
                format!("{HEAD}{FIRST}sn2701,20261214,20261211,23:59:59,2,20,101,5,2\n")
            }
            "/20261211/mdl_22_1_0.csv" => format!("{HEAD}{FIRST}"),
            "/20261212/mdl_22_1_0.csv" => format!(
                "{HEAD}sn2701,20261214,20261212,00:00:00,3,30,101,5,3\n\
                 sn2701,20261214,20261212,02:30:00,4,40,101,5,4\n"
            ),
            "/20261214/mdl_22_1_0.csv" => format!(
                "{HEAD}sn2701,20261214,20261214,09:00:00,5,50,101,5,5\n\
                 sn2701,20261214,20261214,15:00:00,6,60,101,5,6\n"
            ),
            _ => panic!("unexpected request {path}"),
        });
        let archive = server.source();
        let mon = parse_day("20261214")?;
        let catalog = archive.catalog(mon, mon, 16)?;
        assert_eq!(catalog.trading_days(), vec![parse_day("20261211")?, mon]);
        for finalized in [true, false] {
            let plan = archive.plan(&catalog, mon, Exchange::Xsge, finalized);
            assert_eq!(plan.is_ok(), night && saturday);
        }
        assert!(archive.plan(&catalog, mon, Exchange::Xdce, true).is_err());
    }
    Ok(())
}

#[test]
fn reject_bad_marker_or_queue_header() -> Result<()> {
    let server = Server::files(|path| match path {
        "/" => r#"<a href="20261211/"></html>"#.into(),
        "/20261211/" => r#"<a href="mdl_24_7_0.csv"></html>"#.into(),
        _ => format!("{HEAD}{FIRST}"),
    });
    let archive = server.source();
    let day = parse_day("20261211")?;
    assert!(archive.catalog(day, day, 16).is_err());
    assert!(archive
        .probe(day, Exchange::Xdce.msg_queue_stem().unwrap(), None)
        .is_err());
    Ok(())
}

#[test]
#[ignore = "read-only sample from operator-provided MSG_HTTP_URL"]
fn real_archive_sample() -> Result<()> {
    let archive = Archive::new(&std::env::var("MSG_HTTP_URL")?)?;
    let day = parse_day("20261211")?;
    let thursday = parse_day("20261210")?;
    let catalog = archive.catalog(thursday, day, 16)?;
    archive.prepare_day(None, &catalog, thursday)?;
    archive.prepare_day(None, &catalog, day)?;
    let mut remote = archive.probe(day, Exchange::Xsge.msg_stem(), None)?;
    // The 2026-12-11 archive originally ended before Friday evening.
    // If the upstream file has since been repaired, don't require that gap.
    if remote.last.0 == day {
        let monday = parse_day("20261214")?;
        let next = archive.catalog(monday, monday, 16)?;
        for finalized in [true, false] {
            let error = archive
                .plan(&next, monday, Exchange::Xsge, finalized)
                .err()
                .context("accepted a missing Friday night")?;
            ensure!(
                error.to_string().contains("missing night session"),
                "{error:#}"
            );
            eprintln!("rejected gap (finalized={finalized}): {error}");
        }
    }
    let data = archive.range(&remote.url, 0, 1 << 20, remote.size)?;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join(Exchange::Xsge.msg_stem());
    for limit in [1 << 18, 1 << 20] {
        let end = data[..limit].iter().rposition(|b| *b == b'\n').unwrap() + 1;
        remote.end = end as u64;
        remote.tail = data[end - SAMPLE as usize..end].to_vec();
        archive.append(&file, &remote)?;
        assert_eq!(fs::read(&file)?, &data[..end]);
        assert_eq!(last_trad_day(&file)?, Some(day));
        eprintln!("verified {end} bytes");
    }
    Ok(())
}

#[test]
fn next_night_does_not_prove_today_closed() -> Result<()> {
    let day = parse_day("20261211")?;
    let close = NaiveTime::from_hms_opt(14, 59, 0).unwrap();
    for has_close in [true, false] {
        let server = Server::files(move |_| {
            let end = if has_close {
                "sn2701,20261211,20261211,15:00:00,2,20,101,5,2\n"
            } else {
                ""
            };
            let night = "sn2701,20261214,20261211,23:59:59,3,30,101,5,3\n";
            format!("{HEAD}{}{end}{}", FIRST.repeat(1500), night.repeat(2000))
        });
        let result = server
            .source()
            .probe(day, Exchange::Xsge.msg_stem(), Some(close));
        assert_eq!(result.is_ok(), has_close);
    }
    Ok(())
}

#[test]
fn daily_and_live_mirrors_feed_the_existing_readers() -> Result<()> {
    let server = Server::files(|path| {
        if path == "/" {
            return r#"<a href="20261210/"><a href="20261211/"></html>"#.into();
        }
        if path.ends_with('/') {
            let mut links = String::new();
            for e in EXCHANGES {
                for name in std::iter::once(e.msg_stem()).chain(e.msg_queue_stem()) {
                    links.push_str(&format!("<a href=\"{name}\">"));
                }
            }
            return links + "</html>";
        }
        let (date, name) = path[1..].split_once('/').unwrap();
        let queue = name.ends_with("_7_0.csv");
        let header = if queue {
            HEAD.replace("Volume", "BidOrderQty1")
        } else {
            HEAD.into()
        };
        let midnight = name.starts_with("mdl_22");
        let night = midnight || name.starts_with("mdl_23") || name.starts_with("mdl_24");
        let start = if midnight { "00:00:00" } else { "08:59:00" };
        let mut csv = format!(
            "{header}sn2701,{date},{date},{start},1,10,100,5,1\n\
             sn2701,{date},{date},15:15:00,2,20,101,5,2\n"
        );
        if date == "20261210" && night {
            let end = if midnight { "23:59:59" } else { "23:00:00" };
            csv.push_str(&format!("sn2701,20261211,{date},{end},3,30,101,5,3\n"));
        }
        csv
    });
    let archive = server.source();
    let day = parse_day("20261211")?;
    let root = tempfile::tempdir()?;
    let daily = root.path().join("daily");
    let cache = archive.lock(&daily)?;
    let catalog = archive.catalog(day, day, 16)?;
    archive.prepare_day(Some(&cache), &catalog, day)?;
    let live = Refresh::new(archive.base.as_str(), &root.path().join("live"), day, 16)?;
    for exchange in EXCHANGES {
        let files =
            super::super::source_files_for_day(exchange, day, None, Some(&daily), None, 16)?;
        assert_eq!(files.len(), 2);
        let queues =
            super::super::source_queue_files_for_day(exchange, day, None, Some(&daily), None, 16)?;
        assert_eq!(queues.len(), if exchange.has_order_queue() { 2 } else { 0 });
        let verified = live.sync(exchange)?;
        assert_eq!(verified.day, day);
        assert_eq!(last_trad_day(verified.paths.last().unwrap())?, Some(day));
        assert_eq!(
            fs::read(verified.paths.last().unwrap())?,
            fs::read(&files.last().unwrap().path)?
        );
    }
    Ok(())
}
