//! Real managers in one process, each with its own data folder and port, talking over the ManagerPeer gRPC service
//! with mutual TLS: they join one Raft cluster by token, every change reaches all of them from any of them, and when
//! the leader goes the others elect a new one and carry on.

use std::sync::Arc;
use std::time::Duration;

use freightdock_manager::state::Entry;
use freightdock_manager::{Config, Join, Manager, now_ms};
use freightdock_proto::token::JoinToken;

struct Running {
    m: Arc<Manager>,
    server: tokio::task::JoinHandle<()>,
    addr: String,
    _dir: tempfile::TempDir,
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// A manager: a new cluster's first, or joining through another manager with a manager join token.
async fn start(join: Option<(&str, String)>) -> Running {
    start_in(tempfile::tempdir().unwrap(), join).await
}

async fn start_in(dir: tempfile::TempDir, join: Option<(&str, String)>) -> Running {
    start_at(dir, free_port(), join).await
}

/// A manager on `port` with the data in `dir`: as it comes back after a stop, at the same address.
async fn start_at(dir: tempfile::TempDir, port: u16, join: Option<(&str, String)>) -> Running {
    let addr = format!("127.0.0.1:{port}");
    let join = join.map(|(a, token)| Join { addr: a.to_string(), token });
    let config = Config { data_dir: dir.path().into(), bind: addr.parse().unwrap(), api_bind: None, api_tls_bind: None, advertise: vec![addr.clone()], thresholds: Default::default(), bootstrap: join.is_none(), join: join.clone(), local_worker_token: None, fencing: Default::default() };
    let m = Manager::open(&config).await.unwrap();
    let l = tokio::net::TcpListener::bind(config.bind).await.unwrap();
    let server = tokio::spawn({
        let m = m.clone();
        async move {
            let _ = freightdock_manager::serve_workers(m, l).await;
        }
    });
    if let Some(j) = join {
        tokio::spawn(m.clone().become_voter(j.addr));
    }
    Running { m, server, addr, _dir: dir }
}

/// A join token for a manager (`for_manager`) or a worker, issued through `m`.
async fn issue(m: &Manager, for_manager: bool) -> String {
    let t = JoinToken { ca_sha256: m.ca.fingerprint(), secret: hex::encode(rand::random::<[u8; 32]>()) };
    m.store.propose(Entry::JoinTokenIssued { secret_hash: t.secret_hash(), expires_at: now_ms() + 60_000, at: now_ms(), for_manager }).await.unwrap();
    if for_manager { t.to_manager_string() } else { t.to_string() }
}

async fn until(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..150 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {what}");
}

/// Stops a manager as a crash would, for good: its data folder and port, to start it again.
async fn stop(r: Running) -> (tempfile::TempDir, u16) {
    r.m.store.shutdown().await;
    r.server.abort();
    let _ = r.server.await;
    let port = r.addr.rsplit(':').next().unwrap().parse().unwrap();
    (r._dir, port)
}

/// A ManagerPeer client that shows the certificate of manager `raft_id` (any manager can make one: each holds the CA).
fn as_manager(via: &Manager, raft_id: u64, addr: &str) -> freightdock_proto::v1::manager_peer_client::ManagerPeerClient<tonic::transport::Channel> {
    let ca = via.ca.clone();
    let rotating = freightdock_manager::tls::Rotating::new(move || ca.manager_client_identity(raft_id), freightdock_manager::tls::RENEW_AFTER).unwrap();
    let tls = freightdock_manager::tls::peer_client_config(&via.ca, rotating).unwrap();
    freightdock_proto::v1::manager_peer_client::ManagerPeerClient::new(freightdock_manager::tls::peer_channel(addr, tls).unwrap())
}

/// Three managers, a leader among them, every one a voter on every one.
async fn three() -> (Running, Running, Running) {
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    let c = start(Some((&b.addr, issue(&a.m, true).await))).await;
    until("three voters on every manager", || [&a, &b, &c].iter().all(|x| x.m.store.voters().len() == 3)).await;
    (a, b, c)
}

fn token(hash: &str) -> Entry {
    Entry::JoinTokenIssued { secret_hash: hash.into(), expires_at: now_ms() + 60_000, at: now_ms(), for_manager: false }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_managers_join_replicate_and_survive_the_leader() {
    let a = start(None).await;
    // b joins through the leader; c through b, a follower, so its join and its voter request are forwarded.
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    let c = start(Some((&b.addr, issue(&a.m, true).await))).await;
    let all = [&a, &b, &c];
    let ids: Vec<u64> = all.iter().map(|x| x.m.store.id).collect();
    until("three voters on every manager", || all.iter().all(|x| {
        let mut v = x.m.store.voters();
        v.sort();
        let mut want = ids.clone();
        want.sort();
        v == want
    }))
    .await;
    assert_eq!(c.m.ca.fingerprint(), a.m.ca.fingerprint(), "the joiner got the cluster's CA");
    assert!(all.iter().all(|x| x.m.store.read(|s| s.cluster_id.is_some())), "the cluster id reached the joiners");
    assert_eq!(c.m.managers().len(), 3, "workers are told of every manager: {:?}", c.m.managers());
    assert_eq!(c.m.managers()[0], c.addr, "this manager first");

    // A change proposed on a follower is forwarded to the leader and reaches all three.
    let follower = all.iter().find(|x| !x.m.store.is_leader()).unwrap();
    follower.m.store.propose(token("one")).await.unwrap();
    until("the change everywhere", || all.iter().all(|x| x.m.store.read(|s| s.join_tokens.contains_key("one")))).await;

    // The leader goes away.
    let gone = all.iter().position(|x| x.m.store.is_leader()).unwrap();
    all[gone].m.store.shutdown().await;
    all[gone].server.abort();
    let rest: Vec<&&Running> = all.iter().enumerate().filter(|(i, _)| *i != gone).map(|(_, x)| x).collect();
    until("a new leader", || rest.iter().any(|x| x.m.store.is_leader())).await;
    // Through the one that does not lead, so this goes through forwarding to the new leader.
    let other = rest.iter().find(|x| !x.m.store.is_leader()).unwrap();
    other.m.store.propose(token("two")).await.unwrap();
    until("the second change on both", || rest.iter().all(|x| x.m.store.read(|s| s.join_tokens.contains_key("two")))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spent_or_worker_token_makes_no_manager() {
    use freightdock_proto::v1::{JoinRequest, manager_peer_client::ManagerPeerClient};
    let a = start(None).await;
    let join = |token: String| {
        let addr = a.addr.clone();
        let pin = a.m.ca.fingerprint();
        async move {
            let ch = freightdock_manager::tls::peer_channel(&addr, freightdock_manager::tls::pinned_client_config(&pin).unwrap()).unwrap();
            ManagerPeerClient::new(ch).join(JoinRequest { join_token: token, raft_id: 77, addr: "127.0.0.1:1".into() }).await
        }
    };
    // A worker's token, even turned into a manager token's shape, is refused.
    let worker = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    let err = join(worker.to_manager_string()).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err:?}");

    let token = issue(&a.m, true).await;
    let ok = join(token.clone()).await.unwrap().into_inner();
    assert_eq!(ok.ca_pem, a.m.ca.cert_pem);
    assert!(ok.ca_key_pem.contains("PRIVATE KEY"));
    let err = join(token).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "a token is good once: {err:?}");
}

#[tokio::test]
async fn a_worker_certificate_opens_nothing_between_managers() {
    use freightdock_manager::ca::ServerIdentity;
    use freightdock_proto::v1::{RaftRequest, RaftRpc, manager_peer_client::ManagerPeerClient};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, pem::PemObject};

    let a = start(None).await;
    let key = rcgen::KeyPair::generate().unwrap();
    let csr = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap().serialize_request(&key).unwrap().pem().unwrap();
    let (pem, _) = a.m.ca.sign_worker(&csr, "6f1c7c2e-0000-4000-8000-000000000000").unwrap();
    let worker = ServerIdentity { chain: vec![CertificateDer::from_pem_slice(pem.as_bytes()).unwrap()], key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())) };
    let rotating = freightdock_manager::tls::Rotating::new(move || Ok(ServerIdentity { chain: worker.chain.clone(), key: worker.key.clone_key() }), freightdock_manager::tls::RENEW_AFTER).unwrap();
    let tls = freightdock_manager::tls::peer_client_config(&a.m.ca, rotating).unwrap();
    let mut client = ManagerPeerClient::new(freightdock_manager::tls::peer_channel(&a.addr, tls).unwrap());
    let err = client.raft(RaftRequest { target: a.m.store.id, rpc: RaftRpc::Vote as i32, payload: b"{}".to_vec() }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_quorum_changes_fail_fast_and_reads_still_answer() {
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    until("both with the majority", || a.m.store.in_quorum() && b.m.store.in_quorum()).await;
    a.m.store.propose(token("before")).await.unwrap();
    until("the change on b", || b.m.store.read(|s| s.join_tokens.contains_key("before"))).await;

    // Two voters, one gone: no quorum left, whichever of them led.
    b.m.store.shutdown().await;
    b.server.abort();
    let started = std::time::Instant::now();
    let r = a.m.store.propose(token("after")).await;
    assert!(matches!(r, Err(freightdock_manager::store::ProposeError::Unavailable(_))), "{r:?}");
    assert!(started.elapsed() < Duration::from_secs(12), "failed in {:?}", started.elapsed());
    assert!(a.m.store.read(|s| s.join_tokens.contains_key("before")), "reads still answer");
    until("a out of the majority", || !a.m.store.in_quorum()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_command_made_on_one_manager_reaches_its_worker_on_another() {
    use freightdock_manager::state::{CommandRecord, CommandStatus, Op};
    use freightdock_proto::v1::manager_message::Body;
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();

    // The worker is connected to b; the command is made through a.
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    b.m.sessions.open("n1", tx, "test".into(), None);
    let now = now_ms();
    let c = CommandRecord { id: "c1".into(), node_id: "n1".into(), op: Op::Ping, config_version: 0, created_at: now, deadline: now + 60_000, status: CommandStatus::Pending, message: String::new(), result_json: String::new(), updated_at: now };
    a.m.store.propose(Entry::CommandCreated { command: c }).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("delivered by b").unwrap().unwrap();
    assert!(matches!(got.body, Some(Body::Command(ref c)) if c.command_id == "c1"), "{got:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_heard_by_one_manager_is_healthy_on_all() {
    use freightdock_manager::sessions::Health;
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    assert_eq!(a.m.sessions.liveness("n1").health, Health::Unreachable);

    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    b.m.sessions.open("n1", tx, "192.0.2.5:4000".into(), None);
    a.m.gather_heard().await;
    let l = a.m.sessions.liveness("n1");
    assert_eq!(l.health, Health::Healthy, "{l:?}");
    assert_eq!(l.via.as_deref(), Some(b.addr.as_str()), "and a says who hears it");
    assert_eq!(l.peer.as_deref(), Some("192.0.2.5:4000"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_manager_leaves_a_token_for_the_worker_on_its_own_node() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local-worker.token");
    let addr = format!("127.0.0.1:{}", free_port());
    let config = Config { data_dir: dir.path().join("data"), bind: addr.parse().unwrap(), api_bind: None, api_tls_bind: None, advertise: vec![addr], thresholds: Default::default(), bootstrap: true, join: None, local_worker_token: Some(path.clone()), fencing: Default::default() };
    let m = Manager::open(&config).await.unwrap();
    m.local_worker_token().await;
    let t = JoinToken::parse(&std::fs::read_to_string(&path).unwrap()).expect("a worker's join token");
    assert_eq!(t.ca_sha256, m.ca.fingerprint());
    let kept = m.store.read(|s| s.join_tokens.get(&t.secret_hash()).cloned()).expect("the cluster knows it");
    assert!(!kept.for_manager);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }
    // Once there, it is left alone.
    m.local_worker_token().await;
    assert_eq!(JoinToken::parse(&std::fs::read_to_string(&path).unwrap()), Some(t));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stack_deployed_on_one_manager_is_reconciled_by_the_worker_s_manager() {
    use freightdock_manager::state::CommandStatus;
    use freightdock_proto::v1::manager_message::Body;
    use freightdock_proto::v1::{WorkloadReport, WorkloadState};
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();

    // n1 is connected to b and runs nothing yet.
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let g = b.m.sessions.open("n1", tx, "test".into(), Some(WorkloadReport::default()));
    let parsed = freightdock_manager::compose::parse("services:\n  web:\n    image: nginx:alpine\n").unwrap();
    let placements = [("app.web.1".to_string(), "n1".to_string())].into();
    a.m.store.propose(Entry::StackDeployed { name: "app".into(), compose: String::new(), services: parsed.services, placements, at: now_ms(), nodes: vec![], exposures: None, volumes: Default::default(), options: Default::default(), stopped: false }).await.unwrap();
    until("the stack on b", || b.m.store.read(|s| s.workloads.contains_key("app.web.1"))).await;

    a.m.reconcile().await;
    assert!(tokio::time::timeout(Duration::from_millis(300), rx.recv()).await.is_err(), "a does not reconcile a worker it does not hold");
    b.m.reconcile().await;
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("a run").unwrap().unwrap();
    let Some(Body::Command(c)) = got.body else { panic!("{got:?}") };
    let Some(freightdock_proto::v1::command::Op::RunContainer(r)) = &c.op else { panic!("{c:?}") };
    assert_eq!((r.workload_id.as_str(), r.image.as_str()), ("app.web.1", "nginx:alpine"));

    // While it runs, nothing more; once done and reported running, still nothing.
    b.m.reconcile().await;
    assert!(tokio::time::timeout(Duration::from_millis(300), rx.recv()).await.is_err(), "one command at a time");
    let done = Entry::CommandStatus { command_id: c.command_id.clone(), status: CommandStatus::Succeeded, message: "running".into(), result_json: String::new(), at: now_ms() };
    b.m.store.propose(done).await.unwrap();
    until("the end on b", || b.m.store.read(|s| s.busy_workloads().is_empty())).await;
    b.m.sessions.command_ended("n1", g);
    let up = WorkloadReport { workloads: vec![WorkloadState { workload_id: "app.web.1".into(), state: "running".into(), generation: r.generation, ..Default::default() }] };
    b.m.sessions.heard("n1", g, None, Some(up.clone()));
    b.m.reconcile().await;
    assert!(tokio::time::timeout(Duration::from_millis(300), rx.recv()).await.is_err(), "as wanted");

    // The stack goes: its container is removed.
    a.m.store.propose(Entry::StackRemoved { name: "app".into(), at: now_ms() }).await.unwrap();
    until("gone on b", || b.m.store.read(|s| s.stacks.is_empty())).await;
    b.m.reconcile().await;
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("a remove").unwrap().unwrap();
    assert!(matches!(got.body, Some(Body::Command(ref c)) if matches!(c.op, Some(freightdock_proto::v1::command::Op::RemoveContainer(_)))), "{got:?}");
}

/// One HTTP/1.1 request over TLS, checked against the cluster CA for the managers' name: (status, body).
async fn https(m: &Manager, addr: &str, method: &str, path: &str, token: Option<&str>) -> (u16, String) {
    https_with(m, addr, method, path, token, "{}").await
}

async fn https_with(m: &Manager, addr: &str, method: &str, path: &str, token: Option<&str>, body: &str) -> (u16, String) {
    let (s, b) = https_bytes(m, addr, method, path, token, body).await;
    (s, String::from_utf8_lossy(&b).into_owned())
}

/// As `https_with`, the body as bytes (a backup is not text).
async fn https_bytes(m: &Manager, addr: &str, method: &str, path: &str, token: Option<&str>, body: &str) -> (u16, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut roots = rustls::RootCertStore::empty();
    roots.add(m.ca.cert_der.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap().with_root_certificates(roots).with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from(freightdock_proto::MANAGER_SERVER_NAME).unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(Arc::new(cfg)).connect(name, tcp).await.unwrap();
    let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    tls.write_all(format!("{method} {path} HTTP/1.1\r\nHost: m\r\n{auth}Content-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = tls.read_to_end(&mut out).await;
    let end = out.windows(4).position(|w| w == b"\r\n\r\n").map_or(out.len(), |i| i + 4);
    let head = String::from_utf8_lossy(&out[..end]);
    let status = head.split(' ').nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    (status, out[end..].to_vec())
}

#[tokio::test]
async fn the_api_over_tls_takes_api_tokens_by_role() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let read = format!("{}{}", freightdock_manager::admin::API_TOKEN_PREFIX, "ab".repeat(32));
    let e = Entry::ApiTokenIssued { id: "t1".into(), name: "ui".into(), role: freightdock_manager::state::ApiRole::Read, secret_hash: freightdock_proto::sha256_hex(&read), at: now_ms() };
    a.m.store.propose(e).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    assert_eq!(https(&a.m, &addr, "GET", "/v1/health", None).await.0, 200);
    let (s, ca) = https(&a.m, &addr, "GET", "/v1/ca", None).await;
    assert!(s == 200 && ca.contains("BEGIN CERTIFICATE"), "the CA's certificate is public");
    assert_eq!(https(&a.m, &addr, "GET", "/v1/nodes", None).await.0, 401);
    assert_eq!(https(&a.m, &addr, "GET", "/v1/nodes", Some("FDAT1-nope")).await.0, 401);
    assert_eq!(https(&a.m, &addr, "GET", "/v1/nodes", Some(&read)).await.0, 200);
    assert_eq!(https(&a.m, &addr, "POST", "/v1/join-tokens", Some(&read)).await.0, 403, "a read token only reads");
    let (s, b) = https(&a.m, &addr, "POST", "/v1/api-tokens", Some(&a.m.admin_token)).await;
    assert_eq!(s, 422, "a name is needed: {b}");

    // The UI's database: admin only, one writer, a big snapshot taken.
    let admin = Some(a.m.admin_token.as_str());
    assert_eq!(https(&a.m, &addr, "GET", "/v1/ui-db", Some(&read)).await.0, 403, "it holds the UI's users and secrets");
    let big = "x".repeat(5 << 20);
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/ui-db/snapshot", admin, &format!(r#"{{"head":0,"data":"{big}"}}"#)).await.0, 204);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/ui-db/changes", admin, r#"{"seq":1,"data":"c1"}"#).await.0, 204);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/ui-db/changes", admin, r#"{"seq":1,"data":"other"}"#).await.0, 409);
    let (s, b) = https(&a.m, &addr, "GET", "/v1/ui-db?after=0", admin).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((s, v["head"].as_u64(), v["changes"][0]["data"].as_str(), v.get("snapshot")), (200, Some(1), Some("c1"), None));
    let (_, b) = https(&a.m, &addr, "GET", "/v1/ui-db", admin).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!(v["snapshot"].as_str().map(str::len), Some(5 << 20));
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ui_is_the_managers_own_stack_and_only_its_command_carries_the_token() {
    use freightdock_manager::state::NodeReport;
    use freightdock_manager::ui;
    use freightdock_proto::v1::manager_message::Body;
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();
    a.m.store.propose(Entry::NodeReported { node_id: "n1".into(), report: NodeReport { docker: true, ..Default::default() }, at: now_ms() }).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    a.m.sessions.open("n1", tx, "192.0.2.7:50000".into(), Some(Default::default()));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    let (s, b) = https(&a.m, &addr, "GET", "/v1/nodes/n1", admin).await;
    assert!(s == 200 && b.contains(r#""containers":[]"#), "a node's containers as it reports them: {b}");
    let (s, b) = https(&a.m, &addr, "GET", "/v1/ui", admin).await;
    assert_eq!(s, 200, "{b}");
    assert!(b.contains(r#""enabled":false"#), "{b}");
    let compose = r#"{"name":"freightdock","compose":"services:\n  web:\n    image: nginx\n"}"#;
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/stacks", admin, compose).await.0, 400, "the name is the managers'");
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/ui", admin, r#"{"image":""}"#).await.0, 400);
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/ui", admin, r#"{"image":"freightdock:test"}"#).await;
    assert!(s == 409 && b.contains("floating add"), "no pool: the UI would be reachable nowhere, so refused: {s} {b}");
    a.m.store.propose(Entry::FloatingAdded { address: "192.0.2.10".into(), at: now_ms() }).await.unwrap();

    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/ui", admin, r#"{"image":"freightdock:test"}"#).await;
    assert_eq!(s, 201, "{b}");
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((v["enabled"].as_bool(), v["image"].as_str(), v["address"].as_str(), v["port"].as_u64()), (Some(true), Some("freightdock:test"), Some("192.0.2.10"), Some(443)), "on the pool");
    let (w, kept) = a.m.store.read(|s| (s.workloads.get(ui::WORKLOAD).cloned(), s.api_tokens.get(ui::TOKEN_ID).cloned()));
    let w = w.expect("its workload");
    assert_eq!(w.node_id.as_deref(), Some("n1"));
    assert!(w.spec.env.values().all(|v| v.starts_with("@freightdock:")), "no secret in the state");
    let token = ui::token(&a.m.ca.key_pem());
    assert_eq!(kept.expect("its API token").secret_hash, freightdock_proto::sha256_hex(&token));
    assert_eq!(https(&a.m, &addr, "GET", "/v1/nodes", Some(&token)).await.0, 200, "the token works");
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/ui", admin, r#"{"image":"freightdock:test2"}"#).await.0, 200, "again: a new image");
    assert_eq!(https(&a.m, &addr, "DELETE", "/v1/stacks/freightdock", admin).await.0, 400);

    // The run that reaches the worker has them filled.
    a.m.reconcile().await;
    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("a run").unwrap().unwrap();
    let Some(Body::Command(c)) = got.body else { panic!("{got:?}") };
    let Some(freightdock_proto::v1::command::Op::RunContainer(r)) = &c.op else { panic!("{c:?}") };
    assert_eq!(r.image, "freightdock:test2");
    assert_eq!(r.env.get("FREIGHTDOCK_CLUSTER_TOKEN"), Some(&token));
    assert!(r.env["FREIGHTDOCK_CLUSTER_CA"].contains("BEGIN CERTIFICATE"));
    assert_eq!(r.env["FREIGHTDOCK_CLUSTER_API"], "https://127.0.0.1:7452");
    assert_eq!(r.env["FREIGHTDOCK_TLS_NAMES"], "127.0.0.1,192.0.2.10", "its certificate names its pool address");
    assert!(r.ports.is_empty(), "nothing published on the node");

    // Off: the stack and the token go.
    assert_eq!(https(&a.m, &addr, "DELETE", "/v1/ui", admin).await.0, 204);
    assert!(a.m.store.read(|s| !s.stacks.contains_key(ui::STACK) && !s.api_tokens.contains_key(ui::TOKEN_ID)));
    assert_eq!(https(&a.m, &addr, "GET", "/v1/nodes", Some(&token)).await.0, 401);
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_is_sent_its_network_when_it_connects_and_when_it_changes() {
    use freightdock_manager::state::NodeReport;
    use freightdock_proto::v1::manager_message::Body;
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    for (n, key) in [("n1", "K1"), ("n2", "K2")] {
        let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
        a.m.store.propose(Entry::NodeEnrolled { node_id: n.into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: format!("c{n}"), at: now_ms() }).await.unwrap();
        a.m.store.propose(Entry::NodeReported { node_id: n.into(), report: NodeReport { wg_public_key: key.into(), docker: true, ..Default::default() }, at: now_ms() }).await.unwrap();
    }
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    a.m.sessions.open("n1", tx, "192.0.2.1:40000".into(), None);
    let (tx2, _rx2) = tokio::sync::mpsc::channel(8);
    a.m.sessions.open("n2", tx2, "192.0.2.2:40000".into(), None);
    let network = |rx: &mut tokio::sync::mpsc::Receiver<_>| match rx.try_recv() {
        Ok(Ok(freightdock_proto::v1::ManagerMessage { body: Some(Body::Network(n)) })) => Some(n),
        _ => None,
    };

    a.m.push_network();
    let n = network(&mut rx).expect("sent once connected");
    assert_eq!((n.peers.len(), n.peers[0].endpoint.as_str()), (1, "192.0.2.2:51820"));
    a.m.push_network();
    assert!(network(&mut rx).is_none(), "nothing new, nothing sent");

    let parsed = freightdock_manager::compose::parse("services:\n  web:\n    image: nginx\n").unwrap();
    a.m.store.propose(Entry::StackDeployed { name: "app".into(), compose: String::new(), services: parsed.services, placements: [("app.web.1".to_string(), "n2".to_string())].into(), at: now_ms(), nodes: vec![], exposures: None, volumes: Default::default(), options: Default::default(), stopped: false }).await.unwrap();
    a.m.push_network();
    let n = network(&mut rx).expect("a workload on n2: a route to it");
    assert_eq!(n.peers[0].addresses, vec!["10.240.0.2/32".to_string(), "10.240.1.2/32".to_string()], "n2's own address and its workload's");
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_floating_address_is_added_given_to_a_healthy_worker_and_taken_back() {
    use freightdock_manager::state::NodeReport;
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c1".into(), at: now_ms() }).await.unwrap();
    a.m.store.propose(Entry::NodeReported { node_id: "n1".into(), report: NodeReport { docker: true, ..Default::default() }, at: now_ms() }).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"192.0.2.10"}"#).await.0, 201);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"192.0.2.10"}"#).await.0, 409);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"10.240.0.9"}"#).await.0, 400, "the cluster's own range");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"192.0.2.20-22"}"#).await;
    assert_eq!((s, serde_json::from_str::<serde_json::Value>(&b).unwrap()["added"].as_u64()), (201, Some(3)), "a range: {b}");
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"192.0.2.0/30"}"#).await.0, 201, "a prefix, .20 to .22 left as they are");
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"10.0.0.0/16"}"#).await.0, 400, "too big");
    let (_, b) = https(&a.m, &addr, "GET", "/v1/floating", admin).await;
    assert_eq!(serde_json::from_str::<serde_json::Value>(&b).unwrap().as_array().map(Vec::len), Some(6), "{b}");
    for x in ["192.0.2.1", "192.0.2.2", "192.0.2.20", "192.0.2.21", "192.0.2.22"] {
        assert_eq!(https(&a.m, &addr, "DELETE", &format!("/v1/floating/{x}"), admin).await.0, 204);
    }

    a.m.float_round().await;
    let (_, b) = https(&a.m, &addr, "GET", "/v1/floating", admin).await;
    assert_eq!(serde_json::from_str::<serde_json::Value>(&b).unwrap()[0]["holder"], serde_json::Value::Null, "n1 is not heard: nobody takes it");
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    a.m.sessions.open("n1", tx, "192.0.2.1:40000".into(), None);
    a.m.float_round().await;
    let (s, b) = https(&a.m, &addr, "GET", "/v1/floating", admin).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((s, v[0]["address"].as_str(), v[0]["holder"].as_str()), (200, Some("192.0.2.10"), Some("n1")), "{b}");

    assert_eq!(https(&a.m, &addr, "DELETE", "/v1/floating/192.0.2.10", admin).await.0, 204);
    assert_eq!(https(&a.m, &addr, "DELETE", "/v1/floating/192.0.2.10", admin).await.0, 404);
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stack_s_exposures_are_set_shown_with_the_stack_and_on_their_pool_address() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c1".into(), at: now_ms() }).await.unwrap();
    let parsed = freightdock_manager::compose::parse("services:\n  web:\n    image: nginx\n").unwrap();
    a.m.store.propose(Entry::StackDeployed { name: "app".into(), compose: String::new(), services: parsed.services, placements: [("app.web.1".to_string(), "n1".to_string())].into(), at: now_ms(), nodes: vec![], exposures: None, volumes: Default::default(), options: Default::default(), stopped: false }).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/floating", admin, r#"{"address":"192.0.2.10"}"#).await.0, 201);
    let body = |port: u16, service: &str| format!(r#"{{"exposures":[{{"service":"{service}","container_port":80,"protocol":"tcp","address":"192.0.2.10","port":{port}}}]}}"#);
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/stacks/app/exposures", admin, &body(443, "web")).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((s, v["exposures"][0]["port"].as_u64()), (200, Some(443)), "{b}");
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/stacks/app/exposures", admin, &body(22, "web")).await.0, 400, "the host's own port");
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/stacks/nope/exposures", admin, &body(443, "web")).await.0, 404);
    let (_, b) = https(&a.m, &addr, "GET", "/v1/stacks/app", admin).await;
    assert_eq!(serde_json::from_str::<serde_json::Value>(&b).unwrap()["exposures"][0]["address"].as_str(), Some("192.0.2.10"), "{b}");
    let (_, b) = https(&a.m, &addr, "GET", "/v1/floating", admin).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((v[0]["exposures"][0]["stack"].as_str(), v[0]["exposures"][0]["port"].as_u64()), (Some("app"), Some(443)), "{b}");
    assert_eq!(https(&a.m, &addr, "DELETE", "/v1/floating/192.0.2.10", admin).await.0, 409, "in use");
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/stacks/app/exposures", admin, r#"{"exposures":[]}"#).await.0, 200);
    assert_eq!(https(&a.m, &addr, "DELETE", "/v1/floating/192.0.2.10", admin).await.0, 204);
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compose_file_is_checked_before_it_is_deployed_on_the_nodes_chosen_for_it() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "w1".into(), secret_hash: t.secret_hash(), cert_sha256: "c1".into(), at: now_ms() }).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    let compose = r#"services:\n  web:\n    image: nginx\n    ports: [\"8080:80\"]\n  db:\n    image: postgres\n"#;
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{compose}","nodes":["w1"]}}"#)).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!(s, 200, "{b}");
    assert_eq!((v["services"]["web"]["ports"][0]["host_port"].as_u64(), v["services"]["web"]["ports"][0]["container_port"].as_u64()), (Some(8080), Some(80)), "the ports it asks for, to expose on the pool");
    assert!(v["services"]["db"]["ports"].as_array().unwrap().is_empty());
    assert_eq!(v["host_mounts"], serde_json::json!([]), "nothing of the node's own");
    let binds = r#"services:\n  web:\n    image: nginx\n    volumes: [\"/srv/site:/usr/share/nginx/html:ro\", \"cache:/cache\", {type: bind, source: /, target: /host}]\n"#;
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{binds}"}}"#)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&b).unwrap()["host_mounts"], serde_json::json!(["/", "/srv/site"]), "the node's paths it mounts, for the UI to hold to Stack.HostMount");
    assert_eq!(v["nodes"], serde_json::json!(["n1"]), "a node by its hostname too");
    assert!(v["unplaced"].as_str().unwrap().contains("none of the nodes chosen"), "{b}");
    assert!(a.m.store.read(|s| s.stacks.is_empty()), "a check deploys nothing");
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, r#"{"name":"app","compose":"services: ["}"#).await.0, 400);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{compose}","nodes":["nope"]}}"#)).await.0, 400, "no such node");
    // Two nodes of one hostname: told apart by their `name` label.
    let t2 = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n2".into(), hostname: "w1".into(), secret_hash: t2.secret_hash(), cert_sha256: "c2".into(), at: now_ms() }).await.unwrap();
    a.m.store.propose(Entry::NodeLabelsSet { node_id: "n2".into(), labels: [("name".to_string(), "edge".to_string())].into(), at: now_ms() }).await.unwrap();
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{compose}","nodes":["w1"]}}"#)).await.0, 400, "a hostname two nodes have names neither");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{compose}","nodes":["edge"]}}"#)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&b).unwrap()["nodes"], serde_json::json!(["n2"]), "a node by its name label");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stacks", admin, &format!(r#"{{"name":"app","compose":"{compose}","nodes":["n1"]}}"#)).await;
    assert_eq!(s, 409, "n1 is not connected: {b}");
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deploy_s_description_env_selector_mode_and_names_are_kept_with_the_stack() {
    use freightdock_manager::state::NodeReport;
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();
    a.m.store.propose(Entry::NodeReported { node_id: "n1".into(), report: NodeReport { docker: true, ..Default::default() }, at: now_ms() }).await.unwrap();
    a.m.store.propose(Entry::NodeLabelsSet { node_id: "n1".into(), labels: [("zone".to_string(), "a".to_string())].into(), at: now_ms() }).await.unwrap();
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    a.m.sessions.open("n1", tx, "192.0.2.7:50000".into(), Some(Default::default()));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    let compose = r#"services:\n  db:\n    image: \"postgres:${TAG}\"\n    environment: [PASSWORD]\n"#;
    let body = |extra: &str| format!(r#"{{"name":"shop","compose":"{compose}"{extra}}}"#);

    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &body(r#","names":{"web":"x"}"#)).await;
    assert!(s == 400 && b.contains("no service web"), "{s} {b}");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stacks", admin, &body(r#","selector":["zone=b"]"#)).await;
    assert_eq!(s, 409, "no node has zone=b: {b}");
    let all = r#","description":"The shop's database","env":"TAG=16\nPASSWORD=s3cret\n","selector":["zone=a"],"mode":{"kind":"pinned"},"names":{"db":"shop-db"}"#;
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stacks", admin, &body(all)).await;
    assert_eq!(s, 201, "{b}");
    let (svc, w) = a.m.store.read(|s| (s.stacks["shop"].services["db"].clone(), s.workloads["shop.db.1"].clone()));
    assert_eq!((svc.image.as_str(), svc.env["PASSWORD"].as_str(), svc.name.as_str(), svc.ha), ("postgres:16", "s3cret", "shop-db", false));
    assert!(svc.placement.constraints.iter().any(|c| c.to_string() == "node.labels.zone==a"));
    assert_eq!(w.container_name(), "shop-db");

    let (_, b) = https(&a.m, &addr, "GET", "/v1/stacks", admin).await;
    let list: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!(list[0]["description"], "The shop's database");
    assert_eq!(list[0]["id"], 100, "the first stack's id");
    let (s, b) = https(&a.m, &addr, "GET", "/v1/stacks/100", admin).await;
    assert_eq!((s, serde_json::from_str::<serde_json::Value>(&b).unwrap()["name"].clone()), (200, serde_json::json!("shop")), "found by its id too");
    assert_eq!(list[0]["options"]["mode"]["kind"], "pinned");
    assert!(list[0]["options"].get("env").is_none(), "the env file only in the detail: {}", list[0]["options"]);
    let (_, b) = https(&a.m, &addr, "GET", "/v1/stacks/shop", admin).await;
    let one: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((one["options"]["env"].as_str(), one["options"]["names"]["db"].as_str(), one["options"]["selector"][0].as_str()), (Some("TAG=16\nPASSWORD=s3cret\n"), Some("shop-db"), Some("node.labels.zone==a")));

    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stacks", admin, &body("")).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(a.m.store.read(|s| (s.stacks["shop"].options.description.clone(), s.stacks["shop"].services["db"].image.clone())), ("The shop's database".to_string(), "postgres:16".to_string()), "left out: as they were");
    let (s, _) = https_with(&a.m, &addr, "POST", "/v1/stacks", admin, &body(r#","mode":null,"description":"""#)).await;
    assert_eq!(s, 200);
    assert_eq!(a.m.store.read(|s| (s.stacks["shop"].options.mode.clone(), s.stacks["shop"].services["db"].ha, s.stacks["shop"].options.description.is_empty())), (None, true, true), "null: as the file says");
    a.server.abort();
}

#[tokio::test]
async fn storage_is_given_to_the_cluster_and_a_stack_keeps_its_volumes_on_it() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/storage", admin, r#"{"name":"nas","driver":"nfs","source":"192.0.2.50:/export/fd","options":"vers=4.2"}"#).await;
    assert_eq!(s, 201, "{b}");
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/storage", admin, r#"{"name":"bad","driver":"path","source":"relative"}"#).await.0, 400);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/storage", admin, r#"{"name":"nas","driver":"path","source":"/mnt/x"}"#).await.0, 409, "taken");
    let (s, b) = https_with(&a.m, &addr, "GET", "/v1/storage", admin, "").await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!(s, 200, "{b}");
    assert_eq!((v[0]["name"].as_str(), v[0]["driver"].as_str(), v[0]["capabilities"]["write_revocation"].as_bool()), (Some("nas"), Some("nfs"), Some(true)), "{b}");
    let compose = r#"services:\n  db:\n    image: postgres\n    volumes: [\"pg:/var/lib/pg\"]\nvolumes:\n  pg:\n    x-freightdock: {storage: STORE}\n"#;
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{}"}}"#, compose.replace("STORE", "nope"))).await;
    assert!(s == 400 && b.contains("no storage named"), "{s} {b}");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/stack-check", admin, &format!(r#"{{"name":"app","compose":"{}"}}"#, compose.replace("STORE", "nas"))).await;
    let v: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert_eq!((s, v["volumes"]["pg"]["storage"].as_str(), v["volumes"]["pg"]["access"].as_str()), (200, Some("nas"), Some("one")), "{b}");
    let p = freightdock_manager::compose::parse("services:\n  db:\n    image: postgres\n    volumes: [pg:/var/lib/pg]\nvolumes:\n  pg:\n    x-freightdock: {storage: nas}\n").unwrap();
    a.m.store.propose(Entry::StackDeployed { name: "app".into(), compose: String::new(), services: p.services, placements: Default::default(), at: now_ms(), nodes: vec![], exposures: None, volumes: p.volumes, options: Default::default(), stopped: false }).await.unwrap_err();
    a.m.store.propose(Entry::StackDeployed { name: "app".into(), compose: String::new(), services: Default::default(), placements: Default::default(), at: now_ms(), nodes: vec![], exposures: None, volumes: [("pg".to_string(), freightdock_manager::state::StackVolume { storage: "nas".into(), access: freightdock_manager::state::Access::One, path: None })].into(), options: Default::default(), stopped: false }).await.unwrap();
    let (s, b) = https_with(&a.m, &addr, "DELETE", "/v1/storage/nas", admin, "").await;
    assert!(s == 409 && b.contains("remove the stack first"), "in use: {s} {b}");
    let (_, b) = https_with(&a.m, &addr, "GET", "/v1/stacks/app", admin, "").await;
    assert!(b.contains(r#""pg":{"access":"one","dir":"app/pg","holder":null,"storage":"nas"}"#), "{b}");
    a.m.store.propose(Entry::StackRemoved { name: "app".into(), at: now_ms() }).await.unwrap();
    assert_eq!(https_with(&a.m, &addr, "DELETE", "/v1/storage/nas", admin, "").await.0, 204);
    assert_eq!(https_with(&a.m, &addr, "DELETE", "/v1/storage/nas", admin, "").await.0, 404);
    a.server.abort();
}


#[tokio::test]
async fn the_cluster_s_settings_are_changed_through_the_api_and_win_over_a_manager_s_own() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    let get = || async { serde_json::from_str::<serde_json::Value>(&https_with(&a.m, &addr, "GET", "/v1/settings", admin, "").await.1).unwrap() };
    let v = get().await;
    assert_eq!((v["settings"]["fence_stop_s"]["value"].as_u64(), v["settings"]["fence_stop_s"]["source"].as_str()), (Some(30), Some("default")), "{v}");
    assert!(v["manager"]["FREIGHTDOCK_MANAGER_BIND"].is_string(), "what only the environment sets is shown: {v}");

    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"fence_stop_s":45,"recovery_delay_s":10}"#).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!((a.m.fence().stop_s, a.m.fence().recovery_delay_s), (45, 10));
    assert_eq!(get().await["settings"]["fence_stop_s"]["source"], "cluster");
    let Some(freightdock_proto::v1::manager_message::Body::Welcome(w)) = a.m.welcome(false).body else { panic!() };
    assert_eq!(w.fence_stop_s, 45, "the workers are told");

    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"fence_stop_s":0}"#).await;
    assert!(s == 400 && b.contains("fence_stop_s"), "{s} {b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"suspect_ms":20000}"#).await;
    assert!(s == 400 && b.contains("unreachable"), "checked with the values in use: {s} {b}");
    let (s, _) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"fence_stop_s":null}"#).await;
    assert_eq!((s, a.m.fence().stop_s), (200, 30), "null: back to the manager's own");

    let fp = "AB:".repeat(31) + "AB";
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, &format!(r#"{{"proxmox":{{"url":"https://pve.example","fingerprint":"{fp}","token":"fd@pve!fence=s3cret"}}}}"#)).await;
    assert_eq!(s, 200, "{b}");
    assert_eq!(a.m.fence().proxmox.map(|p| p.token), Some("fd@pve!fence=s3cret".to_string()));
    let v = get().await;
    assert!(!v.to_string().contains("s3cret"), "the secret never comes back: {v}");
    assert_eq!(v["settings"]["proxmox"]["token_id"], "fd@pve!fence");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/settings/proxmox/fingerprint", admin, r#"{"url":"https://127.0.0.1:1"}"#).await;
    assert!(s == 502 && b.contains("127.0.0.1:1"), "{s} {b}");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/settings/proxmox/test", admin, "{}").await;
    assert!(s == 502 && b.contains("pve.example"), "the stored settings are tried: {s} {b}");
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_brings_the_cluster_back_on_a_new_manager_with_its_identity() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    assert_eq!(https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"fence_stop_s":45}"#).await.0, 200);

    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/backup", admin, r#"{"passphrase":"short"}"#).await;
    assert!(s == 400 && b.contains("12"), "{s} {b}");
    let (s, sealed) = https_bytes(&a.m, &addr, "POST", "/v1/backup", admin, r#"{"passphrase":"correct horse battery"}"#).await;
    assert_eq!((s, &sealed[..5]), (200, &b"FDBK1"[..]));
    assert_eq!(https(&a.m, &addr, "POST", "/v1/backup", None).await.0, 401);

    assert_eq!(a.m.scheduled_backup().await.unwrap(), None, "no passphrase set: no scheduled backup");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"backup_passphrase":"correct horse battery","backup_keep":2}"#).await;
    assert!(s == 200 && !b.contains("horse"), "{b}");
    let name = a.m.scheduled_backup().await.unwrap().expect("one is due");
    assert_eq!(a.m.scheduled_backup().await.unwrap(), None, "not due again yet");
    let (_, list) = https_with(&a.m, &addr, "GET", "/v1/backups", admin, "").await;
    let list: serde_json::Value = serde_json::from_str(&list).unwrap();
    assert_eq!(list["backups"][0]["name"], name.as_str(), "{list}");
    assert_eq!(list["backups"][0]["manager"], a.m.manager_id.as_str());
    let (s, file) = https_bytes(&a.m, &addr, "GET", &format!("/v1/backups/{name}"), admin, "").await;
    assert_eq!((s, &file[..5]), (200, &b"FDBK1"[..]));
    assert_eq!(https(&a.m, &addr, "GET", "/v1/backups/..%2Fadmin.token", admin).await.0, 404);

    let dir = tempfile::tempdir().unwrap();
    assert!(freightdock_manager::backup::stage_restore(dir.path(), &file, "wrong horse battery").is_err());
    freightdock_manager::backup::stage_restore(dir.path(), &file, "correct horse battery").unwrap();
    let b = start_in(dir, None).await;
    until("the restored state", || b.m.store.read(|s| s.cluster_id.clone()) == a.m.store.read(|s| s.cluster_id.clone())).await;
    assert_eq!(b.m.ca.fingerprint(), a.m.ca.fingerprint(), "the same CA: the workers' certificates stay good");
    assert_eq!(b.m.fence().stop_s, 45);
    assert!(b.m.settings().backup_passphrase.is_some());

    let busy = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(busy.path().join("raft")).unwrap();
    std::fs::write(busy.path().join("raft").join("x"), b"x").unwrap();
    assert!(freightdock_manager::backup::stage_restore(busy.path(), &file, "correct horse battery").unwrap_err().to_string().contains("already"));
    a.server.abort();
    b.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_s_docker_is_asked_through_the_manager_that_holds_its_stream() {
    use freightdock_manager::state::NodeReport;
    use freightdock_proto::v1::{DockerReply, manager_message::Body};
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    let (s, body) = https_with(&a.m, &addr, "GET", "/v1/nodes/n1/docker?action=containers", admin, "").await;
    assert!(s == 503 && body.contains("not connected"), "no stream anywhere: {s} {body}");

    // The worker is connected to b and answers as a worker does: the reply with the request's id.
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    b.m.sessions.open("n1", tx, "test".into(), None);
    let bm = b.m.clone();
    tokio::spawn(async move {
        while let Some(Ok(msg)) = rx.recv().await {
            if let Some(Body::Docker(r)) = msg.body {
                let reply = match r.action.as_str() {
                    "containers" => DockerReply { request_id: r.request_id, error: String::new(), json: r#"[{"id":"c1","names":["web"]}]"#.into() },
                    "volumes" => continue,
                    "container.restart" => {
                        let bm = bm.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(600)).await;
                            bm.docker_replied(DockerReply { request_id: r.request_id, error: String::new(), json: "{}".into() });
                        });
                        continue;
                    }
                    _ => DockerReply { request_id: r.request_id, error: format!("{} refused: {}", r.action, r.target), json: String::new() },
                };
                bm.docker_replied(reply);
            }
        }
    });
    a.m.gather_heard().await;
    let (s, body) = https_with(&a.m, &addr, "GET", "/v1/nodes/n1/docker?action=containers", admin, "").await;
    assert!(s == 409 && body.contains("update"), "an older worker is told apart: {s} {body}");
    let report = NodeReport { docker: true, docker_requests: true, ..Default::default() };
    a.m.store.propose(Entry::NodeReported { node_id: "n1".into(), report, at: now_ms() }).await.unwrap();

    let (s, body) = https_with(&a.m, &addr, "GET", "/v1/nodes/n1/docker?action=containers", admin, "").await;
    assert_eq!(s, 200, "{body}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&body).unwrap()[0]["names"][0], "web", "through b");
    let v = b.m.docker("n1", "containers", "", Default::default()).await.unwrap();
    assert_eq!(v[0]["id"], "c1", "on b itself");

    let (s, body) = https_with(&a.m, &addr, "POST", "/v1/nodes/n1/docker", admin, r#"{"action":"container.stop","target":"web"}"#).await;
    assert!(s == 400 && body.contains("container.stop refused: web"), "the worker's sentence: {s} {body}");
    let (s, _) = https_with(&a.m, &addr, "GET", "/v1/nodes/n1/docker?action=container.stop&target=web", admin, "").await;
    assert_eq!(s, 400, "a change is never a GET");
    let (s, _) = https_with(&a.m, &addr, "POST", "/v1/nodes/n1/docker", admin, r#"{"action":"containers"}"#).await;
    assert_eq!(s, 400, "a read is never a POST");
    let (s, _) = https_with(&a.m, &addr, "GET", "/v1/nodes/nope/docker?action=containers", admin, "").await;
    assert_eq!(s, 404);
    // Whoever asked for a change may go before it is done: it is done all the same, and on record.
    let asked = tokio::spawn({
        let (m, addr) = (a.m.clone(), addr.clone());
        async move { https_with(&m, &addr, "POST", "/v1/nodes/n1/docker", Some(m.admin_token.as_str()), r#"{"action":"container.restart","target":"web"}"#).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    asked.abort();
    until("the restart on record", || a.m.events.last(50).iter().any(|e| e.message.contains("container.restart web"))).await;

    let started = std::time::Instant::now();
    let e = b.m.docker_within("n1", "volumes", "", Default::default(), Duration::from_millis(300)).await.unwrap_err();
    assert!(e.to_string().contains("did not answer") && started.elapsed() < Duration::from_secs(2), "{e}");
    a.server.abort();
    b.server.abort();
}

#[tokio::test]
async fn a_shell_is_opened_through_the_manager_that_holds_the_node_s_stream_and_nothing_typed_is_kept() {
    use freightdock_manager::state::NodeReport;
    use freightdock_proto::v1::{ShellDown, ShellEnd, ShellUp, manager_message::Body, shell_down, shell_up};
    use futures_util::StreamExt;
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    let (s, body) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell", admin).await;
    assert!(s == 409 && body.contains("older"), "a worker without shells is told apart: {s} {body}");
    let report = NodeReport { docker: true, shells: true, host_shell: false, ..Default::default() };
    a.m.store.propose(Entry::NodeReported { node_id: "n1".into(), report, at: now_ms() }).await.unwrap();
    let (s, body) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell", admin).await;
    assert!(s == 403 && body.contains("FREIGHTDOCK_WORKER_HOST_SHELL"), "the node's owner turned the host's off: {s} {body}");
    let (s, body) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell?container=web", admin).await;
    assert!(s == 400 && body.contains("WebSocket"), "a container's is allowed, as a WebSocket: {s} {body}");
    let (s, _) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell?container=web&check=1", admin).await;
    assert_eq!(s, 204, "asked only whether it may be opened");
    let (s, _) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell?container=-it", admin).await;
    assert_eq!(s, 400);
    let (s, _) = https(&a.m, &addr, "GET", "/v1/nodes/nope/shell?container=web", admin).await;
    assert_eq!(s, 404);
    let (s, body) = https_with(&a.m, &addr, "POST", "/v1/api-tokens", admin, r#"{"name":"look","role":"read"}"#).await;
    assert_eq!(s, 201, "{body}");
    let read = serde_json::from_str::<serde_json::Value>(&body).unwrap()["token"].as_str().unwrap().to_string();
    let (s, _) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell?container=web", Some(&read)).await;
    assert_eq!(s, 403, "a read token opens no shell");

    // The worker is connected to b; asked, it dials back with the session's id and echoes what is typed.
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    b.m.sessions.open("n1", tx, "test".into(), None);
    let bm = b.m.clone();
    tokio::spawn(async move {
        while let Some(Ok(msg)) = rx.recv().await {
            if let Some(Body::ShellOpen(o)) = msg.body {
                let (up, up_rx) = tokio::sync::mpsc::channel::<ShellUp>(8);
                up.send(ShellUp { body: Some(shell_up::Body::SessionId(o.session_id.clone())) }).await.unwrap();
                let stream = tokio_stream::wrappers::ReceiverStream::new(up_rx).map(Ok);
                let mut down = bm.shell_dialled("n1", Box::pin(stream)).await.unwrap();
                up.send(ShellUp { body: Some(shell_up::Body::Output(format!("{} {}x{}\n", o.container, o.cols, o.rows).into_bytes())) }).await.unwrap();
                tokio::spawn(async move {
                    while let Some(Ok(ShellDown { body: Some(b) })) = down.next().await {
                        let said = match b {
                            shell_down::Body::Input(i) if i == b"exit\n" => break,
                            shell_down::Body::Input(i) => [b"echo:".to_vec(), i].concat(),
                            shell_down::Body::Resize(s) => format!("size:{}x{}", s.cols, s.rows).into_bytes(),
                        };
                        up.send(ShellUp { body: Some(shell_up::Body::Output(said)) }).await.unwrap();
                    }
                    let _ = up.send(ShellUp { body: Some(shell_up::Body::End(ShellEnd { exit_code: 3, error: String::new() })) }).await;
                });
            }
        }
    });
    a.m.gather_heard().await;
    let mut pipe = a.m.shell("n1", "web", 120, 40).await.unwrap();
    let out = |u: Option<ShellUp>| match u.and_then(|u| u.body) {
        Some(shell_up::Body::Output(b)) => String::from_utf8(b).unwrap(),
        other => panic!("{other:?}"),
    };
    assert_eq!(out(pipe.up.recv().await), "web 120x40\n", "opened through b, as asked");
    pipe.down.send(ShellDown { body: Some(shell_down::Body::Input(b"ls\n".to_vec())) }).await.unwrap();
    assert_eq!(out(pipe.up.recv().await), "echo:ls\n");
    pipe.down.send(ShellDown { body: Some(shell_down::Body::Resize(freightdock_proto::v1::ShellSize { cols: 90, rows: 30 })) }).await.unwrap();
    assert_eq!(out(pipe.up.recv().await), "size:90x30");
    pipe.down.send(ShellDown { body: Some(shell_down::Body::Input(b"exit\n".to_vec())) }).await.unwrap();
    match pipe.up.recv().await.and_then(|u| u.body) {
        Some(shell_up::Body::End(e)) => assert_eq!(e.exit_code, 3),
        other => panic!("{other:?}"),
    }
    assert!(a.m.events.last(20).iter().any(|e| e.kind == "shell" && e.message.contains("container web")), "opened is an event");
    assert!(!a.m.events.last(50).iter().chain(b.m.events.last(50).iter()).any(|e| e.message.contains("ls")), "nothing typed is kept");

    // As a WebSocket over the admin API's TLS, as the UI opens it: the output comes as binary frames, the typed goes
    // up as masked ones.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut roots = rustls::RootCertStore::empty();
        roots.add(a.m.ca.cert_der.clone()).unwrap();
        let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider())).with_safe_default_protocol_versions().unwrap().with_root_certificates(roots).with_no_client_auth();
        let tcp = tokio::net::TcpStream::connect(&addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from(freightdock_proto::MANAGER_SERVER_NAME).unwrap();
        let mut tls = tokio_rustls::TlsConnector::from(Arc::new(cfg)).connect(name, tcp).await.unwrap();
        let req = format!("GET /v1/nodes/n1/shell?container=web&cols=100&rows=20 HTTP/1.1\r\nHost: m\r\nAuthorization: Bearer {}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n", a.m.admin_token);
        tls.write_all(req.as_bytes()).await.unwrap();
        let mut got = Vec::new();
        let mut buf = [0u8; 4096];
        // Reads until `n` bytes of frames follow the head, or gives up.
        async fn more(tls: &mut (impl AsyncReadExt + Unpin), got: &mut Vec<u8>, buf: &mut [u8], until: impl Fn(&[u8]) -> bool) {
            while !until(got) {
                match tokio::time::timeout(Duration::from_secs(5), tls.read(buf)).await {
                    Ok(Ok(n)) if n > 0 => got.extend_from_slice(&buf[..n]),
                    _ => return,
                }
            }
        }
        let has = |needle: &'static [u8]| move |g: &[u8]| g.windows(needle.len()).any(|w| w == needle);
        more(&mut tls, &mut got, &mut buf, has(b"web 100x20")).await;
        let text = String::from_utf8_lossy(&got).into_owned();
        assert!(text.starts_with("HTTP/1.1 101"), "{text}");
        assert!(text.contains("web 100x20"), "the shell's output came over the WebSocket: {text:?}");
        let payload = b"pwd\n";
        let mask = [1u8, 2, 3, 4];
        let mut frame = vec![0x82, 0x80 | payload.len() as u8];
        frame.extend_from_slice(&mask);
        frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
        tls.write_all(&frame).await.unwrap();
        more(&mut tls, &mut got, &mut buf, has(b"echo:pwd")).await;
        assert!(String::from_utf8_lossy(&got).contains("echo:pwd"), "what is typed reached the shell");
    }

    // The cluster can turn shells off.
    let (s, _) = https_with(&a.m, &addr, "PUT", "/v1/settings", admin, r#"{"shells":false}"#).await;
    assert_eq!(s, 200);
    let (s, body) = https(&a.m, &addr, "GET", "/v1/nodes/n1/shell?container=web", admin).await;
    assert!(s == 403 && body.contains("turned off for this cluster"), "{s} {body}");
    a.server.abort();
    b.server.abort();
}

#[tokio::test]
async fn a_private_registry_s_login_is_kept_never_shown_and_goes_with_its_images_only() {
    use freightdock_manager::state::{CommandRecord, CommandStatus, Op};
    use freightdock_proto::v1::{command, manager_message::Body};
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/registries/ghcr.io", admin, r#"{"username":"bot","password":"s3cret"}"#).await;
    assert_eq!(s, 200, "{b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/registries/ghcr.io", admin, r#"{"username":"bot2"}"#).await;
    assert_eq!(s, 200, "the password kept when left out: {b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/registries/quay.io", admin, r#"{"username":"bot"}"#).await;
    assert!(s == 400 && b.contains("password"), "a new login needs one: {s} {b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/registries/Not%20A%20Host", admin, r#"{"username":"bot","password":"x"}"#).await;
    assert_eq!(s, 400, "{b}");
    let (_, list) = https_with(&a.m, &addr, "GET", "/v1/registries", admin, "").await;
    assert!(list.contains(r#""host":"ghcr.io""#) && list.contains("bot2") && !list.contains("s3cret"), "{list}");

    let run = |image: &str| CommandRecord { id: "c".into(), node_id: "n".into(), op: Op::RunContainer { workload_id: "app.web.1".into(), image: image.into(), name: String::new(), command: vec![], env: Default::default(), labels: Default::default(), generation: 0, ports: vec![], volumes: vec![], limits: Default::default(), net: Default::default(), storage: vec![] }, config_version: 0, created_at: 0, deadline: 0, status: CommandStatus::Pending, message: String::new(), result_json: String::new(), updated_at: 0 };
    let auth = |c: &CommandRecord| match a.m.wire(c).body {
        Some(Body::Command(cmd)) => match cmd.op {
            Some(command::Op::RunContainer(r)) => r.auth,
            _ => panic!(),
        },
        _ => panic!(),
    };
    let got = auth(&run("ghcr.io/team/app:1")).expect("the login goes with the run");
    assert_eq!((got.server.as_str(), got.username.as_str(), got.password.as_str()), ("ghcr.io", "bot2", "s3cret"));
    assert!(auth(&run("nginx")).is_none(), "and only with its registry's images");
    assert!(!serde_json::to_string(&run("ghcr.io/team/app:1")).unwrap().contains("s3cret"), "never in the command kept");

    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/registries/127.0.0.1:1/test", admin, r#"{"username":"u","password":"p"}"#).await;
    assert!(s == 502 && b.contains("127.0.0.1:1"), "tried, and why it failed said: {s} {b}");
    assert_eq!(https_with(&a.m, &addr, "DELETE", "/v1/registries/ghcr.io", admin, "").await.0, 204);
    assert_eq!(https_with(&a.m, &addr, "DELETE", "/v1/registries/ghcr.io", admin, "").await.0, 404);
    a.server.abort();
}

#[tokio::test]
async fn a_notification_channel_is_set_tested_and_told_once_with_its_secret_never_shown() {
    use freightdock_manager::notify::{Event, sign};
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    // A webhook receiver: what it got, with the signature header.
    let got: Arc<std::sync::Mutex<Vec<(String, String)>>> = Default::default();
    let hook = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_at = hook.local_addr().unwrap();
    let g = got.clone();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |h: axum::http::HeaderMap, body: String| {
            let g = g.clone();
            async move {
                let sig = h.get("x-freightdock-signature").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
                g.lock().unwrap().push((sig, body));
                "ok"
            }
        }),
    );
    tokio::spawn(async move { axum::serve(hook, app).await });

    let body = format!(r#"{{"kind":"webhook","events":["node.down"],"config":{{"url":"http://{hook_at}/hook?token=abc"}},"secret":"s3cret-key"}}"#);
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/notifications/ops", admin, &body).await;
    assert_eq!(s, 200, "{b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/notifications/bad", admin, r#"{"kind":"webhook","config":{"url":"ftp://x"}}"#).await;
    assert!(s == 400 && b.contains("url"), "{s} {b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/notifications/g", admin, r#"{"kind":"gotify","config":{"server":"https://gotify.example"}}"#).await;
    assert!(s == 400 && b.contains("token"), "{s} {b}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/notifications/x", admin, r#"{"kind":"webhook","events":["node.melted"],"config":{"url":"https://h.example"}}"#).await;
    assert_eq!(s, 400, "{b}");

    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/notifications/ops/test", admin, "").await;
    assert_eq!(s, 200, "{b}");
    let (sig, sent) = got.lock().unwrap().pop().expect("the test came through");
    assert!(sent.contains(r#""event":"test""#), "{sent}");
    assert_eq!(sig, format!("sha256={}", sign("s3cret-key", sent.as_bytes())), "signed with the channel's key");

    let down = Event { kind: "node.down", title: "w1 is down".into(), message: "m".into(), node: Some("w1".into()), target: "n1".into() };
    a.m.tell(down.clone());
    until("the event told", || got.lock().unwrap().iter().any(|(_, b)| b.contains("node.down"))).await;
    a.m.tell(down.clone());
    a.m.tell(Event { kind: "node.back", target: "n1".into(), ..down.clone() });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(got.lock().unwrap().len(), 1, "told once in the quiet window, and only what the channel wants");

    let (_, list) = https_with(&a.m, &addr, "GET", "/v1/notifications", admin, "").await;
    assert!(list.contains(r#""name":"ops""#) && list.contains(r#""has_secret":true"#) && !list.contains("s3cret-key"), "{list}");
    assert!(list.contains("node.awaiting"), "the events the cluster tells, to choose from: {list}");
    until("the delivery written down", || a.m.store.read(|s| s.notifications["ops"].last_sent_at.is_some())).await;

    let (s, _) = https_with(&a.m, &addr, "PUT", "/v1/notifications/ops", admin, r#"{"kind":"webhook","events":["node.down"],"config":{"url":"http://127.0.0.1:1/x?token=abc"}}"#).await;
    assert_eq!(s, 200);
    assert!(a.m.store.read(|s| s.notifications["ops"].secret.is_some()), "the secret kept when left out");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/notifications/ops/test", admin, "").await;
    assert!(s == 502 && b.contains("127.0.0.1:1") && !b.contains("abc"), "why, without the query: {s} {b}");
    until("the error written down", || a.m.store.read(|s| s.notifications["ops"].last_error.is_some())).await;
    let (s, _) = https_with(&a.m, &addr, "PUT", "/v1/notifications/ops", admin, r#"{"kind":"webhook","enabled":false,"config":{"url":"https://h.example"},"secret":""}"#).await;
    assert_eq!(s, 200);
    assert!(a.m.store.read(|s| s.notifications["ops"].secret.is_none() && !s.notifications["ops"].enabled), "an empty secret takes it away");

    assert_eq!(https_with(&a.m, &addr, "DELETE", "/v1/notifications/ops", admin, "").await.0, 204);
    assert_eq!(https_with(&a.m, &addr, "DELETE", "/v1/notifications/ops", admin, "").await.0, 404);
    assert_eq!(https_with(&a.m, &addr, "POST", "/v1/notifications/ops/test", admin, "").await.0, 404);
    a.server.abort();
}

#[tokio::test]
async fn the_metrics_are_prometheus_text_for_a_read_token() {
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/api-tokens", admin, r#"{"name":"prometheus","role":"read"}"#).await;
    assert_eq!(s, 201, "{b}");
    let token: serde_json::Value = serde_json::from_str(&b).unwrap();
    let (s, text) = https_with(&a.m, &addr, "GET", "/v1/metrics", token["token"].as_str(), "").await;
    assert_eq!(s, 200, "{text}");
    assert!(text.contains("# TYPE freightdock_manager_leader gauge") && text.lines().any(|l| l.starts_with("freightdock_manager_leader{") && l.ends_with(" 1")), "{text}");
    assert_eq!(https_with(&a.m, &addr, "GET", "/v1/metrics", None, "").await.0, 401, "never without a token");
    a.server.abort();
}

#[tokio::test]
async fn a_cephfs_s_keys_are_kept_never_shown_and_go_with_its_mounts_and_its_ceph_commands_only() {
    use freightdock_manager::state::{CommandRecord, CommandStatus, Op, StorageDriver, StorageMount};
    use freightdock_proto::v1::{command, manager_message::Body};
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    let body = r#"{"name":"ceph","driver":"cephfs","source":"192.0.2.1,192.0.2.2:/","options":"name=fd,fs=fs1","secret":"AQBtb3VudA==","fence_client":"fd-fence","fence_secret":"AgBmZW5jZQ=="}"#;
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/storage", admin, body).await;
    assert_eq!(s, 201, "{b}");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/storage", admin, r#"{"name":"bare","driver":"cephfs","source":"192.0.2.1:/","options":"name=fd"}"#).await;
    assert_eq!(s, 400, "a CephFS needs its mount key: {b}");
    let (_, list) = https_with(&a.m, &addr, "GET", "/v1/storage", admin, "").await;
    assert!(list.contains(r#""secret_set":true"#) && list.contains(r#""fence_client":"fd-fence""#) && list.contains("quay.io/ceph/ceph"), "{list}");
    assert!(!list.contains("AQBtb3VudA") && !list.contains("AgBmZW5jZQ"), "never shown: {list}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/storage/ceph/keys", admin, r#"{"secret":"AQBuZXc="}"#).await;
    assert_eq!(s, 204, "{b}");

    let record = |op: Op| CommandRecord { id: "c".into(), node_id: "n".into(), op, config_version: 0, created_at: 0, deadline: 0, status: CommandStatus::Pending, message: String::new(), result_json: String::new(), updated_at: 0 };
    let mount = StorageMount { volume: "data".into(), storage: "ceph".into(), driver: StorageDriver::Cephfs, source: "192.0.2.1,192.0.2.2:/".into(), options: "name=fd,fs=fs1".into(), dir: "app/data".into() };
    let run = record(Op::RunContainer { workload_id: "app.db.1".into(), image: "postgres".into(), name: String::new(), command: vec![], env: Default::default(), labels: Default::default(), generation: 0, ports: vec![], volumes: vec!["data:/d".into()], limits: Default::default(), net: Default::default(), storage: vec![mount] });
    match a.m.wire(&run).body {
        Some(Body::Command(c)) => match c.op {
            Some(command::Op::RunContainer(r)) => assert_eq!((r.storage[0].driver.as_str(), r.storage[0].secret.as_str()), ("cephfs", "AQBuZXc="), "the new mount key, the fencing one kept"),
            o => panic!("{o:?}"),
        },
        o => panic!("{o:?}"),
    }
    let evict = record(Op::CephCommand { storage: "ceph".into(), args: vec!["status".into()], timeout_s: 0 });
    match a.m.wire(&evict).body {
        Some(Body::Command(c)) => match c.op {
            Some(command::Op::CephCommand(x)) => {
                assert_eq!((x.mons.as_str(), x.client.as_str(), x.secret.as_str(), x.image.as_str()), ("192.0.2.1,192.0.2.2", "fd-fence", "AgBmZW5jZQ==", "quay.io/ceph/ceph:v20"));
                assert_eq!(x.args, ["status"]);
            }
            o => panic!("{o:?}"),
        },
        o => panic!("{o:?}"),
    }
    assert!(!serde_json::to_string(&evict).unwrap().contains("AgBm"), "never in the command kept");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/storage/ceph/keys", admin, r#"{"fence_client":""}"#).await;
    assert_eq!(s, 204, "{b}");
    let (_, list) = https_with(&a.m, &addr, "GET", "/v1/storage", admin, "").await;
    assert!(list.contains(r#""fence_secret_set":false"#), "no fencing client, no fencing key: {list}");
    a.server.abort();
}

#[tokio::test]
async fn an_smb_share_s_password_is_kept_never_shown_and_goes_with_its_mounts_only() {
    use freightdock_manager::state::{CommandRecord, CommandStatus, Op, StorageDriver, StorageMount};
    use freightdock_proto::v1::{command, manager_message::Body};
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(a.m.clone(), l));
    let admin = Some(a.m.admin_token.as_str());

    let body = r#"{"name":"share","driver":"smb","source":"//192.0.2.60/fd","options":"username=fd,vers=3.0","password":"s3cret pw"}"#;
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/storage", admin, body).await;
    assert_eq!(s, 201, "{b}");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/storage", admin, r#"{"name":"bare","driver":"smb","source":"//192.0.2.60/fd","options":"username=fd"}"#).await;
    assert_eq!(s, 400, "a username wants its password: {b}");
    let (s, b) = https_with(&a.m, &addr, "POST", "/v1/storage", admin, r#"{"name":"open","driver":"smb","source":"//192.0.2.60/pub","options":"guest"}"#).await;
    assert_eq!(s, 201, "a guest share has none: {b}");
    let (_, list) = https_with(&a.m, &addr, "GET", "/v1/storage", admin, "").await;
    assert!(list.contains(r#""password_set":true"#) && list.contains(r#""password_set":false"#), "{list}");
    assert!(!list.contains("s3cret"), "never shown: {list}");
    let (s, b) = https_with(&a.m, &addr, "PUT", "/v1/storage/share/password", admin, r#"{"password":"n3w pw"}"#).await;
    assert_eq!(s, 204, "{b}");

    let mount = StorageMount { volume: "data".into(), storage: "share".into(), driver: StorageDriver::Smb, source: "//192.0.2.60/fd".into(), options: "username=fd,vers=3.0".into(), dir: "app/data".into() };
    let run = CommandRecord { id: "c".into(), node_id: "n".into(), op: Op::RunContainer { workload_id: "app.db.1".into(), image: "postgres".into(), name: String::new(), command: vec![], env: Default::default(), labels: Default::default(), generation: 0, ports: vec![], volumes: vec!["data:/d".into()], limits: Default::default(), net: Default::default(), storage: vec![mount] }, config_version: 0, created_at: 0, deadline: 0, status: CommandStatus::Pending, message: String::new(), result_json: String::new(), updated_at: 0 };
    match a.m.wire(&run).body {
        Some(Body::Command(c)) => match c.op {
            Some(command::Op::RunContainer(r)) => assert_eq!((r.storage[0].driver.as_str(), r.storage[0].secret.as_str()), ("smb", "n3w pw")),
            o => panic!("{o:?}"),
        },
        o => panic!("{o:?}"),
    }
    assert!(!serde_json::to_string(&run).unwrap().contains("n3w"), "never in the command kept");
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ceph_is_set_up_step_by_step_and_its_keys_become_a_storage_kept_nowhere_else() {
    use freightdock_manager::ceph::{CephHost, CephSetup, SetupState};
    use freightdock_manager::state::{CommandStatus, Op, StorageDriver};
    let a = start(None).await;
    until("a leader", || a.m.store.leader().is_some()).await;
    let t = JoinToken::parse(&issue(&a.m, false).await).unwrap();
    a.m.store.propose(Entry::NodeEnrolled { node_id: "n1".into(), hostname: "h".into(), secret_hash: t.secret_hash(), cert_sha256: "c".into(), at: now_ms() }).await.unwrap();
    let hosts = vec![CephHost { node_id: "n1".into(), disks: vec!["/dev/vdb".into()], hostname: String::new(), address: String::new() }];
    a.m.store.propose(Entry::CephSetupStarted { setup: CephSetup::new("ceph", "fs1", "quay.io/ceph/ceph:v20", hosts, "test", now_ms()) }).await.unwrap();

    // The worker's side, played here: each step's command answered as a worker would.
    let mut seen = Vec::new();
    for _ in 0..6 {
        let mut c = None;
        for _ in 0..50 {
            a.m.setup_round().await;
            c = a.m.store.read(|s| s.commands.values().find(|c| c.status == CommandStatus::Pending && !seen.contains(&c.id)).cloned());
            if c.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let c = c.expect("the step's command");
        seen.push(c.id.clone());
        let Op::Cephadm { action, args, image, .. } = &c.op else { panic!("{:?}", c.op) };
        assert_eq!(image, "quay.io/ceph/ceph:v20");
        let answer = match action.as_str() {
            "prepare" => r#"{"address":"192.0.2.7","hostname":"node-a"}"#.to_string(),
            "bootstrap" => {
                assert_eq!(args, &["192.0.2.7", "single-host"], "what prepare learned, filled in");
                r#"{"fsid":"f-1","public_key":"ssh-rsa AAAA ceph"}"#.to_string()
            }
            "keys" => r#"{"mount_key":"AQBtb3VudA==","fence_key":"AgBmZW5jZQ==","fsid":"f-1"}"#.to_string(),
            _ => {
                if args.iter().any(|x| x == "osd") {
                    assert_eq!(args.last().unwrap(), "node-a:/dev/vdb");
                }
                r#"{"stdout":""}"#.to_string()
            }
        };
        let kept = a.m.take_ceph_keys(&c.id, CommandStatus::Succeeded, answer).await.unwrap();
        assert!(!kept.contains("AQBtb3Vu") && !kept.contains("AgBmZW5j"), "the keys are not kept with the command: {kept}");
        a.m.store.propose(Entry::CommandStatus { command_id: c.id.clone(), status: CommandStatus::Succeeded, message: String::new(), result_json: kept, at: now_ms() }).await.unwrap();
    }
    a.m.setup_round().await;
    assert_eq!(a.m.store.read(|s| s.ceph_setup.as_ref().map(|c| c.state)), Some(SetupState::Done));
    let st = a.m.store.read(|s| s.storage.get("ceph").cloned()).expect("the storage made");
    assert_eq!((st.driver, st.source.as_str(), st.options.as_str()), (StorageDriver::Cephfs, "192.0.2.7:/", "name=freightdock,fs=fs1"));
    let k = st.ceph.unwrap();
    assert_eq!((k.secret.0.as_str(), k.fence_client.as_str(), k.fence_secret.unwrap().0.as_str()), ("AQBtb3VudA==", "freightdock-fence", "AgBmZW5jZQ=="));
    assert!(!serde_json::to_string(&a.m.store.read(|s| s.commands.clone())).unwrap().contains("AQBtb3Vu"), "no command record holds a key");
    a.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_manager_is_removed_through_any_manager_and_never_comes_back_under_its_raft_id() {
    use freightdock_proto::v1::{AddVoterRequest, RaftRequest, RaftRpc};
    let (a, b, c) = three().await;
    let (cid, bid) = (c.m.store.id, b.m.store.id);
    let err = b.m.remove_manager(12345).await.unwrap_err().to_string();
    assert!(err.contains("no manager"), "{err}");

    // Through a follower's API, by address, so it is forwarded to the leader.
    let follower = [&a, &b].into_iter().find(|x| !x.m.store.is_leader()).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = l.local_addr().unwrap().to_string();
    tokio::spawn(freightdock_manager::serve_admin_tls(follower.m.clone(), l));
    let admin = Some(follower.m.admin_token.as_str());
    assert_eq!(https(&follower.m, &api, "DELETE", "/v1/managers/12345", admin).await.0, 404);
    assert_eq!(https(&follower.m, &api, "DELETE", &format!("/v1/managers/{}", c.addr), None).await.0, 401);
    assert_eq!(https(&follower.m, &api, "DELETE", &format!("/v1/managers/{}", c.addr), admin).await.0, 204);
    until("c out of the membership on a and b", || [&a, &b].iter().all(|x| x.m.store.voters().len() == 2 && !x.m.store.members().iter().any(|(id, _)| *id == cid))).await;
    assert!(!a.m.managers().contains(&c.addr), "workers are no longer told of it: {:?}", a.m.managers());
    assert!(a.m.store.read(|s| s.manager_removed(cid)), "recorded");
    // c sees it was removed and leaves: its workers sent away, its Raft stopped (no more votes asked of the others).
    for _ in 0..200 {
        c.m.quorum_guard();
        if c.m.left_cluster() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(c.m.left_cluster() && c.m.cut_off(), "c knows it is out");
    assert!(!b.m.left_cluster() && !a.m.left_cluster());
    a.m.store.propose(token("after")).await.unwrap();
    until("the change on b", || b.m.store.read(|s| s.join_tokens.contains_key("after"))).await;

    // It may not vote, nor be made a voter again, though its certificate is good.
    let err = as_manager(&a.m, cid, &a.addr).raft(RaftRequest { target: a.m.store.id, rpc: RaftRpc::Vote as i32, payload: b"{}".to_vec() }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err:?}");
    let err = as_manager(&a.m, cid, &a.addr).add_voter(AddVoterRequest { raft_id: cid, addr: c.addr.clone() }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err:?}");

    // The leader itself, through the other: down to one, and the last is not removed.
    let _ = bid;
    until("a leader of two", || [&a, &b].iter().any(|x| x.m.store.is_leader())).await;
    let (leader, left) = if a.m.store.is_leader() { (&a, &b) } else { (&b, &a) };
    left.m.remove_manager(leader.m.store.id).await.unwrap();
    until("one left alone", || left.m.store.voters() == vec![left.m.store.id] && left.m.store.is_leader()).await;
    let err = left.m.remove_manager(left.m.store.id).await.unwrap_err().to_string();
    assert!(err.contains("last manager"), "{err}");
    left.m.store.propose(token("alone")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_one_manager_left_of_three_brings_the_cluster_back_and_a_stale_one_is_kept_out() {
    let (a, b, c) = three().await;
    let (cluster, ca) = (a.m.store.read(|s| s.cluster_id.clone()), a.m.ca.fingerprint());
    a.m.store.propose(token("before")).await.unwrap();
    until("the change everywhere", || [&a, &b, &c].iter().all(|x| x.m.store.read(|s| s.join_tokens.contains_key("before")))).await;
    let (bid, cid) = (b.m.store.id, c.m.store.id);
    let a_addr = a.addr.clone();
    // Two of three are lost: nothing can change.
    let _ = stop(a).await;
    let (c_dir, c_port) = stop(c).await;
    assert!(b.m.store.propose(token("lost")).await.is_err());
    let err = b.m.remove_manager(cid).await.unwrap_err().to_string();
    assert!(err.contains("freightdock-manager recover"), "says the way back: {err}");
    let (b_dir, b_port) = stop(b).await;

    let r = freightdock_manager::quorum::recover(b_dir.path()).unwrap();
    assert_eq!((r.cluster_id.clone(), r.managers_before.len()), (cluster.clone(), 3), "{r:?}");
    assert!(r.lost.len() == 2 && !r.lost.contains(&bid), "{r:?}");
    assert!(freightdock_manager::quorum::recover(b_dir.path()).unwrap_err().to_string().contains("staged"), "once");

    // It comes back as the joined manager it was (its settings still say to join) and is the cluster on its own.
    let b = start_at(b_dir, b_port, Some((&a_addr, "FDMT1-spent".into()))).await;
    until("b leads alone", || b.m.store.is_leader() && b.m.store.voters() == vec![bid]).await;
    assert_eq!(b.m.store.read(|s| s.cluster_id.clone()), cluster, "the same cluster");
    assert_eq!(b.m.ca.fingerprint(), ca, "the same CA: the workers' certificates stay good");
    assert!(b.m.store.read(|s| s.join_tokens.contains_key("before")), "what was committed is there");
    assert!(b.m.store.read(|s| s.manager_removed(cid) && !s.manager_removed(bid)), "the lost are recorded as removed");
    b.m.store.propose(token("after")).await.unwrap();

    // A lost manager that comes back with its old log is not let in, and changes nothing: not even while the
    // recovered one restarts, with no leader lease to turn its votes away.
    let c = start_at(c_dir, c_port, Some((&a_addr, "FDMT1-spent".into()))).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (b_dir, b_port) = stop(b).await;
    let b = start_at(b_dir, b_port, Some((&a_addr, "FDMT1-spent".into()))).await;
    until("b leads alone again", || b.m.store.is_leader()).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(b.m.store.is_leader() && b.m.store.voters() == vec![bid], "{:?}", b.m.store.voters());
    assert!(b.m.store.read(|s| s.join_tokens.contains_key("after")));
    assert!(!c.m.store.is_leader(), "c leads nothing");
    // Its votes are not heard at all, whichever log is the longer.
    use freightdock_proto::v1::{RaftRequest, RaftRpc};
    let err = as_manager(&b.m, cid, &b.addr).raft(RaftRequest { target: bid, rpc: RaftRpc::Vote as i32, payload: b"{}".to_vec() }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err:?}");

    // New managers join it.
    let d = start(Some((&b.addr, issue(&b.m, true).await))).await;
    until("d a voter", || b.m.store.voters().len() == 2).await;
    d.m.store.propose(token("with d")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_gets_the_release_s_binary_from_its_manager_before_that_one_has_copied_it() {
    use freightdock_manager::release::{Binary, Release, get_blob, put_blob};
    let a = start(None).await;
    let b = start(Some((&a.addr, issue(&a.m, true).await))).await;
    until("b a voter", || a.m.store.voters().len() == 2).await;
    // Given to a only, as `release fetch` through a's API does; b has not copied it yet.
    let bytes: Vec<u8> = (0..300_000u32).map(|i| (i % 253) as u8).collect();
    let sum = put_blob(&a.m.data_dir, &bytes).unwrap();
    let bin = Binary { sha256: sum.clone(), size: bytes.len() as u64 };
    a.m.store.propose(Entry::ReleaseSet { release: Release { version: "9.0.0".into(), arch: "amd64".into(), worker: Some(bin.clone()), manager: None, source: "upload".into(), at: now_ms() } }).await.unwrap();
    until("the release on b", || b.m.store.read(|s| s.release.is_some())).await;
    assert!(get_blob(&b.m.data_dir, &bin).is_none(), "not copied yet");

    assert_eq!(b.m.binary_for_worker(&sum).await.unwrap(), bytes, "copied from a on the spot");
    assert!(get_blob(&b.m.data_dir, &bin).is_some(), "and kept");
    let err = b.m.binary_for_worker(&"0".repeat(64)).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound, "{err:?}");
}
