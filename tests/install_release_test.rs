use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use tempfile::TempDir;

const BIN_PATH: &str = env!("CARGO_BIN_EXE_contextloom");

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn host_target_triple() -> &'static str {
    match (std::env::consts::ARCH, std::env::consts::OS) {
        ("aarch64", "macos") => "aarch64-apple-darwin",
        ("x86_64", "macos") => "x86_64-apple-darwin",
        ("x86_64", "linux") => "x86_64-unknown-linux-gnu",
        ("aarch64", "linux") => "aarch64-unknown-linux-gnu",
        (arch, os) => panic!("unsupported test host platform: {arch}/{os}"),
    }
}

struct StaticHttpServer {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StaticHttpServer {
    fn start(root: PathBuf) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind static HTTP server");
        listener.set_nonblocking(true).expect("set nonblocking");
        let addr = listener.local_addr().expect("local_addr");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_flag.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => handle_http_client(&mut stream, &root),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for StaticHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_http_client(stream: &mut TcpStream, root: &Path) {
    let _ = stream.set_nonblocking(false);
    let mut buf = [0u8; 4096];
    let n = stream.read(&mut buf).unwrap_or(0);
    if n == 0 {
        return;
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let raw_path = first_line.split_whitespace().nth(1).unwrap_or("/");
    let clean = raw_path.trim_start_matches('/').split('?').next().unwrap_or("");

    let body = if !clean.is_empty() && !clean.contains("..") && !clean.contains('/') {
        fs::read(root.join(clean)).ok()
    } else {
        None
    };

    if let Some(bytes) = body {
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            bytes.len()
        );
        let _ = stream.write_all(header.as_bytes());
        let _ = stream.write_all(&bytes);
    } else {
        let msg = b"Not Found";
        let header = format!(
            "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            msg.len()
        );
        let _ = stream.write_all(header.as_bytes());
        let _ = stream.write_all(msg);
    }
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Both);
}

fn package_host_release(out_dir: &Path) {
    let root = repo_root();
    let pkg_script = root.join("scripts").join("package-release.sh");
    let status = Command::new(&pkg_script)
        .args([
            "--binary",
            BIN_PATH,
            "--version",
            "v0.1.0",
            "--target",
            host_target_triple(),
            "--out-dir",
            out_dir.to_str().unwrap(),
            "--repo",
            "example/ContextLoom",
        ])
        .status()
        .expect("run scripts/package-release.sh");
    assert!(status.success(), "package-release.sh failed with {status}");
}

#[test]
fn test_package_and_install_prebuilt_binary_cold_over_http() {
    let tmp = TempDir::new().unwrap();
    let dist_dir = tmp.path().join("dist");
    let install_dir = tmp.path().join("bin");
    let plugins_dir = tmp.path().join("plugins");
    let cold_home = tmp.path().join("cold-home");
    fs::create_dir_all(&cold_home).unwrap();

    package_host_release(&dist_dir);

    let target = host_target_triple();
    assert!(dist_dir.join(format!("contextloom-v0.1.0-{target}.tar.gz")).is_file());
    assert!(dist_dir.join(format!("contextloom-{target}.tar.gz")).is_file());
    assert!(dist_dir.join("SHA256SUMS").is_file());
    let stamped_installer = fs::read_to_string(dist_dir.join("install.sh")).unwrap();
    assert!(stamped_installer.contains("DEFAULT_REPO=\"example/ContextLoom\""));

    let server = StaticHttpServer::start(dist_dir.clone());
    let install_script = repo_root().join("install.sh");

    let out = Command::new(&install_script)
        .args([
            "--base-url",
            &server.base_url(),
            "--dir",
            install_dir.to_str().unwrap(),
            "--with-plugins",
            plugins_dir.to_str().unwrap(),
        ])
        .env("HOME", &cold_home)
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("run install.sh");

    assert!(
        out.status.success(),
        "install.sh failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let installed_bin = install_dir.join("contextloom");
    assert!(installed_bin.is_file(), "installed binary missing");
    assert!(
        plugins_dir
            .join("claude")
            .join(".claude-plugin")
            .join("plugin.json")
            .is_file()
    );
    assert!(plugins_dir.join("agy").join("plugin.json").is_file());
    assert!(plugins_dir.join("omp").join("package.json").is_file());

    let demo_out = Command::new(&installed_bin)
        .arg("demo")
        .current_dir(&cold_home)
        .env("HOME", &cold_home)
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("run installed contextloom demo cold");
    assert!(
        demo_out.status.success(),
        "cold demo failed: {}",
        String::from_utf8_lossy(&demo_out.stderr)
    );
    let demo_stdout = String::from_utf8_lossy(&demo_out.stdout);
    assert!(demo_stdout.contains("decision=\"deny\" state=\"stale\""));
    assert!(demo_stdout.contains("decision=\"allow\" state=\"fresh\""));
}

#[test]
fn test_install_sh_rejects_tampered_sha256_checksum() {
    let tmp = TempDir::new().unwrap();
    let dist_dir = tmp.path().join("dist");
    let bad_dir = tmp.path().join("badbin");
    package_host_release(&dist_dir);

    let target = host_target_triple();
    let archive = format!("contextloom-{target}.tar.gz");
    let forged_hash = "0".repeat(64);
    fs::write(
        dist_dir.join("SHA256SUMS"),
        format!("{forged_hash}  {archive}\n"),
    )
    .unwrap();

    let base_url = format!("file://{}", dist_dir.display());
    let install_script = repo_root().join("install.sh");
    let out = Command::new(&install_script)
        .args([
            "--base-url",
            &base_url,
            "--dir",
            bad_dir.to_str().unwrap(),
        ])
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("run install.sh with forged checksum");

    assert!(
        !out.status.success(),
        "install.sh must fail on checksum mismatch"
    );
    assert!(
        !bad_dir.join("contextloom").exists(),
        "tampered archive must never be installed"
    );
}

#[test]
fn test_install_sh_ensure_is_idempotent_when_already_installed() {
    let tmp = TempDir::new().unwrap();
    let dist_dir = tmp.path().join("dist");
    let install_dir = tmp.path().join("bin");
    package_host_release(&dist_dir);

    let base_url = format!("file://{}", dist_dir.display());
    let install_script = repo_root().join("install.sh");
    let first = Command::new(&install_script)
        .args([
            "--base-url",
            &base_url,
            "--dir",
            install_dir.to_str().unwrap(),
        ])
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("initial install");
    assert!(first.status.success());

    let ensure_out = Command::new(&install_script)
        .args([
            "--ensure",
            "--dir",
            install_dir.to_str().unwrap(),
            "--base-url",
            "http://127.0.0.1:9",
        ])
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("run install.sh --ensure");
    assert!(
        ensure_out.status.success(),
        "--ensure must exit 0 without network access when installed: {}",
        String::from_utf8_lossy(&ensure_out.stderr)
    );
}

#[test]
fn test_install_sh_default_repo_and_full_github_url_resolution() {
    let tmp = TempDir::new().unwrap();
    let install_script = repo_root().join("install.sh");

    let default_out = Command::new(&install_script)
        .arg("--dry-run")
        .current_dir(tmp.path())
        .env("HOME", tmp.path())
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("run install.sh --dry-run outside git checkout");
    assert!(
        default_out.status.success(),
        "default --dry-run failed: {}",
        String::from_utf8_lossy(&default_out.stderr)
    );
    let default_stdout = String::from_utf8_lossy(&default_out.stdout);
    assert!(
        default_stdout.contains("repo=danielckv/ContextLoom\n"),
        "stdout={default_stdout}"
    );
    assert!(
        default_stdout.contains(
            "archive_url=https://github.com/danielckv/ContextLoom/releases/latest/download/contextloom-"
        ),
        "stdout={default_stdout}"
    );
    assert!(
        default_stdout
            .contains("sums_url=https://github.com/danielckv/ContextLoom/releases/latest/download/SHA256SUMS"),
        "stdout={default_stdout}"
    );

    let full_url_out = Command::new(&install_script)
        .args([
            "--dry-run",
            "--repo",
            "https://github.com/danielckv/ContextLoom/",
            "--version",
            "v0.1.0",
        ])
        .current_dir(tmp.path())
        .env("HOME", tmp.path())
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .output()
        .expect("run install.sh --dry-run with full github url");
    assert!(
        full_url_out.status.success(),
        "full-url --dry-run failed: {}",
        String::from_utf8_lossy(&full_url_out.stderr)
    );
    let full_url_stdout = String::from_utf8_lossy(&full_url_out.stdout);
    assert!(
        full_url_stdout.contains("repo=danielckv/ContextLoom\n"),
        "stdout={full_url_stdout}"
    );
    assert!(
        full_url_stdout.contains(
            "archive_url=https://github.com/danielckv/ContextLoom/releases/download/v0.1.0/contextloom-v0.1.0-"
        ),
        "stdout={full_url_stdout}"
    );
}
