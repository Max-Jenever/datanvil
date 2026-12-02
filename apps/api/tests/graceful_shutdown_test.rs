use std::env;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

/// Отправляет SIGTERM процессу по PID
fn send_sigterm(pid: u32) {
    Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .output()
        .expect("Failed to send SIGTERM");
}

/// Ждёт завершения процесса с таймаутом.
/// Возвращает (успешно_завершился, код_выхода_или_сигнал)
fn wait_for_graceful_exit(process: &mut std::process::Child, timeout_secs: u64) -> (bool, String) {
    let start = std::time::Instant::now();
    loop {
        match process.try_wait() {
            Ok(Some(status)) => {
                let info = if status.success() {
                    format!("exit status: {}", status)
                } else if let Some(code) = status.code() {
                    format!("exit code: {}", code)
                } else {
                    format!("signal: {}", status)
                };
                return (status.success(), info);
            }
            Ok(None) => {
                if start.elapsed() > Duration::from_secs(timeout_secs) {
                    let _ = process.kill();
                    return (false, "timeout".to_string());
                }
                thread::sleep(Duration::from_millis(500));
            }
            Err(e) => {
                return (false, format!("error: {}", e));
            }
        }
    }
}

/// Проверяет, что завершение было graceful (exit code 0 или SIGTERM)
fn is_graceful_shutdown(success: bool, info: &str) -> bool {
    success || info.contains("signal: 15") || info.contains("SIGTERM")
}

/// Получает путь к бинарнику worker
fn get_worker_binary_path() -> PathBuf {
    if let Ok(path) = env::var("CARGO_BIN_EXE_worker") {
        return PathBuf::from(path);
    }
    let manifest_dir = env::var("CARGO_MANIFEST_DIR").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(manifest_dir)
        .join("../../target/debug/worker")
        .canonicalize()
        .unwrap_or_else(|_| PathBuf::from("../../target/debug/worker"))
}

#[test]
fn test_api_graceful_shutdown() {
    let api_bin = env::var("CARGO_BIN_EXE_api").expect("CARGO_BIN_EXE_api not set");
    println!("API binary path: {}", api_bin);
    assert!(PathBuf::from(&api_bin).exists(), "API binary not found");

    let mut api_process = Command::new(&api_bin)
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Failed to start API binary");

    let api_pid = api_process.id();
    println!("API binary started with PID: {}", api_pid);

    thread::sleep(Duration::from_secs(5));

    match api_process.try_wait() {
        Ok(Some(status)) => {
            let mut stderr_buf = String::new();
            if let Some(mut stderr) = api_process.stderr.take() {
                use std::io::Read;
                let _ = stderr.read_to_string(&mut stderr_buf);
            }
            panic!(
                "API exited prematurely with status: {}\nStderr: {}",
                status, stderr_buf
            );
        }
        Ok(None) => {
            println!("API is running");
        }
        Err(e) => panic!("Error checking API status: {}", e),
    }

    let output = Command::new("curl")
        .args([
            "-s",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            "--connect-timeout",
            "2",
            "-X",
            "POST",
            "http://localhost:8080/v1/events",
            "-H",
            "Content-Type: application/json",
            "-d",
            r#"[{"service":"test","metric":"shutdown","value":42.0}]"#,
        ])
        .output()
        .expect("Failed to send event");

    let status_code = String::from_utf8_lossy(&output.stdout);
    println!("Event response status: {}", status_code);
    assert_eq!(
        status_code, "202",
        "API should accept events before shutdown"
    );

    send_sigterm(api_pid);
    println!("SIGTERM sent to API (PID: {})", api_pid);

    let (success, info) = wait_for_graceful_exit(&mut api_process, 15);
    println!("API shutdown result: {}", info);

    assert!(
        is_graceful_shutdown(success, &info),
        "API should exit gracefully (code 0 or SIGTERM)"
    );
}

#[test]
fn test_worker_graceful_shutdown() {
    let worker_bin = get_worker_binary_path();
    println!("Worker binary path: {}", worker_bin.display());
    assert!(worker_bin.exists(), "Worker binary not found");

    let mut worker_process = Command::new(&worker_bin)
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Failed to start Worker binary");

    let worker_pid = worker_process.id();
    println!("Worker binary started with PID: {}", worker_pid);

    thread::sleep(Duration::from_secs(5));

    match worker_process.try_wait() {
        Ok(Some(status)) => {
            let mut stderr_buf = String::new();
            if let Some(mut stderr) = worker_process.stderr.take() {
                use std::io::Read;
                let _ = stderr.read_to_string(&mut stderr_buf);
            }
            panic!(
                "Worker exited prematurely with status: {}\nStderr: {}",
                status, stderr_buf
            );
        }
        Ok(None) => {
            println!("Worker is running");
        }
        Err(e) => panic!("Error checking Worker status: {}", e),
    }

    send_sigterm(worker_pid);
    println!("SIGTERM sent to Worker (PID: {})", worker_pid);

    let (success, info) = wait_for_graceful_exit(&mut worker_process, 15);
    println!("Worker shutdown result: {}", info);

    assert!(
        is_graceful_shutdown(success, &info),
        "Worker should exit gracefully (code 0 or SIGTERM)"
    );
}
