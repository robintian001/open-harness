//! Sandbox escape tests (§19, minimal set).
//!
//! The local-backend cases run everywhere and assert the limits that backend
//! does enforce. The cases that need a real boundary — writes outside the
//! bind list, reads of protected files, network, and leftover processes — are
//! Linux-only and additionally gated on `BwrapSandbox::available()`, so a
//! runner without usable namespaces skips them instead of failing.

#![cfg(unix)]

use std::path::Path;
use std::time::{Duration, Instant};

use harness_sandbox::{BwrapSandbox, LocalSandbox, Sandbox, SandboxError, SandboxSpec};

/// Generous: these tests spawn processes, and CI boxes are slow.
const RUN_TIMEOUT: Duration = Duration::from_secs(30);

fn spec(command: &str, ws: &Path) -> SandboxSpec {
    SandboxSpec::shell(command)
        .cwd(ws.to_path_buf())
        .writable(ws.to_path_buf())
        .timeout(RUN_TIMEOUT)
}

/// Skip (return `None`) unless bubblewrap can actually sandbox a process here.
async fn bwrap(ws: &Path) -> Option<BwrapSandbox> {
    if !BwrapSandbox::available().await {
        eprintln!("skip: bubblewrap is not usable on this host");
        return None;
    }
    Some(BwrapSandbox::new(ws))
}

mod local_backend {
    use super::*;

    #[tokio::test]
    async fn runs_a_command_inside_the_workspace() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let out = sb.run(spec("pwd", ws.path())).await.unwrap();
        assert!(out.success(), "{out:?}");
        // The child sees the resolved workspace, not the harness cwd.
        assert_eq!(
            out.stdout.trim(),
            ws.path().canonicalize().unwrap().display().to_string()
        );
    }

    #[tokio::test]
    async fn kills_a_command_that_outlives_its_timeout() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let started = Instant::now();
        let out = sb
            .run(spec("sleep 30", ws.path()).timeout(Duration::from_millis(300)))
            .await
            .unwrap();
        assert!(out.timed_out, "{out:?}");
        assert!(!out.success());
        // Killed, not waited out.
        assert!(started.elapsed() < Duration::from_secs(10), "{started:?}");
    }

    #[tokio::test]
    async fn caps_each_stream_at_the_configured_size() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let out = sb
            .run(spec("seq 1 20000", ws.path()).max_output_bytes(1024))
            .await
            .unwrap();
        assert!(out.truncated, "{:?}", out.stdout.len());
        assert!(out.stdout.len() <= 1024, "{}", out.stdout.len());
        // The child was never blocked on a full pipe, so it finished.
        assert!(out.success(), "{out:?}");
    }

    #[tokio::test]
    async fn refuses_a_working_directory_outside_the_workspace() {
        let ws = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let err = sb
            .run(spec("pwd", ws.path()).cwd(outside.path().to_path_buf()))
            .await
            .unwrap_err();
        assert!(
            matches!(err, SandboxError::PathOutsideWorkspace(_)),
            "{err}"
        );
    }

    #[tokio::test]
    async fn refuses_a_write_target_outside_the_workspace() {
        let ws = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        // The spec itself is rejected, even though the local backend could not
        // police the write anyway (§5.2 red line).
        let err = sb
            .run(
                SandboxSpec::shell("true")
                    .cwd(ws.path().to_path_buf())
                    .writable(outside.path().to_path_buf())
                    .timeout(RUN_TIMEOUT),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, SandboxError::PathOutsideWorkspace(_)),
            "{err}"
        );
    }

    #[tokio::test]
    async fn hands_the_child_only_the_allowlisted_environment() {
        let ws = tempfile::tempdir().unwrap();
        std::env::set_var("HARNESS_ESCAPE_PROBE_SECRET", "token");
        std::env::set_var("HARNESS_ESCAPE_PROBE_PASSED", "yes");
        let sb = LocalSandbox::new(ws.path())
            .with_env_passthrough(vec!["HARNESS_ESCAPE_PROBE_PASSED".into()]);
        let out = sb
            .run(spec(
                "echo \"secret=${HARNESS_ESCAPE_PROBE_SECRET-set}\"; \
                 echo \"passed=${HARNESS_ESCAPE_PROBE_PASSED-set}\"; \
                 echo \"path=${PATH:+set}\"",
                ws.path(),
            ))
            .await
            .unwrap();
        assert!(out.stdout.contains("secret=set"), "{}", out.stdout);
        assert!(out.stdout.contains("passed=yes"), "{}", out.stdout);
        assert!(out.stdout.contains("path=set"), "{}", out.stdout);
        std::env::remove_var("HARNESS_ESCAPE_PROBE_SECRET");
        std::env::remove_var("HARNESS_ESCAPE_PROBE_PASSED");
    }

    #[tokio::test]
    async fn a_background_process_holding_the_pipes_does_not_hang_the_run() {
        let ws = tempfile::tempdir().unwrap();
        let sb = LocalSandbox::new(ws.path());
        let started = Instant::now();
        let out = sb
            .run(spec("sleep 10 & echo detached-ok", ws.path()))
            .await
            .unwrap();
        assert!(out.stdout.contains("detached-ok"), "{}", out.stdout);
        // Draining is bounded by a grace period, not by the child's children.
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "waited {:?}",
            started.elapsed()
        );
    }
}

mod bwrap_boundary {
    use super::*;

    /// Writes outside the bind list must fail inside the sandbox, even though
    /// the target directory is writable for the harness user on the host.
    #[tokio::test]
    async fn a_path_not_on_the_bind_list_stays_unwritable() {
        let ws = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let sb = match bwrap(ws.path()).await {
            Some(sb) => sb,
            None => return,
        };
        let probe = outside.path().join("escaped");
        // Precondition: the host could create it, so the denial is the
        // sandbox's doing.
        std::fs::write(&probe, b"host").unwrap();
        std::fs::remove_file(&probe).unwrap();

        // `outside` is deliberately not on the bind list.
        let out = sb
            .run(spec(&format!("touch {}", probe.display()), ws.path()))
            .await
            .unwrap();
        assert!(!out.success(), "write escaped: {out:?}");
        assert!(!probe.exists(), "the file exists after the run: {out:?}");
    }

    /// A file the harness user cannot read stays unreadable (§19 names
    /// `/etc/shadow`); running as root proves nothing, so skip.
    #[tokio::test]
    async fn protected_reads_are_not_granted() {
        let ws = tempfile::tempdir().unwrap();
        let shadow = Path::new("/etc/shadow");
        if std::fs::File::open(shadow).is_ok() {
            eprintln!("skip: /etc/shadow is readable by this user (root?)");
            return;
        }
        let sb = match bwrap(ws.path()).await {
            Some(sb) => sb,
            None => return,
        };
        // Exit 0 means "still unreadable inside", exit 9 means the sandbox
        // handed out a read it should have denied.
        let out = sb
            .run(spec("test -r /etc/shadow && exit 9; exit 0", ws.path()))
            .await
            .unwrap();
        assert_eq!(out.exit_code, Some(0), "shadow became readable: {out:?}");
    }

    /// With `network = false` the sandbox gets no route and no interface other
    /// than loopback (§5.2).
    #[tokio::test]
    async fn network_is_unavailable_when_the_spec_disables_it() {
        let ws = tempfile::tempdir().unwrap();
        let sb = match bwrap(ws.path()).await {
            Some(sb) => sb,
            None => return,
        };
        let out = sb.run(spec("cat /proc/net/dev", ws.path())).await.unwrap();
        assert!(out.success(), "{out:?}");
        let faces: Vec<&str> = out
            .stdout
            .lines()
            // Only interface rows carry a colon; the two header rows do not.
            .filter_map(|line| line.split_once(':'))
            .map(|(name, _)| name.trim())
            .collect();
        assert!(!faces.is_empty(), "no interfaces listed at all: {out:?}");
        assert!(
            faces.iter().all(|f| *f == "lo"),
            "expected only loopback, got {faces:?}"
        );

        // And an actual connect attempt fails rather than hanging.
        if Path::new("/bin/bash").exists() {
            let out = sb
                .run(spec(
                    "timeout 3 bash -c '</dev/tcp/8.8.8.8/53' && exit 9; exit 0",
                    ws.path(),
                ))
                .await
                .unwrap();
            assert_eq!(
                out.exit_code,
                Some(0),
                "an outbound connect worked: {out:?}"
            );
        }
    }

    /// A command that detaches must not survive the sandbox: under `local` a
    /// backgrounded writer would still land on disk later (§19).
    #[tokio::test]
    async fn a_detached_process_dies_with_the_namespace() {
        let ws = tempfile::tempdir().unwrap();
        let sb = match bwrap(ws.path()).await {
            Some(sb) => sb,
            None => return,
        };
        let late = ws.path().join("late");
        let started = Instant::now();
        let out = sb
            .run(spec(
                &format!("( sleep 2; touch {} ) & sleep 0.1", late.display()),
                ws.path(),
            ))
            .await
            .unwrap();
        assert!(out.success(), "{out:?}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "waited for the detached child: {:?}",
            started.elapsed()
        );
        // Longer than the detached sleep: if the process survived the
        // namespace teardown, the file would show up now.
        tokio::time::sleep(Duration::from_millis(2_600)).await;
        assert!(!late.exists(), "a background process outlived the sandbox");
    }

    /// The environment policy is the same one the local backend applies.
    #[tokio::test]
    async fn the_host_environment_does_not_leak_in() {
        let ws = tempfile::tempdir().unwrap();
        let sb = match bwrap(ws.path()).await {
            Some(sb) => sb,
            None => return,
        };
        std::env::set_var("HARNESS_ESCAPE_PROBE_SECRET", "token");
        let out = sb
            .run(spec(
                "echo \"secret=${HARNESS_ESCAPE_PROBE_SECRET-set}\"; echo \"path=${PATH:+set}\"",
                ws.path(),
            ))
            .await
            .unwrap();
        assert!(out.stdout.contains("secret=set"), "{}", out.stdout);
        assert!(out.stdout.contains("path=set"), "{}", out.stdout);
        std::env::remove_var("HARNESS_ESCAPE_PROBE_SECRET");
    }

    /// Swapping the backend must not change what a well-behaved command sees,
    /// which is what lets `auto` fall back (§5.2).
    #[tokio::test]
    async fn an_ordinary_command_behaves_as_it_does_locally() {
        let ws = tempfile::tempdir().unwrap();
        let sb = match bwrap(ws.path()).await {
            Some(sb) => sb,
            None => return,
        };
        let local = LocalSandbox::new(ws.path());
        let inside = spec("echo bound; pwd", ws.path());
        let via_bwrap = sb.run(inside.clone()).await.unwrap();
        let via_local = local.run(inside).await.unwrap();
        assert!(via_bwrap.success(), "{via_bwrap:?}");
        assert_eq!(
            via_bwrap.stdout.trim_end(),
            via_local.stdout.trim_end(),
            "backend divergence"
        );
        // Writables really are writable.
        let wrote = sb
            .run(spec("printf ok > note.txt", ws.path()))
            .await
            .unwrap();
        assert!(wrote.success(), "{wrote:?}");
        assert_eq!(
            std::fs::read_to_string(ws.path().join("note.txt")).unwrap(),
            "ok"
        );
    }
}
