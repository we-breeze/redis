fn main() {
    const SOCKET: &str = "BRZ_REPLAY_TIMER_SOCKET";
    println!("cargo:rerun-if-env-changed={SOCKET}");
    println!("cargo:rustc-check-cfg=cfg(brz_replay_enabled)");
    if let Some(path) = std::env::var_os(SOCKET) {
        assert!(
            path.to_str().is_some_and(|path| !path.is_empty()),
            "{SOCKET} must be a nonempty UTF-8 socket path when set at build time"
        );
        println!("cargo:rustc-cfg=brz_replay_enabled");
    }
}
