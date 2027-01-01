//! Thin entry point: `bedrock_compute::run` holds the host so `bedrock-sim` runs the same code (B-23a).

#[tokio::main]
async fn main() -> Result<(), bedrock_lib::node::ConfigError> {
    // Before any tenant data: no core file of this process, which holds keys and plaintext, nor of workerd, which
    // inherits the limit. A piped `core_pattern` ignores it (docs/deployment/security.md, "Compute hosts: core dumps").
    #[cfg(all(target_os = "linux", not(madsim)))]
    {
        let none = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: setrlimit only reads `none`.
        if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &none) } != 0 {
            return Err(bedrock_lib::node::ConfigError(format!(
                "disabling core dumps: {}",
                std::io::Error::last_os_error()
            )));
        }
    }
    bedrock_lib::node::init_tracing();
    bedrock_compute::run(bedrock_lib::node::load()?).await
}
