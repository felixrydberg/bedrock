// Compiles the node-to-node protocols in `proto/`.
fn main() {
    println!("cargo:rerun-if-changed=proto/replication.proto");
    println!("cargo:rerun-if-changed=proto/volume.proto");
    println!("cargo:rerun-if-changed=proto/artifact.proto");
    println!("cargo:rerun-if-changed=proto/workers.proto");
    println!("cargo:rerun-if-changed=proto/analytics.proto");
    // SAFETY: build scripts are single-threaded.
    unsafe { std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path().unwrap()) };
    tonic_build::configure()
        // Keep ordinary actor requests small when the optional socket event carries an owner route.
        .boxed(".bedrock.volume.InvokeRequest.socket")
        .boxed(".bedrock.volume.HttpRequest.socket")
        // A volume entry may carry 200 MiB, and its writer sends it to three slots: they share its values (#208).
        .bytes([
            ".bedrock.replication.Delivery.events",
            ".bedrock.volume.Change.value",
            ".bedrock.artifact",
            ".bedrock.analytics.WalEntry.ciphertext",
        ])
        // Ordered maps encode the same bytes on every run, which a replayed seed needs.
        .btree_map([".", ".bedrock.analytics.CatalogRoot.watermarks"])
        .compile_protos(
            &[
                "proto/replication.proto",
                "proto/volume.proto",
                "proto/artifact.proto",
                "proto/workers.proto",
                "proto/analytics.proto",
            ],
            &["proto"],
        )
        .unwrap();
}
