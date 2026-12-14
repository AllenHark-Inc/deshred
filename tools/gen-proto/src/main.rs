fn main() {
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .out_dir("src/generated")
        .compile_protos(&["proto/shredstream.proto"], &["proto"])
        .expect("compile proto/shredstream.proto");
    eprintln!("wrote src/generated/shredstream.rs");
}
