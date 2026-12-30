fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "proto/event.proto";
    println!("cargo:rerun-if-changed={schema}");
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    prost_build::Config::new()
        .file_descriptor_set_path(out.join("event_descriptor.bin"))
        .compile_protos(&[schema], &["proto"])?;
    Ok(())
}
