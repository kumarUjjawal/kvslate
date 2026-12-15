//! AWS tests are explicitly selected and write only below a unique scratch prefix.

use std::sync::Arc;

use slatedb::object_store::{ObjectStore, path::Path};

pub fn s3_store() -> Arc<dyn ObjectStore> {
    let bucket = std::env::var("KVSLATE_S3_BUCKET").expect("set KVSLATE_S3_BUCKET");
    let region = std::env::var("AWS_REGION").expect("set AWS_REGION");
    kvslate::operations::s3_store(&bucket, &region).expect("build scratch S3 store")
}

pub fn unique_s3_prefix(case: &str) -> Path {
    let root = Path::parse(
        std::env::var("KVSLATE_S3_PREFIX").expect("set KVSLATE_S3_PREFIX for scratch tests"),
    )
    .expect("valid scratch prefix");
    assert!(
        !root.as_ref().is_empty(),
        "give scratch tests a dedicated parent prefix"
    );
    root.join(format!("qualification-{case}-{}", uuid::Uuid::new_v4()))
}
