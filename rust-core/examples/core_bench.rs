//! Disk-backed microbenchmarks. Run with `cargo run --release --example core_bench`.
use anyhow::Result;
use rust_core::database::{self, Mapping};
use std::{hint::black_box, time::Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let db = database::connect(directory.path().join("bench.db").to_str().unwrap()).await?;
    database::upsert_user(&db, 1, Some("example"), "Example", None, None).await?;
    sqlx::query("UPDATE users SET thread_id=10 WHERE user_id=1")
        .execute(&db)
        .await?;

    // Warm the connection pool and SQLite statement caches before timing.
    for _ in 0..100 {
        black_box(database::get_user(&db, 1).await?);
    }
    let start = Instant::now();
    for _ in 0..1000 {
        black_box(database::upsert_user(&db, 1, Some("example"), "Example", None, None).await?);
    }
    println!(
        "upsert_user: {:.2} us/op",
        start.elapsed().as_secs_f64() * 1e6 / 1000.0
    );

    let mut next = 1;
    for (size, iterations) in [(1, 200), (10, 100), (1000, 10)] {
        let mut samples = Vec::new();
        for _ in 0..iterations {
            let mappings: Vec<_> = (0..size)
                .map(|offset| Mapping {
                    user_id: 1,
                    user_chat_id: 1,
                    user_message_id: next + offset,
                    admin_chat_id: -100,
                    admin_message_id: next + offset,
                    thread_id: 10,
                    origin_side: "user".into(),
                })
                .collect();
            let start = Instant::now();
            database::save_mappings(&db, &mappings).await?;
            samples.push(start.elapsed());
            next += size;
        }
        samples.sort_unstable();
        println!(
            "save_mappings/{size}: {:.2} us/batch median ({iterations} batches)",
            samples[samples.len() / 2].as_secs_f64() * 1e6
        );
    }
    db.close().await;
    Ok(())
}
