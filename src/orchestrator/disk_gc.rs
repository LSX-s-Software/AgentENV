//! Coordinate the cache owners against one filesystem budget at a time.
//! Runtime pins and eviction eligibility remain the responsibility of each owner.
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use tracing::{debug, info, warn};

use crate::cfg::AppConfig;
use crate::filesystem::Space;
use crate::image::cache::ImageCacheService;
use crate::sandbox::UblkDeviceManager;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Orphans,
    RemoteBlocks,
    MemoryBlocks,
    Commits,
}

impl Stage {
    fn label(self) -> &'static str {
        match self {
            Self::Orphans => "orphans",
            Self::RemoteBlocks => "remote_blocks",
            Self::MemoryBlocks => "memory_blocks",
            Self::Commits => "commits",
        }
    }
}

pub(super) struct DiskGc {
    high: f64,
    low: f64,
    active: HashSet<u64>,
    stages: [(Stage, PathBuf); 4],
    pub interval: Duration,
}

impl DiskGc {
    pub fn new(config: &AppConfig) -> Option<Self> {
        let gc = &config.image.cache.gc;
        let high = gc.disk_high_watermark_ratio?;
        let low = gc.disk_low_watermark_ratio?;
        let layout = config.image_cache_layout();
        Some(Self {
            high,
            low,
            active: HashSet::new(),
            stages: [
                (Stage::Orphans, layout.commit_store.clone()),
                (Stage::RemoteBlocks, layout.remote_blocks_dir),
                (Stage::MemoryBlocks, layout.memory_blocks_dir),
                (Stage::Commits, layout.commit_store),
            ],
            interval: Duration::from_secs(gc.disk_check_interval_secs),
        })
    }

    pub async fn check(&mut self, config: &AppConfig, image: &ImageCacheService) {
        self.check_with(Space::read, |stage, dev, target| async move {
            match stage {
                Stage::Orphans => image.reclaim_on(dev, 0).await,
                Stage::Commits => image.reclaim_on(dev, target).await,
                Stage::RemoteBlocks | Stage::MemoryBlocks => {
                    let global = if stage == Stage::RemoteBlocks {
                        &config.ublk.overlaybd.global_config_path
                    } else {
                        &config.memory_snapshot.overlaybd_global_config_path
                    };
                    UblkDeviceManager::reclaim_cache(global, dev, target).await
                }
            }
        })
        .await;
    }

    async fn check_with<F: std::future::Future<Output = Result<(usize, u64)>> + Send>(
        &mut self,
        mut sample: impl FnMut(&Path) -> std::io::Result<Space>,
        mut reclaim: impl FnMut(Stage, u64, u64) -> F,
    ) {
        for (stage, path) in &self.stages {
            // Cache directories are created lazily. A missing directory owns no bytes.
            let before = match sample(path) {
                Ok(space) => space,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    warn!(path = %path.display(), %error, "failed to sample cache filesystem");
                    continue;
                }
            };
            let target = update(&mut self.active, self.high, self.low, before);
            if target == 0 {
                continue;
            }
            let cache = stage.label();
            let dev = before.dev;
            let result = reclaim(*stage, dev, target).await;
            let (entries, bytes) = match result {
                Ok(stats) => stats,
                Err(error) => {
                    warn!(cache, dev, %error, "pressure reclaim failed");
                    (0, 0)
                }
            };
            metrics::counter!("agentenv_cache_pressure_passes_total", "cache" => cache)
                .increment(1);
            metrics::counter!("agentenv_cache_pressure_reclaimed_bytes_total", "cache" => cache)
                .increment(bytes);
            // Logical eviction can release less space than expected (sparse
            // files, hard links, concurrent writers). Always consult statvfs.
            let after = match sample(path) {
                Ok(space) if space.dev == dev => space,
                _ => {
                    warn!(cache, dev, "cannot verify cache filesystem after reclaim");
                    continue;
                }
            };
            update(&mut self.active, self.high, self.low, after);
            if entries > 0 {
                info!(
                    cache,
                    dev,
                    target,
                    entries,
                    bytes,
                    available_before = before.available,
                    available_after = after.available,
                    "cache pressure reclaim complete"
                );
            } else {
                debug!(cache, dev, target, "no eligible cache entries reclaimed");
            }
        }
        metrics::gauge!("agentenv_cache_pressure_filesystems").set(self.active.len() as f64);
    }
}

fn update(active: &mut HashSet<u64>, high: f64, low: f64, space: Space) -> u64 {
    let dev = space.dev;
    let used = space.total - space.available;
    let low_bytes = (space.total as f64 * low).floor() as u64;
    if used <= low_bytes {
        if active.remove(&dev) {
            info!(
                dev,
                used,
                total = space.total,
                "cache filesystem pressure cleared"
            );
        }
        return 0;
    }
    if !active.contains(&dev) {
        if (used as f64) < space.total as f64 * high {
            return 0;
        }
        active.insert(dev);
        info!(
            dev,
            used,
            total = space.total,
            "cache filesystem under pressure"
        );
    }
    used - low_bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn space(dev: u64, used: u64) -> Space {
        Space {
            dev,
            total: 100,
            used,
            available: 100 - used,
        }
    }

    #[tokio::test]
    async fn pressure_is_per_filesystem_and_measured_between_stages() {
        let mut gc = DiskGc {
            high: 0.75,
            low: 0.65,
            active: HashSet::new(),
            interval: Duration::from_secs(10),
            stages: [
                (Stage::Orphans, "a".into()),
                (Stage::RemoteBlocks, "a".into()),
                (Stage::MemoryBlocks, "b".into()),
                (Stage::Commits, "a".into()),
            ],
        };
        let mut samples = [80, 80, 80, 65, 65].into_iter();
        let mut calls = vec![];
        gc.check_with(
            |path| {
                Ok(if path == Path::new("b") {
                    space(2, 74)
                } else {
                    space(1, samples.next().unwrap())
                })
            },
            |stage, dev, target| {
                calls.push((stage, dev, target));
                std::future::ready(Ok((1, 999)))
            },
        )
        .await;
        assert_eq!(
            calls,
            [(Stage::Orphans, 1, 15), (Stage::RemoteBlocks, 1, 15)]
        );
        assert!(gc.active.is_empty());

        calls.clear();
        gc.check_with(
            |path| {
                Ok(if path == Path::new("b") {
                    space(2, 70)
                } else {
                    space(1, 75)
                })
            },
            |stage, dev, target| {
                calls.push((stage, dev, target));
                if stage == Stage::RemoteBlocks {
                    return std::future::ready(Err(anyhow::anyhow!("daemon unavailable")));
                }
                std::future::ready(Ok((0, 0)))
            },
        )
        .await;
        assert_eq!(
            calls,
            [
                (Stage::Orphans, 1, 10),
                (Stage::RemoteBlocks, 1, 10),
                (Stage::Commits, 1, 10)
            ]
        );
        gc.check_with(
            |_| Err(std::io::ErrorKind::PermissionDenied.into()),
            |_, _, _| async { panic!("invalid sample") },
        )
        .await;
        assert_eq!(update(&mut gc.active, 0.75, 0.65, space(1, 70)), 5);
        assert_eq!(update(&mut gc.active, 0.75, 0.65, space(1, 65)), 0);
        assert_eq!(update(&mut gc.active, 0.75, 0.65, space(1, 70)), 0);
    }
}
