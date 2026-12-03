//! Tests full refresh of private manual pools through real asynchronous watcher work.

use super::*;

async fn wait_for_rescan(queue: &SmartQueue) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while queue.root_index.rescan_running() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background refresh should finish");
}

#[tokio::test]
async fn manual_queue_rescan_replaces_deleted_selection_and_accepts_empty_results() {
    let root = unique_test_dir("manual-rescan");
    let selected = root.join("selected.png");
    let added = root.join("added.png");
    image::RgbaImage::new(2, 2).save(&selected).unwrap();
    let shared = media_index::shared_root_index(&root);
    let mut queue = SmartQueue::new_manual_from_pool(
        &root,
        vec![selected.clone()],
        0,
        crate::orchestration::SortingStrategy::Ascending,
        test_cache(),
    )
    .unwrap();
    assert!(
        shared.snapshot().entries.is_empty(),
        "partial pool is private"
    );
    fs::remove_file(selected).unwrap();
    image::RgbaImage::new(2, 2).save(&added).unwrap();
    queue.apply_pool_events(vec![crate::cache::PoolEvent::Rescan(root.clone())]);
    wait_for_rescan(&queue).await;
    assert_eq!(queue.pick_next(), Some(added.clone()));
    assert_eq!(queue.pool, vec![added.clone()]);

    fs::remove_file(added).unwrap();
    queue.apply_pool_events(vec![crate::cache::PoolEvent::Rescan(root.clone())]);
    wait_for_rescan(&queue).await;
    assert_eq!(queue.pick_next(), None);
    assert!(queue.pool.is_empty());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn depth_sidecar_is_excluded_when_restoring_and_updating_the_pool() {
    let root = unique_test_dir("depth-sidecar-pool");
    let wallpaper = root.join("wall.png");
    let depth = root.join("wall.depth.png");
    for path in [&wallpaper, &depth] {
        image::RgbaImage::new(2, 2).save(path).unwrap();
    }
    let cache = test_cache();
    cache
        .set_cached_pool(&root, &[wallpaper.clone(), depth.clone()])
        .unwrap();
    let mut queue = SmartQueue::new_with_cache(
        &root,
        0,
        crate::orchestration::SortingStrategy::Ascending,
        cache,
        None,
    )
    .await
    .unwrap();
    wait_for_rescan(&queue).await;
    assert_eq!(queue.pool.as_slice(), std::slice::from_ref(&wallpaper));
    queue.apply_pool_events(vec![
        crate::cache::PoolEvent::Added(depth.clone()),
        crate::cache::PoolEvent::Modified(depth),
    ]);
    assert_eq!(queue.pool, [wallpaper]);
    fs::remove_dir_all(root).unwrap();
}
