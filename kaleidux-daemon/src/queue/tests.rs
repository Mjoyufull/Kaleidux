use super::*;
use std::collections::HashSet;
use std::fs;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};

#[path = "rescan_tests.rs"]
mod rescan_tests;

fn empty_stats() -> LoveitData {
    LoveitData {
        files: lru::LruCache::new(NonZeroUsize::new(STATS_LRU_CAP).unwrap()),
        playlists: HashMap::new(),
        blacklist: std::collections::HashSet::new(),
    }
}

#[cfg(not(any(
    feature = "backend-ffmpeg",
    feature = "backend-mpv",
    feature = "backend-appsink"
)))]
#[test]
fn minimal_static_filters_video_from_discovery_and_seeded_pools() {
    let dir = unique_test_dir("minimal-static");
    let image = dir.join("image.png");
    let video = dir.join("video.webm");
    let web = dir.join("local.html");
    let mut bytes = [0_u8; 16];
    bytes[..4].copy_from_slice(&[0x89, 0x50, 0x4e, 0x47]);
    fs::write(&image, bytes).unwrap();
    bytes[..4].copy_from_slice(&[0x1a, 0x45, 0xdf, 0xa3]);
    fs::write(&video, bytes).unwrap();
    fs::write(&web, "<p>Kaleidux</p>").unwrap();
    let mut expected = vec![image.clone()];
    if cfg!(feature = "wallpaper-web") {
        expected.push(web.clone());
    }
    let cache = test_cache();
    let (mut pool, _) =
        SmartQueue::discover_content(&dir, &HashSet::new(), cache.clone(), None).unwrap();
    pool.sort_unstable();
    assert_eq!(pool, expected);
    let queue = SmartQueue::new_from_pool(
        &dir,
        vec![image, video, web],
        50,
        crate::orchestration::SortingStrategy::Random,
        cache,
    )
    .unwrap();
    assert_eq!(queue.pool, expected);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn selected_image_overrides_random_and_preserves_back_forward_history() {
    let dir = unique_test_dir("selected-history");
    let a = dir.join("a.png");
    let b = dir.join("b.png");
    let external = dir.join("external.png");
    for path in [&a, &b, &external] {
        image::RgbImage::new(2, 2).save(path).unwrap();
    }
    for strategy in [
        crate::orchestration::SortingStrategy::Random,
        crate::orchestration::SortingStrategy::Ascending,
    ] {
        let mut queue = make_test_queue(
            vec![a.clone(), b.clone()],
            strategy,
            0,
            HashMap::from([
                (a.clone(), ContentType::Image),
                (b.clone(), ContentType::Image),
            ]),
        );
        queue.enqueue_selected_image(a.clone());
        assert_eq!(queue.pick_next(), Some(a.clone()));
        queue.enqueue_selected_image(b.clone());
        assert_eq!(queue.pick_next(), Some(b.clone()));
        assert_eq!(queue.pool.len(), 2);
        queue.enqueue_selected_image(external.clone());
        assert_eq!(
            queue.peek_next(),
            Some((external.clone(), ContentType::Image))
        );
        assert_eq!(queue.pick_next(), Some(external.clone()));
        assert_eq!(queue.pick_prev(), Some(b.clone()));
        queue.root_index.replace(
            &[a.clone(), b.clone()],
            &HashMap::from([
                (a.clone(), ContentType::Image),
                (b.clone(), ContentType::Image),
            ]),
        );
        assert_eq!(queue.pick_next(), Some(external.clone()));
        assert_eq!(queue.pool.len(), 3);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn selected_images_respect_alias_blacklists_and_missing_files_on_refresh() {
    let dir = unique_test_dir("selected-blacklist");
    let path = dir.join("image.png");
    let alias = dir.join("alias.png");
    fs::write(&path, b"fixture").unwrap();
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    let mut queue = make_test_queue(
        Vec::new(),
        crate::orchestration::SortingStrategy::Random,
        0,
        HashMap::new(),
    );
    queue.enqueue_selected_image(path.clone());
    queue.stats.blacklist.insert(alias);
    queue.root_index.replace(
        std::slice::from_ref(&path),
        &HashMap::from([(path.clone(), ContentType::Image)]),
    );
    assert_eq!(queue.pick_next(), None);
    queue.enqueue_selected_image(path.clone());
    assert!(queue.selected_images.is_empty());
    queue.stats.blacklist.clear();
    queue.enqueue_selected_image(path.clone());
    fs::remove_file(&path).unwrap();
    queue.root_index.replace(&[], &HashMap::new());
    assert_eq!(queue.pick_next(), None);
    assert!(queue.selected_images.is_empty());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn missing_active_playlist_does_not_expand_to_root_after_refresh() {
    let path = PathBuf::from("/a.png");
    let types = HashMap::from([(path.clone(), ContentType::Image)]);
    let mut queue = make_test_queue(
        vec![path.clone()],
        crate::orchestration::SortingStrategy::Random,
        0,
        types.clone(),
    );
    queue.active_playlist = Some("deleted".into());
    queue.root_index.replace(&[path], &types);
    assert_eq!(queue.pick_next(), None);
    assert!(queue.pool.is_empty());
}

#[test]
fn selected_image_retention_deduplicates_and_evicts_oldest_on_refresh() {
    let dir = unique_test_dir("selected-cap");
    let paths: Vec<_> = (0..51).map(|i| dir.join(format!("{i:02}.png"))).collect();
    let mut queue = make_test_queue(
        Vec::new(),
        crate::orchestration::SortingStrategy::Ascending,
        0,
        HashMap::new(),
    );
    for path in &paths {
        fs::write(path, b"fixture").unwrap();
        queue.enqueue_selected_image(path.clone());
    }
    assert_eq!(queue.selected_images.len(), 50);
    assert!(!queue.selected_images.contains(&paths[0]));
    queue.enqueue_selected_image(paths[1].clone());
    assert_eq!(queue.selected_images.len(), 50);
    assert_eq!(queue.selected_images.back(), Some(&paths[1]));
    queue.root_index.replace(&[], &HashMap::new());
    queue.sync_root_index_if_needed();
    assert_eq!(queue.pool.len(), 50);
    assert!(!queue.pool.contains(&paths[0]));
    assert!(queue.pool.windows(2).all(|pair| pair[0] < pair[1]));
    fs::remove_dir_all(dir).unwrap();
}

fn make_test_queue(
    pool: Vec<PathBuf>,
    strategy: crate::orchestration::SortingStrategy,
    video_ratio: u8,
    content_type_cache: HashMap<PathBuf, ContentType>,
) -> SmartQueue {
    let root_path = PathBuf::from(format!(
        "/tmp/kaleidux-queue-unit-root-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let root_index = media_index::shared_root_index(&root_path);
    let root_generation = root_index
        .install_if_empty(&pool, &content_type_cache)
        .generation;
    SmartQueue {
        current_index: SmartQueue::fallback_current_index(strategy, pool.len()),
        planned_sequential_type: None,
        pool,
        stats: empty_stats(),
        video_ratio,
        strategy,
        history: VecDeque::new(),
        forward_history: VecDeque::new(),
        preference_outputs: Vec::new(),
        explicit_excerpt_lengths: HashMap::new(),
        excerpt_length_ns: None,
        excerpt_plans: HashMap::new(),
        explicit_selection: None,
        selected_images: VecDeque::new(),
        root_path,
        active_playlist: None,
        cache: test_cache(),
        pending_stats_updates: HashMap::new(),
        content_type_cache,
        root_index,
        root_generation,
    }
}

fn unique_test_dir(name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kaleidux-queue-test-{}-{}-{}",
        name,
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn test_cache() -> Arc<FileCache> {
    let db_path = unique_test_dir("cache-db").join("cache.redb");
    Arc::new(FileCache::new_test(&db_path).unwrap())
}

#[test]
#[ignore = "explicit 100k-file Phase 7 discovery gate"]
fn discovery_handles_100k_files_with_one_root_index() {
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let root = unique_test_dir("100k-discovery");
    let _cleanup = Cleanup(root.clone());
    let header = [0x89, b'P', b'N', b'G', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    for directory in 0..100_u32 {
        let shard = root.join(format!("{directory:03}"));
        std::fs::create_dir(&shard).expect("shard directory");
        for file in 0..1_000_u32 {
            std::fs::write(shard.join(format!("{file:04}.png")), header).expect("fixture file");
        }
    }

    let root_index = media_index::shared_root_index(&root);
    let cache = test_cache();
    let (pool, content_types) =
        SmartQueue::discover_content(&root, &std::collections::HashSet::new(), cache, None)
            .expect("100k discovery should complete");

    assert_eq!(pool.len(), 100_000);
    assert_eq!(content_types.len(), 100_000);
    let snapshot = root_index.snapshot();
    assert_eq!(snapshot.entries.len(), 100_000);
}

#[test]
fn bmff_images_require_an_avif_brand_and_videos_require_a_backend() {
    let dir = unique_test_dir("bmff-brands");
    for (name, major, compatible, expected) in [
        ("still", *b"avif", *b"mif1", Some(ContentType::Image)),
        ("sequence", *b"avis", *b"msf1", Some(ContentType::Image)),
        ("compatible", *b"mif1", *b"avif", Some(ContentType::Image)),
        ("heif", *b"mif1", *b"heic", None),
        ("heic", *b"heic", *b"mif1", None),
        (
            "video",
            *b"isom",
            *b"mp42",
            ContentType::Video.supported().then_some(ContentType::Video),
        ),
    ] {
        let path = dir.join(format!("{name}.mp4"));
        let mut header = Vec::from(20_u32.to_be_bytes());
        header.extend_from_slice(b"ftyp");
        header.extend_from_slice(&major);
        header.extend_from_slice(&[0; 4]);
        header.extend_from_slice(&compatible);
        fs::write(&path, header).unwrap();
        assert_eq!(super::media_probe::probe(&path), expected, "{name}");
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn new_from_pool_populates_content_type_cache_for_reused_pool() {
    let dir = unique_test_dir("content-cache");
    let image = dir.join("a.jpg");
    let video = dir.join("b.mp4");

    let mut jpeg = [0u8; 16];
    jpeg[..3].copy_from_slice(&[0xFF, 0xD8, 0xFF]);
    let mut mp4 = [0u8; 16];
    mp4[4..8].copy_from_slice(b"ftyp");
    mp4[8..12].copy_from_slice(b"isom");
    fs::write(&image, jpeg).unwrap();
    fs::write(&video, mp4).unwrap();

    let queue = SmartQueue::new_from_pool(
        &dir,
        vec![image.clone(), video.clone()],
        75,
        crate::orchestration::SortingStrategy::Loveit,
        test_cache(),
    )
    .unwrap();

    assert_eq!(
        queue.content_type_cache.get(&image),
        Some(&ContentType::Image)
    );
    assert_eq!(
        queue.content_type_cache.get(&video),
        ContentType::Video
            .supported()
            .then_some(&ContentType::Video)
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ascending_sequential_honors_images_only_ratio() {
    let img_a = PathBuf::from("a.jpg");
    let img_b = PathBuf::from("b.jpg");
    let vid_a = PathBuf::from("c.mp4");
    let vid_b = PathBuf::from("d.mp4");
    let pool = vec![img_a.clone(), img_b.clone(), vid_a, vid_b];
    let content_type_cache = HashMap::from([
        (img_a.clone(), ContentType::Image),
        (img_b.clone(), ContentType::Image),
        (PathBuf::from("c.mp4"), ContentType::Video),
        (PathBuf::from("d.mp4"), ContentType::Video),
    ]);
    let mut queue = make_test_queue(
        pool,
        crate::orchestration::SortingStrategy::Ascending,
        0,
        content_type_cache,
    );

    assert_eq!(queue.pick_next(), Some(img_a));
    assert_eq!(queue.pick_next(), Some(img_b));
}

#[test]
fn ascending_sequential_honors_videos_only_ratio() {
    let pool = vec![
        PathBuf::from("a.jpg"),
        PathBuf::from("b.jpg"),
        PathBuf::from("c.mp4"),
        PathBuf::from("d.mp4"),
    ];
    let content_type_cache = HashMap::from([
        (PathBuf::from("a.jpg"), ContentType::Image),
        (PathBuf::from("b.jpg"), ContentType::Image),
        (PathBuf::from("c.mp4"), ContentType::Video),
        (PathBuf::from("d.mp4"), ContentType::Video),
    ]);
    let mut queue = make_test_queue(
        pool,
        crate::orchestration::SortingStrategy::Ascending,
        100,
        content_type_cache,
    );

    assert_eq!(queue.pick_next(), Some(PathBuf::from("c.mp4")));
    assert_eq!(queue.pick_next(), Some(PathBuf::from("d.mp4")));
}

#[test]
fn descending_sequential_honors_videos_only_ratio() {
    let pool = vec![
        PathBuf::from("a.jpg"),
        PathBuf::from("b.jpg"),
        PathBuf::from("c.mp4"),
        PathBuf::from("d.mp4"),
    ];
    let content_type_cache = HashMap::from([
        (PathBuf::from("a.jpg"), ContentType::Image),
        (PathBuf::from("b.jpg"), ContentType::Image),
        (PathBuf::from("c.mp4"), ContentType::Video),
        (PathBuf::from("d.mp4"), ContentType::Video),
    ]);
    let mut queue = make_test_queue(
        pool,
        crate::orchestration::SortingStrategy::Descending,
        100,
        content_type_cache,
    );

    assert_eq!(queue.pick_next(), Some(PathBuf::from("d.mp4")));
    assert_eq!(queue.pick_next(), Some(PathBuf::from("c.mp4")));
}

#[test]
fn sequential_peek_upcoming_images_skips_videos_and_wraps() {
    let img_a = PathBuf::from("a.jpg");
    let img_b = PathBuf::from("b.jpg");
    let img_c = PathBuf::from("c.jpg");
    let vid_a = PathBuf::from("d.mp4");
    let pool = vec![img_a.clone(), vid_a.clone(), img_b.clone(), img_c.clone()];
    let content_type_cache = HashMap::from([
        (img_a.clone(), ContentType::Image),
        (img_b.clone(), ContentType::Image),
        (img_c.clone(), ContentType::Image),
        (vid_a, ContentType::Video),
    ]);
    let queue = make_test_queue(
        pool,
        crate::orchestration::SortingStrategy::Ascending,
        50,
        content_type_cache,
    );

    assert_eq!(queue.peek_upcoming_images(3), vec![img_a, img_b, img_c]);
}

#[test]
fn non_sequential_peek_upcoming_images_returns_no_deterministic_lookahead() {
    let img = PathBuf::from("a.jpg");
    let content_type_cache = HashMap::from([(img.clone(), ContentType::Image)]);
    let queue = make_test_queue(
        vec![img.clone()],
        crate::orchestration::SortingStrategy::Random,
        0,
        content_type_cache,
    );

    assert!(queue.peek_upcoming_images(4).is_empty());
}

#[test]
fn loveit_peek_upcoming_images_prioritizes_high_weight_images() {
    let img_a = PathBuf::from("a.jpg");
    let img_b = PathBuf::from("b.jpg");
    let img_c = PathBuf::from("c.jpg");
    let vid_a = PathBuf::from("d.mp4");
    let content_type_cache = HashMap::from([
        (img_a.clone(), ContentType::Image),
        (img_b.clone(), ContentType::Image),
        (img_c.clone(), ContentType::Image),
        (vid_a.clone(), ContentType::Video),
    ]);
    let mut queue = make_test_queue(
        vec![img_a.clone(), img_b.clone(), img_c.clone(), vid_a],
        crate::orchestration::SortingStrategy::Loveit,
        50,
        content_type_cache,
    );

    queue.stats.files.put(
        img_a.clone(),
        FileStats {
            count: 25,
            last_seen: Some(Utc::now()),
            love_multiplier: 1.0,
        },
    );
    queue.stats.files.put(
        img_c.clone(),
        FileStats {
            count: 0,
            last_seen: Some(Utc::now()),
            love_multiplier: 5.0,
        },
    );

    assert_eq!(queue.peek_upcoming_images(2), vec![img_b, img_c]);
}

#[test]
fn sequential_previous_uses_display_history_and_preserves_next_position() {
    for strategy in [
        crate::orchestration::SortingStrategy::Ascending,
        crate::orchestration::SortingStrategy::Descending,
    ] {
        let paths = ["a.jpg", "b.jpg", "c.jpg"].map(PathBuf::from).to_vec();
        let content_types = paths
            .iter()
            .cloned()
            .map(|path| (path, ContentType::Image))
            .collect();
        let mut queue = make_test_queue(paths, strategy, 0, content_types);
        let first = queue.pick_next().unwrap();
        let second = queue.pick_next().unwrap();

        assert_eq!(queue.pick_prev(), Some(first));
        assert_eq!(queue.pick_next(), Some(second));
    }
}

#[test]
fn non_sequential_previous_preserves_forward_navigation() {
    for strategy in [
        crate::orchestration::SortingStrategy::Random,
        crate::orchestration::SortingStrategy::Loveit,
    ] {
        let paths = ["a.jpg", "b.jpg", "c.jpg"].map(PathBuf::from).to_vec();
        let content_types = paths
            .iter()
            .cloned()
            .map(|path| (path, ContentType::Image))
            .collect();
        let mut queue = make_test_queue(paths, strategy, 0, content_types);
        let first = PathBuf::from("a.jpg");
        let second = PathBuf::from("b.jpg");
        let third = PathBuf::from("c.jpg");
        queue.history =
            VecDeque::from([first.clone(), second.clone(), third.clone()].map(Into::into));

        assert_eq!(queue.pick_prev(), Some(second.clone()));
        assert_eq!(queue.peek_next(), Some((third.clone(), ContentType::Image)));
        assert_eq!(queue.pick_prev(), Some(first));
        assert_eq!(
            queue.peek_upcoming_images(2),
            vec![second.clone(), third.clone()]
        );
        assert_eq!(queue.pick_next(), Some(second));
        assert_eq!(queue.pick_next(), Some(third));
    }
}

#[test]
fn forward_navigation_skips_removed_and_excluded_entries() {
    let first = PathBuf::from("a.jpg");
    let second = PathBuf::from("b.jpg");
    let third = PathBuf::from("c.jpg");
    let content_types = [first.clone(), second.clone(), third.clone()]
        .into_iter()
        .map(|path| (path, ContentType::Image))
        .collect();
    let mut queue = make_test_queue(
        vec![first.clone(), second.clone(), third.clone()],
        crate::orchestration::SortingStrategy::Random,
        0,
        content_types,
    );
    queue.history = VecDeque::from([first.clone(), second.clone(), third.clone()].map(Into::into));

    assert_eq!(queue.pick_prev(), Some(second.clone()));
    assert_eq!(queue.pick_prev(), Some(first.clone()));
    queue.pool.retain(|path| path != &second);
    let excluded = HashSet::from([third.clone()]);

    assert_eq!(queue.pick_next_excluding(&excluded), Some(first));
    assert_eq!(queue.pick_next(), Some(third));
}

#[test]
fn forward_peek_does_not_skip_an_unknown_first_entry() {
    let unknown = PathBuf::from("unknown");
    let image = PathBuf::from("a.jpg");
    let mut queue = make_test_queue(
        vec![unknown.clone(), image.clone()],
        crate::orchestration::SortingStrategy::Random,
        0,
        HashMap::from([(image.clone(), ContentType::Image)]),
    );
    queue.forward_history = VecDeque::from([unknown.clone(), image].map(Into::into));
    assert_eq!(queue.peek_next(), None);
    assert_eq!(queue.pick_next(), Some(unknown));
}

#[test]
fn sequential_previous_skips_history_entries_removed_from_the_pool() {
    let first = PathBuf::from("a.jpg");
    let removed = PathBuf::from("b.jpg");
    let current = PathBuf::from("c.jpg");
    let content_types = [first.clone(), removed.clone(), current.clone()]
        .into_iter()
        .map(|path| (path, ContentType::Image))
        .collect();
    let mut queue = make_test_queue(
        vec![first.clone(), removed.clone(), current.clone()],
        crate::orchestration::SortingStrategy::Ascending,
        0,
        content_types,
    );
    queue.history = VecDeque::from([first.clone(), removed.clone(), current].map(Into::into));
    queue.pool.retain(|path| path != &removed);

    assert_eq!(queue.pick_prev(), Some(first));
}

#[test]
fn playlist_events_do_not_replace_the_shared_root_index() {
    let root = unique_test_dir("playlist-root-index");
    let first = root.join("a.jpg");
    let second = root.join("b.jpg");
    let third = root.join("c.jpg");
    for path in [&first, &second, &third] {
        let mut bytes = [0_u8; 16];
        bytes[..4].copy_from_slice(&[0xff, 0xd8, 0xff, 0xd9]);
        std::fs::write(path, bytes).unwrap();
    }
    let cache = test_cache();
    let mut unfiltered = SmartQueue::new_from_pool(
        &root,
        vec![first.clone(), second.clone()],
        0,
        crate::orchestration::SortingStrategy::Ascending,
        cache.clone(),
    )
    .unwrap();
    let mut filtered = SmartQueue::new_from_pool(
        &root,
        vec![first.clone(), second.clone()],
        0,
        crate::orchestration::SortingStrategy::Ascending,
        cache,
    )
    .unwrap();
    filtered.stats.playlists.insert(
        "only-a".into(),
        Playlist {
            paths: vec![first.clone()],
            strategy: crate::orchestration::SortingStrategy::Ascending,
            enabled: true,
        },
    );
    filtered.set_playlist(Some("only-a".into())).unwrap();

    filtered.apply_pool_events(vec![crate::cache::PoolEvent::Modified(first.clone())]);
    unfiltered.sync_root_index_if_needed();

    assert_eq!(unfiltered.pool, vec![first.clone(), second.clone()]);

    filtered.apply_pool_events(vec![crate::cache::PoolEvent::Modified(third.clone())]);
    unfiltered.sync_root_index_if_needed();
    assert_eq!(filtered.pool, vec![first.clone()]);
    assert_eq!(
        unfiltered.pool,
        vec![first.clone(), second.clone(), third.clone()]
    );

    filtered.blacklist_file(first.clone()).unwrap();
    unfiltered.sync_root_index_if_needed();
    assert_eq!(unfiltered.pool, vec![second.clone(), third.clone()]);

    filtered.unblacklist_file(first.clone()).unwrap();
    unfiltered.sync_root_index_if_needed();
    assert_eq!(filtered.pool, vec![first.clone()]);
    assert_eq!(unfiltered.pool, vec![first, second, third]);
}

#[tokio::test]
async fn cached_queue_uses_the_installed_root_snapshot() {
    let root = unique_test_dir("cached-root-snapshot");
    let cached = root.join("cached.jpg");
    let fresh = root.join("fresh.jpg");
    let mut bytes = [0_u8; 16];
    bytes[..4].copy_from_slice(&[0xff, 0xd8, 0xff, 0xd9]);
    fs::write(&cached, bytes).unwrap();
    let cache = test_cache();
    cache.set_cached_pool(&root, &[cached]).unwrap();
    let index = super::media_index::shared_root_index(&root);
    let current = index.replace(
        std::slice::from_ref(&fresh),
        &HashMap::from([(fresh.clone(), ContentType::Image)]),
    );
    // A running rescan makes the constructor take its cached-pool path.
    assert!(index.request_rescan().is_some());
    let queue = SmartQueue::new_with_cache(
        &root,
        0,
        crate::orchestration::SortingStrategy::Ascending,
        cache,
        None,
    )
    .await
    .unwrap();
    assert_eq!(queue.root_generation, current.generation);
    assert_eq!(queue.cached_content_type(&fresh), Some(ContentType::Image));
    assert_eq!(queue.pool, vec![fresh]);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn external_playlist_entries_survive_root_refresh() {
    let root = unique_test_dir("external-playlist-root");
    let outside = unique_test_dir("external-playlist-files");
    let external = outside.join("external.jpg");
    let unavailable = outside.join("mount-offline.jpg");
    let indexed = root.join("indexed.jpg");
    for path in [&external, &indexed] {
        let mut bytes = [0_u8; 16];
        bytes[..4].copy_from_slice(&[0xff, 0xd8, 0xff, 0xd9]);
        fs::write(path, bytes).unwrap();
    }
    let strategy = crate::orchestration::SortingStrategy::Ascending;
    let mut queue = SmartQueue::new_from_pool(&root, vec![], 0, strategy, test_cache()).unwrap();
    queue.stats.playlists.insert(
        "external".into(),
        Playlist {
            paths: vec![external.clone(), unavailable.clone()],
            strategy,
            enabled: true,
        },
    );
    queue.set_playlist(Some("external".into())).unwrap();
    queue
        .content_type_cache
        .insert(external.clone(), ContentType::Image);
    fs::remove_file(&external).unwrap();
    queue.apply_pool_events(vec![crate::cache::PoolEvent::Added(indexed)]);
    assert_eq!(
        queue.cached_content_type(&external),
        Some(ContentType::Image)
    );
    assert_eq!(queue.pool, vec![external, unavailable]);
    fs::remove_dir_all(outside).unwrap();
    fs::remove_dir_all(root).unwrap();
}

#[cfg(any(
    feature = "backend-ffmpeg",
    feature = "backend-mpv",
    feature = "backend-appsink"
))]
#[test]
fn retained_external_video_keeps_its_type_after_root_refresh() {
    let directory = unique_test_dir("selected-video-refresh");
    let video = directory.join("external.mp4");
    fs::write(&video, b"\0\0\0\x18ftypisom\0\0\0\0").unwrap();
    let mut queue = make_test_queue(
        Vec::new(),
        crate::orchestration::SortingStrategy::Ascending,
        0,
        HashMap::new(),
    );
    queue.enqueue_selected_image(video.clone());
    assert_eq!(queue.cached_content_type(&video), Some(ContentType::Video));
    queue.root_index.replace(&[], &HashMap::new());
    queue.sync_root_index_if_needed();
    assert!(queue.pool.contains(&video));
    assert_eq!(queue.cached_content_type(&video), Some(ContentType::Video));
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn sequential_previous_wraps_and_retraces_each_step_after_history_exhaustion() {
    for strategy in [
        crate::orchestration::SortingStrategy::Ascending,
        crate::orchestration::SortingStrategy::Descending,
    ] {
        let paths = ["a.jpg", "b.jpg", "c.jpg"].map(PathBuf::from).to_vec();
        let kinds = paths
            .iter()
            .cloned()
            .map(|path| (path, ContentType::Image))
            .collect();
        let mut queue = make_test_queue(paths.clone(), strategy, 0, kinds);
        let first = queue.pick_next().unwrap();
        let previous = queue.pick_prev().unwrap();
        let oldest = queue.pick_prev().unwrap();
        assert_ne!(previous, first);
        assert_ne!(oldest, previous);
        assert_eq!(queue.pick_next(), Some(previous));
        assert_eq!(queue.pick_next(), Some(first));
    }
}

#[test]
fn cached_queue_adopts_existing_root_entries_with_their_generation() {
    let dir = unique_test_dir("cached-index-generation");
    let first = dir.join("a.png");
    let second = dir.join("b.png");
    for path in [&first, &second] {
        image::RgbaImage::new(2, 2).save(path).unwrap();
    }
    let index = media_index::shared_root_index(&dir);
    index.replace(
        &[first.clone(), second.clone()],
        &HashMap::from([
            (first.clone(), ContentType::Image),
            (second.clone(), ContentType::Image),
        ]),
    );
    let queue = SmartQueue::new_from_pool(
        &dir,
        vec![first.clone()],
        0,
        crate::orchestration::SortingStrategy::Ascending,
        test_cache(),
    )
    .unwrap();
    assert_eq!(queue.pool, vec![first, second]);
    assert_eq!(queue.root_generation, index.snapshot().generation);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn full_discovery_waits_for_a_coalesced_scan_and_uses_its_final_snapshot() {
    let root = unique_test_dir("discovery-coalesce");
    let first = root.join("a.png");
    let added = root.join("b.png");
    for path in [&first, &added] {
        image::RgbaImage::new(2, 2).save(path).unwrap();
    }
    let index = media_index::shared_root_index(&root);
    let generation = index.request_rescan().unwrap();
    let path = root.clone();
    let cache = test_cache();
    let task = tokio::spawn(async move {
        SmartQueue::new_with_cache(
            &path,
            0,
            crate::orchestration::SortingStrategy::Ascending,
            cache,
            None,
        )
        .await
        .unwrap()
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!task.is_finished(), "queue must not race the existing scan");
    index.apply_changes(&[(added.clone(), Some(ContentType::Image))]);
    // A scan that captured candidates earlier must complete one rerun.
    index.replace(
        std::slice::from_ref(&first),
        &HashMap::from([(first.clone(), ContentType::Image)]),
    );
    let rerun = index.finish_rescan(generation).unwrap();
    index.replace(
        &[first.clone(), added.clone()],
        &HashMap::from([
            (first.clone(), ContentType::Image),
            (added.clone(), ContentType::Image),
        ]),
    );
    assert!(index.finish_rescan(rerun).is_none());
    let queue = tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.pool, vec![first, added]);
    fs::remove_dir_all(root).unwrap();
}

#[path = "tests/excerpts.rs"]
mod excerpts;

#[test]
fn scoped_hard_dislike_skips_automatic_picks_but_allows_explicit_selection() {
    let blocked = PathBuf::from("a.jpg");
    let accepted = PathBuf::from("b.jpg");
    for strategy in [
        crate::orchestration::SortingStrategy::Loveit,
        crate::orchestration::SortingStrategy::Random,
        crate::orchestration::SortingStrategy::Ascending,
        crate::orchestration::SortingStrategy::Descending,
    ] {
        let mut queue = make_test_queue(
            vec![blocked.clone(), accepted.clone()],
            strategy,
            0,
            HashMap::from([
                (blocked.clone(), ContentType::Image),
                (accepted.clone(), ContentType::Image),
            ]),
        );
        queue.preference_outputs.push("DP-1".into());
        queue
            .cache
            .update_taste(&blocked, |record| {
                record.ratings.push((
                    crate::cache::taste::DisplayProfile {
                        name: "DP-1".into(),
                        width: 1920,
                        height: 1080,
                        ppi: None,
                    },
                    0.0,
                ));
            })
            .unwrap();
        assert!(!queue.peek_upcoming_images(4).contains(&blocked));
        assert_eq!(queue.pick_next(), Some(accepted.clone()));
        queue.enqueue_selected_image(blocked.clone());
        assert_eq!(queue.pick_next(), Some(blocked.clone()));
        assert_eq!(queue.pick_next(), Some(accepted.clone()));
    }
}
