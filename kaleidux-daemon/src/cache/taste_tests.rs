use super::*;

fn display(name: &str, width: u32, height: u32, ppi: f32) -> DisplayProfile {
    DisplayProfile {
        name: name.into(),
        width,
        height,
        ppi: Some(ppi),
    }
}

#[test]
fn scoped_rating_follows_closest_display_and_reclaims_original_on_reconnect() {
    let path = PathBuf::from("wall.jpg");
    let original = display("original", 3440, 1440, 110.0);
    let small = display("small", 1920, 1080, 92.0);
    let wide = display("wide", 3440, 1440, 108.0);
    let mut store = TasteStore::default();
    store.displays.insert(small.name.clone(), small);
    store.displays.insert(wide.name.clone(), wide);
    store.records.insert(
        path.clone(),
        Taste {
            ratings: vec![(original.clone(), 2.0)],
            ..Default::default()
        },
    );
    assert_eq!(store.rating(&path, Some("wide")), Some(2.0));
    assert_eq!(store.rating(&path, Some("small")), None);
    store.displays.insert(original.name.clone(), original);
    assert_eq!(store.rating(&path, Some("original")), Some(2.0));
    assert_eq!(store.rating(&path, Some("wide")), None);
}

#[test]
fn higher_resolution_and_matching_aspect_receive_the_quality_preference() {
    let monitor = display("ultrawide", 3440, 1440, 110.0);
    let low = MediaProfile {
        width: 1280,
        height: 720,
        bitrate: 1_000_000,
        palette: None,
        size: 0,
        modified: 0,
        modified_nanos: 0,
        palette_seconds: None,
    };
    let high = MediaProfile {
        width: 3440,
        height: 1440,
        bitrate: 30_000_000,
        ..low.clone()
    };
    assert!((high.quality(&monitor, 0.4) - 1.4).abs() < 0.001);
    assert!(low.quality(&monitor, 0.4) < 0.25);
}

#[test]
fn persisted_profiles_preserve_ratings_and_legacy_statistics() {
    let dir = std::env::temp_dir().join(format!("kld-taste-{}", rand::random::<u64>()));
    let cache = FileCache::new_in_dir(&dir).unwrap();
    let path = PathBuf::from("favorite.jpg");
    cache.set_love_multiplier(&path, 3.0).unwrap();
    cache
        .update_taste(&path, |record| {
            record
                .ratings
                .push((display("DP-1", 2560, 1440, 108.0), 0.25));
            record.manual_count = 7;
        })
        .unwrap();
    cache
        .store_media_profiles(vec![(
            path.clone(),
            MediaProfile {
                width: 2560,
                height: 1440,
                bitrate: 0,
                palette: Some([100, 30, 40]),
                size: 99,
                modified: 10,
                modified_nanos: 0,
                palette_seconds: Some(10),
            },
        )])
        .unwrap();
    drop(cache);
    let cache = FileCache::new_in_dir(&dir).unwrap();
    assert_eq!(
        cache
            .get_file_stats(&path)
            .unwrap()
            .unwrap()
            .love_multiplier,
        3.0
    );
    let store = cache.taste.read();
    assert_eq!(store.rating(&path, Some("DP-1")), Some(0.25));
    assert_eq!(store.records[&path].manual_count, 7);
    assert_eq!(
        store.records[&path].media.as_ref().unwrap().palette,
        Some([100, 30, 40])
    );
    drop(store);
    drop(cache);
    std::fs::remove_dir_all(dir).unwrap();
}
