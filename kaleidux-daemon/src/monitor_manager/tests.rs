use super::*;
use crate::orchestration::{Layer, PartialOutputConfig, SortingStrategy};
use crate::queue::Playlist;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[path = "tests/media_selection.rs"]
mod media_selection;
#[path = "tests/power_outputs.rs"]
mod power_outputs;
#[path = "tests/preview_cohorts.rs"]
mod preview_cohorts;
#[path = "tests/shared_join.rs"]
mod shared_join;

fn test_output_config(duration: Duration) -> OutputConfig {
    OutputConfig {
        path: None,
        duration,
        video_ratio: 50,
        transition: crate::shaders::Transition::Fade,
        transition_time: 1000,
        play_during_transition: true,
        smooth_loop: None,
        gif_speed: 1.0,
        gif_loop: true,
        web_volume: Default::default(),
        web_interactive: Default::default(),
        canvas_max_size: crate::orchestration::default_canvas_max_size(),
        volume: 100,
        sorting: SortingStrategy::Loveit,
        layer: Layer::Background,
        default_playlist: None,
        performance: crate::orchestration::PerformanceProfile::Balanced,
        video_fps: crate::orchestration::VideoFpsProfile::Unlimited,
        frame_latency: None,
        pause_on_fullscreen: false,
        long_video_excerpts: true,
        margin: [0; 4],
        tile: false,
    }
}

fn output_partial(config: &OutputConfig) -> PartialOutputConfig {
    PartialOutputConfig {
        path: config.path.clone(),
        duration: Some(config.duration),
        video_ratio: Some(config.video_ratio),
        transition: Some(config.transition.clone()),
        transition_time: Some(config.transition_time),
        play_during_transition: Some(config.play_during_transition),
        smooth_loop: config.smooth_loop.clone(),
        gif_speed: Some(config.gif_speed),
        gif_loop: Some(config.gif_loop),
        web_volume: Default::default(),
        web_interactive: Default::default(),
        canvas_max_size: Some(config.canvas_max_size),
        volume: Some(config.volume),
        sorting: Some(config.sorting),
        layer: Some(config.layer.clone()),
        default_playlist: config.default_playlist.clone(),
        performance: Some(config.performance),
        video_fps: Some(config.video_fps),
        frame_latency: config.frame_latency,
        pause_on_fullscreen: Some(config.pause_on_fullscreen),
        long_video_excerpts: Some(config.long_video_excerpts),
        margin: Some(config.margin),
        tile: Some(config.tile),
    }
}

fn config_for_output_with_behavior(
    name: &str,
    config: &OutputConfig,
    monitor_behavior: MonitorBehavior,
) -> Config {
    let mut outputs = HashMap::new();
    outputs.insert(name.to_string(), output_partial(config));
    Config::from_parts(
        crate::orchestration::GlobalConfig {
            monitor_behavior,
            ..Default::default()
        },
        PartialOutputConfig::default(),
        outputs,
    )
}

fn config_for_output(name: &str, config: &OutputConfig) -> Config {
    config_for_output_with_behavior(name, config, MonitorBehavior::Independent)
}

fn config_for_outputs_with_behavior(
    outputs_with_config: &[(&str, &OutputConfig)],
    monitor_behavior: MonitorBehavior,
) -> Config {
    let mut outputs = HashMap::new();
    for (name, config) in outputs_with_config {
        outputs.insert((*name).to_string(), output_partial(config));
    }
    Config::from_parts(
        crate::orchestration::GlobalConfig {
            monitor_behavior,
            ..Default::default()
        },
        PartialOutputConfig::default(),
        outputs,
    )
}

fn unique_test_dir(name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kaleidux-monitor-test-{}-{}-{}",
        name,
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("test dir should be created");
    dir
}

#[test]
fn apply_selected_path_skips_unknown_content_type_without_mutating_state() {
    let temp = unique_test_dir("unknown-content");
    let path = temp.join("mystery.bin");
    std::fs::write(&path, b"short").expect("test file should be written");

    let mut orch = OutputOrchestrator {
        _name: "DP-1".to_string(),
        description: "DisplayPort-1".to_string(),
        config: test_output_config(Duration::from_secs(60)),
        queue: None,
        current_path: Some(PathBuf::from("/tmp/original")),
        next_path: Some(PathBuf::from("/tmp/next")),
        next_content_type: Some(crate::queue::ContentType::Image),
        next_change: Some(Instant::now()),
        display_start_time: Some(Instant::now()),
        phase_offset: Duration::ZERO,
    };

    assert!(orch.apply_selected_path(path).is_none());
    assert_eq!(orch.current_path, Some(PathBuf::from("/tmp/original")));
    assert_eq!(orch.next_path, Some(PathBuf::from("/tmp/next")));
    assert_eq!(
        orch.next_content_type,
        Some(crate::queue::ContentType::Image)
    );
    assert!(orch.display_start_time.is_some());
    assert!(orch.next_change.is_some());
}

fn write_test_image(dir: &std::path::Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    image::RgbImage::new(2, 2)
        .save(&path)
        .expect("test image should be written");
    path
}

#[test]
fn image_commands_validate_then_select_internal_or_external_images() {
    let root = unique_test_dir("image-command");
    let outside = unique_test_dir("image-command-external");
    let a = write_test_image(&root, "a.png");
    let b = write_test_image(&outside, "b.png");
    let cache = Arc::new(FileCache::new_test(&root.join("stats.redb")).unwrap());
    let cfg = test_output_config(Duration::from_secs(60));
    let mut orch = OutputOrchestrator::without_queue("DP-1".into(), "test".into(), cfg.clone());
    orch.queue = Some(make_test_queue(cache.clone(), &root, vec![a.clone()], &cfg));
    let mut manager = make_test_manager("DP-1", cache, orch, config_for_output("DP-1", &cfg));
    assert!(
        manager
            .prepare_media_selection(b.to_str().unwrap(), &None, Some(true))
            .is_err()
    );
    assert!(
        manager
            .prepare_media_selection(a.to_str().unwrap(), &Some("missing".into()), None)
            .is_err()
    );
    manager
        .prepare_media_selection(a.to_str().unwrap(), &None, Some(true))
        .unwrap();
    assert_eq!(manager.handle_next(None)["DP-1"].0, a);
    manager
        .prepare_media_selection(b.to_str().unwrap(), &None, None)
        .unwrap();
    assert_eq!(manager.handle_next(None)["DP-1"].0, b);
    assert_eq!(manager.handle_prev(None)["DP-1"].0, a);
    assert_eq!(manager.handle_next(None)["DP-1"].0, b);
    manager
        .prepare_media_selection(a.to_str().unwrap(), &None, Some(false))
        .unwrap();
    assert_eq!(manager.handle_next(None)["DP-1"].0, a);
    let alias = root.join("blocked-alias.png");
    std::os::unix::fs::symlink(&b, &alias).unwrap();
    manager
        .outputs
        .get_mut("DP-1")
        .unwrap()
        .queue
        .as_mut()
        .unwrap()
        .stats
        .blacklist
        .insert(alias);
    assert!(
        manager
            .prepare_media_selection(b.to_str().unwrap(), &None, None)
            .is_err()
    );
    manager
        .discovered_files_cache
        .insert(root.clone(), Arc::new(vec![a]));
    manager
        .discovered_files_cache
        .insert(outside.clone(), Arc::new(vec![b]));
    manager.invalidate_cache(&root.join("nested/new.png"));
    assert!(!manager.discovered_files_cache.contains_key(&root));
    assert!(manager.discovered_files_cache.contains_key(&outside));
}

fn make_test_queue(
    cache: Arc<FileCache>,
    dir: &std::path::Path,
    pool: Vec<PathBuf>,
    config: &OutputConfig,
) -> SmartQueue {
    let mut queue = SmartQueue::new_from_pool(dir, pool, config.video_ratio, config.sorting, cache)
        .expect("test queue should be created");
    if let Some(pl_name) = &config.default_playlist {
        queue
            .set_playlist(Some(pl_name.clone()))
            .expect("default playlist should be applied");
    }
    queue
}

fn make_test_manager(
    name: &str,
    cache: Arc<FileCache>,
    orch: OutputOrchestrator,
    config: Config,
) -> MonitorManager {
    let mut outputs = HashMap::new();
    outputs.insert(name.to_string(), orch);
    MonitorManager {
        config,
        outputs,
        shared_queue: None,
        group_queues: HashMap::new(),
        output_groups: HashMap::new(),
        shared_display_start_time: None,
        group_display_start_times: HashMap::new(),
        cache,
        metrics: None,
        preview_active: false,
        battery_paused: false,
        manual_paused: false,
        pause_reasons: std::collections::BTreeSet::new(),
        power_suspended: false,
        discovered_files_cache: HashMap::new(),
        pending_output_queues: Default::default(),
        shared_join_retries: Default::default(),
        output_power_paused: Default::default(),
    }
}

#[test]
fn batch_decoder_ids_follow_playback_cohorts() {
    let temp = unique_test_dir("native-decode-cohorts");
    let cache = Arc::new(FileCache::new_test(&temp.join("cache.redb")).unwrap());
    let output = test_output_config(Duration::from_secs(60));
    let mut manager = make_test_manager(
        "DP-1",
        cache,
        OutputOrchestrator {
            _name: "DP-1".into(),
            description: String::new(),
            config: output.clone(),
            queue: None,
            current_path: None,
            next_path: None,
            next_content_type: None,
            next_change: None,
            display_start_time: None,
            phase_offset: Duration::ZERO,
        },
        config_for_output("DP-1", &output),
    );
    assert_ne!(
        manager.native_decode_group("DP-1", 7),
        manager.native_decode_group("DP-2", 7)
    );
    manager.config.global.monitor_behavior = MonitorBehavior::Synchronized;
    assert_eq!(
        manager.native_decode_group("DP-1", 7),
        manager.native_decode_group("DP-2", 7)
    );
    manager.config.global.monitor_behavior = MonitorBehavior::Grouped(vec![]);
    manager
        .output_groups
        .extend([("DP-1".into(), 0), ("DP-2".into(), 0), ("DP-3".into(), 1)]);
    assert_eq!(
        manager.native_decode_group("DP-1", 7),
        manager.native_decode_group("DP-2", 7)
    );
    assert_ne!(
        manager.native_decode_group("DP-1", 7),
        manager.native_decode_group("DP-3", 7)
    );
    assert_ne!(
        manager.native_decode_group("DP-1", 7),
        manager.native_decode_group("DP-1", 8)
    );
    drop(manager);
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn display_power_suspend_stops_and_rearms_content_deadlines() {
    let temp = unique_test_dir("display-power-deadline");
    let cache = Arc::new(
        FileCache::new_test(&temp.join("cache.redb")).expect("test cache should be created"),
    );
    let duration = Duration::from_secs(60);
    let mut config = test_output_config(duration);
    config.performance = crate::orchestration::PerformanceProfile::LowPower;
    let image = write_test_image(&temp, "current.png");
    let orchestrator = OutputOrchestrator {
        _name: "eDP-1".to_string(),
        description: "Internal panel".to_string(),
        phase_offset: Duration::ZERO,
        config: config.clone(),
        queue: Some(
            SmartQueue::new_manual_from_pool(
                &temp,
                vec![image.clone()],
                0,
                SortingStrategy::Ascending,
                cache.clone(),
            )
            .unwrap(),
        ),
        current_path: Some(image),
        next_path: None,
        next_content_type: None,
        next_change: Some(Instant::now()),
        display_start_time: Some(Instant::now()),
    };
    let mut manager = make_test_manager(
        "eDP-1",
        cache,
        orchestrator,
        config_for_output("eDP-1", &config),
    );

    manager.set_power_suspended(true);
    assert_eq!(manager.next_switch_deadline(), None);
    assert!(!manager.tick_due(Instant::now()));
    assert!(manager.due_low_power_outputs(Instant::now()).is_empty());

    manager.set_power_suspended(false);
    let resumed_deadline = manager
        .next_switch_deadline()
        .expect("resume re-arms a deadline");
    assert!(resumed_deadline > Instant::now());
}

#[test]
fn resuming_a_blank_output_keeps_initial_selection_due() {
    let temp = unique_test_dir("blank-resume");
    let cache = Arc::new(FileCache::new_test(&temp.join("cache.redb")).unwrap());
    let config = test_output_config(Duration::from_secs(300));
    let orchestrator = OutputOrchestrator {
        _name: "DP-1".into(),
        description: "test".into(),
        phase_offset: Duration::ZERO,
        config: config.clone(),
        queue: None,
        current_path: None,
        next_path: None,
        next_content_type: None,
        next_change: None,
        display_start_time: None,
    };
    let mut manager = make_test_manager(
        "DP-1",
        cache,
        orchestrator,
        config_for_output("DP-1", &config),
    );
    assert!(manager.set_paused(true));
    assert!(manager.set_paused(false));
    assert!(manager.outputs["DP-1"].display_start_time.is_none());
    assert!(manager.outputs["DP-1"].next_change.is_none());
    assert!(manager.tick_due(Instant::now()));
}

#[test]
fn independent_phase_offset_is_stable_for_same_output_name() {
    let base = Duration::from_secs(60);
    let first = independent_phase_offset("DP-2", base);
    let second = independent_phase_offset("DP-2", base);

    assert_eq!(first, second);
}

#[test]
fn independent_phase_offset_stays_within_cap() {
    let base = Duration::from_secs(120);
    let offset = independent_phase_offset("HDMI-A-1", base);

    assert!(offset <= Duration::from_millis(120));
    assert!(offset <= base / 12);
}

#[test]
fn independent_phase_offset_is_zero_for_short_durations() {
    assert_eq!(
        independent_phase_offset("DP-3", Duration::from_millis(80)),
        Duration::ZERO
    );
}

#[test]
fn applying_updated_config_recomputes_phase_offset() {
    let old_duration = Duration::from_secs(1);
    let new_duration = Duration::from_secs(2);
    let old_offset = independent_phase_offset("DP-2", old_duration);
    let new_offset = independent_phase_offset("DP-2", new_duration);

    assert_ne!(
        old_offset, new_offset,
        "test requires durations with distinct phase offsets"
    );

    let mut orch = OutputOrchestrator {
        _name: "DP-2".to_string(),
        description: "DisplayPort-2".to_string(),
        config: test_output_config(old_duration),
        queue: None,
        current_path: None,
        next_path: None,
        next_content_type: None,
        next_change: None,
        display_start_time: None,
        phase_offset: old_offset,
    };

    orch.apply_config(test_output_config(new_duration));

    assert_eq!(orch.phase_offset, new_offset);
    assert_eq!(orch.config.duration, new_duration);
}

#[path = "tests/pause_inhibit.rs"]
mod pause_inhibit;
#[path = "tests/update_config.rs"]
mod update_config;

#[test]
fn synchronized_hotplug_joins_current_content_before_the_deadline() {
    let temp = unique_test_dir("sync-hotplug");
    let cache = Arc::new(FileCache::new_test(&temp.join("cache.redb")).unwrap());
    let image = write_test_image(&temp, "current.png");
    let config = test_output_config(Duration::from_secs(600));
    let now = Instant::now();
    let make_output = |name: &str, current_path| OutputOrchestrator {
        _name: name.to_string(),
        description: name.to_string(),
        phase_offset: Duration::ZERO,
        config: config.clone(),
        queue: None,
        current_path,
        next_path: None,
        next_content_type: None,
        next_change: Some(now + config.duration),
        display_start_time: Some(now),
    };
    let mut manager = make_test_manager(
        "DP-1",
        cache,
        make_output("DP-1", Some(image.clone())),
        config_for_output_with_behavior("DP-1", &config, MonitorBehavior::Synchronized),
    );
    manager.shared_display_start_time = Some(now);
    manager
        .outputs
        .insert("DP-2".to_string(), make_output("DP-2", None));
    assert!(manager.tick_due(now));
    let changes = manager.tick();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes["DP-2"].0, image.clone());
    assert!(!changes.contains_key("DP-1"));
    for behavior in [
        MonitorBehavior::Synchronized,
        MonitorBehavior::Grouped(vec![vec!["DP-1".into(), "DP-2".into()]]),
    ] {
        manager.remove_output("DP-2");
        manager.config.global.monitor_behavior = behavior.clone();
        if matches!(behavior, MonitorBehavior::Grouped(_)) {
            manager.output_groups.insert("DP-1".into(), 0);
            manager.output_groups.insert("DP-2".into(), 0);
        }
        manager.set_paused(true);
        manager
            .outputs
            .insert("DP-2".into(), make_output("DP-2", None));
        assert!(manager.tick_due(now));
        assert!(manager.next_switch_deadline().is_some());
        let paused_changes = manager.tick();
        assert_eq!(paused_changes.len(), 1);
        assert_eq!(paused_changes["DP-2"].0, image);
        assert_eq!(manager.outputs["DP-1"].current_path.as_ref(), Some(&image));
        assert!(manager.is_paused());
        assert!(!manager.tick_due(now));
        assert!(manager.next_switch_deadline().is_none());
    }
    manager.remove_output("DP-1");
    manager.remove_output("DP-2");
    assert!(manager.shared_display_start_time.is_none());
}

#[test]
fn synchronized_tick_skips_unknown_content_type_without_mutating_outputs() {
    let temp = unique_test_dir("sync-unknown-tick");
    let cache = Arc::new(
        FileCache::new_test(&temp.join("cache.redb")).expect("test cache should be created"),
    );
    let path = temp.join("wallpapers");
    std::fs::create_dir_all(&path).expect("wallpaper dir should be created");
    let unknown = path.join("mystery.bin");
    std::fs::write(&unknown, b"short").expect("test file should be written");

    let mut output_config = test_output_config(Duration::from_secs(60));
    output_config.path = Some(path.clone());
    let shared_queue = make_test_queue(cache.clone(), &path, vec![unknown], &output_config);

    let mut outputs = HashMap::new();
    for name in ["DP-1", "DP-2"] {
        outputs.insert(
            name.to_string(),
            OutputOrchestrator {
                _name: name.to_string(),
                description: format!("{name} description"),
                phase_offset: independent_phase_offset(name, output_config.duration),
                config: output_config.clone(),
                queue: None,
                current_path: None,
                next_path: None,
                next_content_type: None,
                next_change: None,
                display_start_time: None,
            },
        );
    }

    let mut manager = MonitorManager {
        config: config_for_outputs_with_behavior(
            &[("DP-1", &output_config), ("DP-2", &output_config)],
            MonitorBehavior::Synchronized,
        ),
        outputs,
        shared_queue: Some(shared_queue),
        group_queues: HashMap::new(),
        output_groups: HashMap::new(),
        shared_display_start_time: None,
        group_display_start_times: HashMap::new(),
        cache,
        metrics: None,
        preview_active: false,
        battery_paused: false,
        manual_paused: false,
        pause_reasons: std::collections::BTreeSet::new(),
        power_suspended: false,
        discovered_files_cache: HashMap::new(),
        pending_output_queues: Default::default(),
        shared_join_retries: Default::default(),
        output_power_paused: Default::default(),
    };

    let changes = manager.tick();

    assert!(changes.is_empty());
    for name in ["DP-1", "DP-2"] {
        let orch = manager.outputs.get(name).expect("output should exist");
        assert!(orch.current_path.is_none());
        assert!(orch.next_path.is_none());
        assert!(orch.next_content_type.is_none());
        assert!(orch.display_start_time.is_none());
        assert!(orch.next_change.is_none());
    }
}

#[test]
fn grouped_handle_next_skips_unknown_content_type_without_mutating_group() {
    let temp = unique_test_dir("group-unknown-next");
    let cache = Arc::new(
        FileCache::new_test(&temp.join("cache.redb")).expect("test cache should be created"),
    );
    let path = temp.join("wallpapers");
    std::fs::create_dir_all(&path).expect("wallpaper dir should be created");
    let unknown = path.join("mystery.bin");
    std::fs::write(&unknown, b"short").expect("test file should be written");

    let mut output_config = test_output_config(Duration::from_secs(60));
    output_config.path = Some(path.clone());
    let group_queue = make_test_queue(cache.clone(), &path, vec![unknown], &output_config);

    let mut outputs = HashMap::new();
    for name in ["DP-1", "DP-2"] {
        outputs.insert(
            name.to_string(),
            OutputOrchestrator {
                _name: name.to_string(),
                description: format!("{name} description"),
                phase_offset: independent_phase_offset(name, output_config.duration),
                config: output_config.clone(),
                queue: None,
                current_path: Some(PathBuf::from(format!("/tmp/{name}-current"))),
                next_path: Some(PathBuf::from(format!("/tmp/{name}-next"))),
                next_content_type: Some(crate::queue::ContentType::Image),
                next_change: Some(Instant::now()),
                display_start_time: Some(Instant::now()),
            },
        );
    }

    let mut manager = MonitorManager {
        config: config_for_outputs_with_behavior(
            &[("DP-1", &output_config), ("DP-2", &output_config)],
            MonitorBehavior::Grouped(vec![vec!["DP-1".to_string(), "DP-2".to_string()]]),
        ),
        outputs,
        shared_queue: None,
        group_queues: HashMap::from([(0, group_queue)]),
        output_groups: HashMap::from([("DP-1".to_string(), 0), ("DP-2".to_string(), 0)]),
        shared_display_start_time: None,
        group_display_start_times: HashMap::new(),
        cache,
        metrics: None,
        preview_active: false,
        battery_paused: false,
        manual_paused: false,
        pause_reasons: std::collections::BTreeSet::new(),
        power_suspended: false,
        discovered_files_cache: HashMap::new(),
        pending_output_queues: Default::default(),
        shared_join_retries: Default::default(),
        output_power_paused: Default::default(),
    };

    let changes = manager.handle_next(Some("DP-1".to_string()));

    assert!(changes.is_empty());
    for name in ["DP-1", "DP-2"] {
        let orch = manager.outputs.get(name).expect("output should exist");
        assert_eq!(
            orch.current_path,
            Some(PathBuf::from(format!("/tmp/{name}-current")))
        );
        assert_eq!(
            orch.next_path,
            Some(PathBuf::from(format!("/tmp/{name}-next")))
        );
        assert_eq!(
            orch.next_content_type,
            Some(crate::queue::ContentType::Image)
        );
        assert!(orch.display_start_time.is_some());
        assert!(orch.next_change.is_some());
    }
}

#[path = "tests/preview.rs"]
mod preview;
