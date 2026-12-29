//! Resolves command defaults and validates external media before changing queue state.

use super::MonitorManager;

impl MonitorManager {
    /// Resolve command defaults without relying on HashMap iteration order.
    pub(crate) fn command_output<'a>(
        &self,
        requested: Option<String>,
        outputs: impl Iterator<Item = (&'a String, u32, u32)>,
    ) -> anyhow::Result<Option<String>> {
        if requested.as_deref() == Some("all") {
            return Ok(None);
        }
        let configured = self
            .config
            .global
            .main_monitor
            .as_ref()
            .filter(|name| name.as_str() != "auto");
        if let Some(name) = requested {
            anyhow::ensure!(self.outputs.contains_key(&name), "Unknown output: {name}");
            return Ok(Some(name));
        }
        if let Some(name) = configured.filter(|name| self.outputs.contains_key(*name)) {
            return Ok(Some(name.clone()));
        }
        let selected = outputs.max_by(|a, b| {
            (u64::from(a.1) * u64::from(a.2))
                .cmp(&(u64::from(b.1) * u64::from(b.2)))
                .then_with(|| b.0.cmp(a.0))
        });
        Ok(selected.map(|(name, _, _)| name.clone()))
    }

    pub(crate) fn rotate_wallpapers(
        &mut self,
        mut names: Vec<String>,
    ) -> anyhow::Result<
        std::collections::HashMap<String, (std::path::PathBuf, crate::queue::ContentType)>,
    > {
        anyhow::ensure!(
            !self.spans_outputs(),
            "Disable spanning before rotating wallpapers"
        );
        if names.is_empty() {
            names = self.outputs.keys().cloned().collect();
            names.sort_unstable();
        }
        anyhow::ensure!(names.len() >= 2, "Select at least two outputs");
        let mut seen = std::collections::HashSet::new();
        let mut paths = Vec::with_capacity(names.len());
        for name in &names {
            anyhow::ensure!(seen.insert(name), "Duplicate output {name}");
            anyhow::ensure!(
                !names
                    .iter()
                    .any(|other| other != name && self.shares_playback_with(name, other)),
                "Select independently playing outputs"
            );
            let state = self
                .outputs
                .get(name)
                .ok_or_else(|| anyhow::anyhow!("Unknown output {name}"))?;
            anyhow::ensure!(
                !self
                    .outputs
                    .keys()
                    .any(|other| other != name && self.shares_playback_with(name, other)),
                "Output {name} shares playback with another output"
            );
            let path = state
                .current_path
                .clone()
                .ok_or_else(|| anyhow::anyhow!("Output {name} has no wallpaper"))?;
            anyhow::ensure!(
                crate::queue::SmartQueue::get_content_type(&path).is_some(),
                "Unsupported wallpaper on {name}"
            );
            paths.push(path);
        }
        paths.rotate_right(1);
        for (name, path) in names.iter().zip(&paths) {
            if let Some(queue) = &self.outputs[name].queue {
                anyhow::ensure!(
                    !crate::queue::BlacklistIdentity::new(&queue.stats.blacklist).contains(path),
                    "Wallpaper is blacklisted"
                );
            }
        }
        let mut changes = std::collections::HashMap::new();
        for (name, path) in names.into_iter().zip(paths) {
            let state = self.outputs.get_mut(&name).expect("validated output");
            if let Some(queue) = &mut state.queue {
                queue.enqueue_selected_image(path.clone());
                // An explicit swap must keep the queue's browser history aligned.
                if queue.pick_next().as_ref() != Some(&path) {
                    anyhow::bail!("Wallpaper on {name} is excluded by its queue");
                }
            }
            if let Some(change) = state.apply_selected_path(path) {
                changes.insert(name, change);
            }
        }
        Ok(changes)
    }

    /// Validate every target before changing any queue. None selects jump/set by root.
    pub(crate) fn prepare_media_selection(
        &mut self,
        path: &str,
        output: &Option<String>,
        jump: Option<bool>,
    ) -> anyhow::Result<()> {
        let source = crate::media_source::MediaSource::parse(path)?;
        let path = match source {
            crate::media_source::MediaSource::File(local) => {
                let canonical = std::fs::canonicalize(local)?;
                anyhow::ensure!(canonical.is_file(), "Wallpaper path is not a file");
                canonical
            }
            virtual_source => virtual_source.locator(),
        };
        let content_type = Self::resolve_content_type(&path, "manual selection")
            .ok_or_else(|| anyhow::anyhow!("Path is not supported media"))?;
        if content_type == crate::queue::ContentType::Image
            && !crate::media_source::MediaSource::is_virtual(&path)
            && !crate::renderer::is_shader_file(&path)
            && !crate::scene::is_scene(&path)
        {
            image::ImageReader::open(&path)?
                .with_guessed_format()?
                .into_dimensions()?;
        }
        if let Some(name) = output {
            anyhow::ensure!(self.outputs.contains_key(name), "Unknown output: {name}");
        }
        let targets = self.manual_queue_targets(output)?;
        self.validate_manual_queues(&targets, &path, jump)?;
        self.enqueue_manual_selection(targets, &path)
    }
}
