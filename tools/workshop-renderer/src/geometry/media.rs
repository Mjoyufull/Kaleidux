use anima::{media::MediaSnapshot, render::scenescript::MediaEventInput};

#[derive(Default)]
pub(super) struct Media {
    last: Option<MediaSnapshot>,
}

impl Media {
    pub(super) fn events(&mut self, snapshot: Option<&MediaSnapshot>) -> Vec<MediaEventInput> {
        let Some(media) = snapshot else {
            self.last = None;
            return Vec::new();
        };
        let mut events = Vec::new();
        let previous = self.last.as_ref();
        if previous.is_none_or(|old| old.enabled != media.enabled) {
            events.push(MediaEventInput::Status {
                enabled: media.enabled,
            });
        }
        let state_changed = previous.is_none_or(|old| old.state != media.state);
        if state_changed {
            events.push(MediaEventInput::Playback {
                state: media.state.as_we_code(),
            });
        }
        let track_changed = previous.is_none_or(|old| old.props_rev != media.props_rev);
        if track_changed {
            events.push(MediaEventInput::Properties {
                title: media.title.clone(),
                artist: media.artist.clone(),
                album_title: media.album_title.clone(),
                album_artist: media.album_artist.clone(),
                sub_title: media.sub_title.clone(),
                genres: media.genres.clone(),
                content_type: media.content_type.clone(),
            });
        }
        if previous.is_none_or(|old| old.thumb_rev != media.thumb_rev) {
            events.push(MediaEventInput::Thumbnail {
                has_thumbnail: media.has_thumbnail,
                primary_color: media.palette.primary,
                secondary_color: media.palette.secondary,
                tertiary_color: media.palette.tertiary,
                text_color: media.palette.text,
                high_contrast_color: media.palette.high_contrast,
            });
        }
        if state_changed
            || track_changed
            || previous.is_some_and(|old| {
                (old.position - media.position).abs() >= 0.25
                    || (old.duration - media.duration).abs() > 0.01
            })
        {
            events.push(MediaEventInput::Timeline {
                position: media.position,
                duration: media.duration,
            });
        }
        if !events.is_empty() {
            self.last = Some(media.clone());
        }
        events
    }
}
