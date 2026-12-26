use crate::{feed::Item, state::State};
use sha2::{Digest, Sha256};
use url::Url;

pub fn normalize_url(input: &str, extra: &[String]) -> Option<String> {
    let mut url = Url::parse(input).ok()?;
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }
    url.set_fragment(None);
    let mut pairs: Vec<_> = url
        .query_pairs()
        .filter(|(key, _)| {
            let key = key.to_ascii_lowercase();
            !key.starts_with("utm_")
                && key != "fbclid"
                && key != "gclid"
                && !extra.iter().any(|p| p.eq_ignore_ascii_case(&key))
        })
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    pairs.sort();
    url.set_query(None);
    if !pairs.is_empty() {
        url.query_pairs_mut().extend_pairs(pairs);
    }
    let path = url.path().trim_end_matches('/').to_owned();
    url.set_path(&path);
    Some(url.into())
}

pub fn title_fingerprint(title: &str) -> Option<String> {
    let stripped: String = title
        .chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect();
    let normalized = stripped
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    (!normalized.is_empty()).then(|| format!("{:x}", Sha256::digest(normalized.as_bytes())))
}

pub struct Keys(Vec<String>);

impl Keys {
    pub fn for_item(item: &Item, extra: &[String]) -> Self {
        let mut keys = Vec::with_capacity(2);
        if let Some(url) = item.link.as_deref().and_then(|s| normalize_url(s, extra)) {
            keys.push(format!("url:{:x}", Sha256::digest(url.as_bytes())));
        }
        if let Some(hash) = title_fingerprint(&item.title) {
            keys.push(format!("title:{hash}"));
        }
        // Only fall back to feed-supplied id (or summary) when neither URL nor
        // normalized title yielded a key, avoiding false positives from reused GUIDs.
        if keys.is_empty() {
            if let Some(id) = item.id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                keys.push(format!("id:{:x}", Sha256::digest(id.as_bytes())));
            } else if let Some(summary) = item
                .summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                keys.push(format!("summary:{:x}", Sha256::digest(summary.as_bytes())));
            }
        }
        Self(keys)
    }

    pub fn seen(&self, state: &State) -> bool {
        self.0.iter().any(|key| state.seen.contains_key(key))
    }

    pub fn event_id(&self, item: &Item) -> String {
        // Prefer the normalized URL, then title, then the existing fallback keys.
        self.0.first().cloned().unwrap_or_else(|| {
            // Symbol-only items without a dedup key still need a stable delivery ID.
            let link = item.link.as_deref().unwrap_or_default();
            format!(
                "raw:{:x}",
                Sha256::digest(format!("{}\0{link}", item.title))
            )
        })
    }

    pub fn record(self, state: &mut State, now: u64) {
        for key in self.0 {
            state.seen.entry(key).or_insert(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_sorted_non_tracking_pairs() {
        let input = "HTTPS://EXAMPLE.COM/News///?z=1&utm_source=x&a=2&fbclid=y&a=1&GCLID=g&ref=test&UTM_medium=b#section";
        assert_eq!(
            normalize_url(input, &["Ref".into()]).as_deref(),
            Some("https://example.com/News?a=1&a=2&z=1")
        );
        assert_eq!(
            normalize_url("https://example.com?gclid=1", &[]).as_deref(),
            Some("https://example.com/")
        );
    }

    #[test]
    fn title_hash_is_normalized_and_never_groups_empty_titles() {
        assert_eq!(
            title_fingerprint("  Market,\n  NEWS! "),
            title_fingerprint("market news")
        );
        assert_eq!(
            title_fingerprint("abc").unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(title_fingerprint("..."), None);
    }

    #[test]
    fn either_key_suppresses_a_duplicate() {
        let mut state = State::default();
        let keys = |title: &str, path: &str| {
            Keys::for_item(
                &Item {
                    title: title.into(),
                    link: Some(format!("https://example.com/{path}")),
                    ..Default::default()
                },
                &[],
            )
        };
        keys("News!", "report").record(&mut state, 5);
        assert!(keys("news", "other").seen(&state));
        assert!(keys("Updated", "report/?utm_source=sample").seen(&state));
        assert!(!keys("Updated", "other").seen(&state));
    }

    #[test]
    fn event_ids_follow_the_primary_dedup_key() {
        let id = |title: &str, link: Option<&str>| {
            let item = Item {
                title: title.into(),
                link: link.map(str::to_owned),
                ..Default::default()
            };
            Keys::for_item(&item, &[]).event_id(&item)
        };
        assert_eq!(
            id("News", Some("https://example.com/report?utm_source=feed")),
            id("Updated", Some("https://example.com/report"))
        );
        assert_eq!(id("News!", None), id("news", None));
        assert_ne!(id("...", None), id("!!!", None));
    }

    #[test]
    fn falls_back_to_id_when_url_and_title_keys_are_absent() {
        let mut state = State::default();
        let item = Item {
            title: "...".into(),
            link: None,
            id: Some("urn:feed:item-42".into()),
            ..Default::default()
        };
        let keys = Keys::for_item(&item, &[]);
        assert!(!keys.seen(&state));
        keys.record(&mut state, 100);
        assert!(Keys::for_item(&item, &[]).seen(&state));
    }

    #[test]
    fn ttl_expires_at_boundary_without_refresh_on_duplicate() {
        let mut state = State::default();
        let item = Item {
            title: "Test".into(),
            ..Default::default()
        };
        for t in [10, 14] {
            Keys::for_item(&item, &[]).record(&mut state, t);
        }
        state.prune(14, 5);
        assert_eq!(state.seen.len(), 1);
        state.prune(15, 5);
        assert!(state.seen.is_empty());
    }
}
