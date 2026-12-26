use crate::{
    config::{local_path, Feed},
    state::Validators,
};
use anyhow::{ensure, Context, Result};
use reqwest::{
    header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED},
    Client, StatusCode,
};
use roxmltree::{Document, Node, ParsingOptions};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::path::Path;
use url::Url;

const MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct Item {
    pub title: String,
    pub link: Option<String>,
    pub id: Option<String>,
    pub published: Option<String>,
    pub summary: Option<String>,
}

fn children<'a>(parent: Node<'a, 'a>, name: &'a str) -> impl Iterator<Item = Node<'a, 'a>> {
    parent.children().filter(move |node| {
        node.is_element()
            && node.tag_name().name() == name
            && node.tag_name().namespace() == parent.tag_name().namespace()
    })
}

fn field(parent: Node<'_, '_>, name: &str) -> Option<String> {
    let node = children(parent, name).next()?;
    let value = node
        .descendants()
        .filter(Node::is_text)
        .filter_map(|n| n.text())
        .collect::<String>();
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_owned())
}

fn parse_item(node: Node<'_, '_>, atom: bool) -> Option<Item> {
    let title = field(node, "title").unwrap_or_default();
    let (link, id, published, summary) = if atom {
        let link = children(node, "link")
            .filter(|n| n.attribute("rel").unwrap_or("alternate") == "alternate")
            .filter_map(|n| n.attribute("href"))
            .map(str::trim)
            .find(|s| !s.is_empty())
            .map(str::to_owned);
        (
            link,
            field(node, "id"),
            field(node, "published").or_else(|| field(node, "updated")),
            field(node, "summary").or_else(|| field(node, "content")),
        )
    } else {
        let guid = field(node, "guid");
        let link = field(node, "link")
            .or_else(|| guid.clone().filter(|s| crate::config::http_url(s).is_ok()));
        let id = guid.or_else(|| link.clone());
        (link, id, field(node, "pubDate"), field(node, "description"))
    };
    if title.is_empty() && link.is_none() {
        return None;
    }
    Some(Item {
        title,
        link,
        id,
        published,
        summary,
    })
}

pub fn parse(xml: &str) -> Result<Vec<Item>> {
    let doc = Document::parse_with_options(
        xml,
        ParsingOptions {
            nodes_limit: 200_000,
            ..Default::default()
        },
    )
    .context("invalid feed XML")?;
    let root = doc.root_element();
    match root.tag_name().name() {
        "rss" => {
            let channel = children(root, "channel")
                .next()
                .context("RSS channel missing")?;
            Ok(children(channel, "item")
                .filter_map(|n| parse_item(n, false))
                .collect())
        }
        "feed" => Ok(children(root, "entry")
            .filter_map(|n| parse_item(n, true))
            .collect()),
        _ => anyhow::bail!("expected RSS or Atom"),
    }
}

pub enum Response {
    Unchanged(Validators),
    Updated(Vec<Item>, Validators),
}

pub fn feed_key(feed: &Feed) -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{}\0{}", feed.name, feed.url))
    )
}

async fn read_file(path: &Path) -> Result<Vec<u8>> {
    let metadata = tokio::fs::metadata(path).await?;
    ensure!(
        metadata.is_file() && metadata.len() <= MAX_BYTES as u64,
        "expected a file of at most 8 MiB"
    );
    Ok(tokio::fs::read(path).await?)
}

pub async fn fetch(client: &Client, feed: &Feed, previous: Validators) -> Result<Response> {
    let (bytes, validators, base) = if let Some(path) = local_path(&feed.url)? {
        (read_file(&path).await?, Validators::default(), None)
    } else {
        let mut request = client.get(&feed.url);
        if let Some(value) = &previous.etag {
            request = request.header(IF_NONE_MATCH, value);
        }
        if let Some(value) = &previous.last_modified {
            request = request.header(IF_MODIFIED_SINCE, value);
        }
        let mut response = request.send().await.map_err(reqwest::Error::without_url)?;
        let get = |name| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let mut validators = Validators {
            etag: get(ETAG),
            last_modified: get(LAST_MODIFIED),
        };
        if response.status() == StatusCode::NOT_MODIFIED {
            ensure!(
                previous.etag.is_some() || previous.last_modified.is_some(),
                "feed returned unsolicited 304 Not Modified"
            );
            validators.etag = validators.etag.or(previous.etag);
            validators.last_modified = validators.last_modified.or(previous.last_modified);
            return Ok(Response::Unchanged(validators));
        }
        ensure!(
            response.status() == StatusCode::OK,
            "feed returned {}",
            response.status()
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            ensure!(bytes.len() + chunk.len() <= MAX_BYTES, "feed exceeds 8 MiB");
            bytes.extend_from_slice(&chunk);
        }
        (bytes, validators, Some(response.url().clone()))
    };
    let mut items = parse(std::str::from_utf8(&bytes).context("feed must be UTF-8")?)?;
    if let Some(base) = base {
        for item in &mut items {
            if let Some(link) = &mut item.link {
                if Url::parse(link).is_err() {
                    if let Ok(absolute) = base.join(link) {
                        *link = absolute.into();
                    }
                }
            }
        }
    }
    Ok(Response::Updated(items, validators))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rss_fields_and_guid_fallback() {
        let items = parse(include_str!("../tests/fixtures/rss.xml")).unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].title, "NVDA reports earnings");
        assert_eq!(items[0].id.as_deref(), Some("report-1"));
        assert_eq!(
            items[0].link.as_deref(),
            Some("https://example.com/report?utm_source=feed")
        );
        assert_eq!(
            items[0].published.as_deref(),
            Some("Fri, 02 Jan 2026 15:00:00 GMT")
        );
        assert_eq!(items[0].summary.as_deref(), Some("Revenue & outlook"));
        assert_eq!(items[1].id, items[1].link);
        assert_eq!(items[1].summary.as_deref(), Some("Markets & policy"));
    }

    #[test]
    fn atom_alternate_link_and_date_fallback() {
        let items = parse(include_str!("../tests/fixtures/atom.xml")).unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].title, "Interest rate decision");
        assert_eq!(
            items[0].link.as_deref(),
            Some("https://example.com/decision")
        );
        assert_eq!(items[0].id.as_deref(), Some("urn:example:decision"));
        assert_eq!(items[0].published.as_deref(), Some("2026-01-02T14:00:00Z"));
        assert_eq!(items[0].summary.as_deref(), Some("Policy & markets"));
        assert_eq!(items[1].published.as_deref(), Some("2026-01-02T15:00:00Z"));
        assert_eq!(items[1].summary.as_deref(), Some("Second edition"));
        assert_eq!(
            items[1].link.as_deref(),
            Some("https://example.com/syndicated")
        );
    }

    #[test]
    fn rejects_malformed_or_unrecognized_feeds() {
        for xml in [
            "<rss>",
            "<rss/>",
            "<html/>",
            "<!DOCTYPE feed [<!ENTITY a 'test'>]><feed/>",
        ] {
            assert!(parse(xml).is_err());
        }
    }
}
