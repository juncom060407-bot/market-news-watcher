use crate::feed::Item;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    High,
    #[default]
    Normal,
    Low,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Rule {
    pub name: String,
    pub priority: Priority,
    pub tickers: Vec<String>,
    pub include_keywords: Vec<String>,
    pub exclude_keywords: Vec<String>,
    pub sources: Vec<String>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct RuleMatch<'a> {
    pub name: &'a str,
    pub priority: Priority,
    pub reasons: Vec<String>,
}

fn word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn has_ticker(text: &str, ticker: &str) -> bool {
    let ticker = ticker.trim_start_matches('$').to_lowercase();
    !ticker.is_empty()
        && text.match_indices(&ticker).any(|(start, _)| {
            !text[..start].chars().next_back().is_some_and(word)
                && !text[start + ticker.len()..]
                    .chars()
                    .next()
                    .is_some_and(word)
        })
}

pub fn matches<'a>(item: &Item, source: &str, rules: &'a [Rule]) -> Vec<RuleMatch<'a>> {
    let text = format!(
        "{}\n{}",
        item.title,
        item.summary.as_deref().unwrap_or_default()
    )
    .to_lowercase();
    let contains = |term: &String| text.contains(&term.to_lowercase());
    let mut hits = Vec::new();
    for rule in rules {
        if (!rule.sources.is_empty() && !rule.sources.iter().any(|s| s == source))
            || rule.exclude_keywords.iter().any(contains)
        {
            continue;
        }
        let mut reasons = Vec::new();
        for ticker in &rule.tickers {
            if has_ticker(&text, ticker) {
                reasons.push(format!("ticker:{ticker}"));
            }
        }
        for keyword in &rule.include_keywords {
            if contains(keyword) {
                reasons.push(format!("keyword:{keyword}"));
            }
        }
        if rule.tickers.is_empty() && rule.include_keywords.is_empty() {
            reasons.push("all".into());
        }
        if !reasons.is_empty() {
            hits.push(RuleMatch {
                name: &rule.name,
                priority: rule.priority,
                reasons,
            });
        }
    }
    hits
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tickers_have_word_boundaries() {
        let rules = [Rule {
            tickers: vec!["NVDA".into()],
            ..Default::default()
        }];
        for (text, expected) in [
            ("$NVDA", true),
            ("(nvda)", true),
            ("NVDA", true),
            ("NVDAX", false),
            ("ANVDA", false),
            ("_NVDA", false),
            ("NVDA2", false),
            ("αNVDA", false),
        ] {
            let item = Item {
                title: text.into(),
                ..Default::default()
            };
            assert_eq!(
                !matches(&item, "news", &rules).is_empty(),
                expected,
                "{text}"
            );
        }
    }

    #[test]
    fn sources_and_exclusions_override_positive_terms() {
        let rules = [
            Rule {
                name: "news".into(),
                priority: Priority::High,
                sources: vec!["wire".into()],
                tickers: vec!["NVDA".into()],
                include_keywords: vec!["report".into()],
                exclude_keywords: vec!["draft".into()],
            },
            Rule::default(),
        ];
        let mut item = Item {
            title: "Report".into(),
            ..Default::default()
        };
        assert_eq!(matches(&item, "other", &rules)[0].reasons, ["all"]);
        assert_eq!(
            matches(&item, "wire", &rules)[0].reasons,
            ["keyword:report"]
        );
        item.summary = Some("$NVDA".into());
        let hits = matches(&item, "wire", &rules);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].reasons, ["ticker:NVDA", "keyword:report"]);
        assert_eq!(hits[0].priority, Priority::High);
        item.summary = Some("DRAFT $NVDA".into());
        assert_eq!(matches(&item, "wire", &rules).len(), 1);
    }
}
