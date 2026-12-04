use crate::{config::Config, database};
use anyhow::{Context, Result};
use reqwest::{Client, Url};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::{collections::HashSet, time::Duration};

fn gemini_url(config: &Config, endpoint: &str, key: &str) -> Result<Url> {
    let base = config
        .gemini_base_url
        .as_deref()
        .unwrap_or("https://generativelanguage.googleapis.com/v1beta");
    let mut url = Url::parse(base).context("Gemini API 地址无效")?;
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.query().is_none()
            && url.fragment().is_none(),
        "Gemini API 地址无效"
    );
    let base_path = url.path().trim_end_matches('/');
    let versioned_path = if base_path.is_empty() {
        "/v1beta"
    } else {
        base_path
    };
    url.set_path(&format!("{versioned_path}/{endpoint}"));
    url.query_pairs_mut().append_pair("key", key);
    Ok(url)
}

pub async fn generate(
    db: &SqlitePool,
    config: &Config,
    user_message: &str,
) -> Result<Option<String>> {
    if !database::autoreply_enabled(db).await? {
        return Ok(None);
    }
    let knowledge = database::knowledge_content(db).await?;
    if knowledge.trim().is_empty() {
        return Ok(None);
    }
    let provider = database::setting(db, "ai_provider")
        .await?
        .unwrap_or_else(|| "gemini".into());
    let model = database::model_name(db, &provider).await?;
    let rules = "你是客服助手，必须严格根据知识库回答。不要编造知识库没有的信息；没有答案时回复‘抱歉，我无法根据现有知识库回答您的问题，请稍后管理员会为您回复。’；回答简洁友好，并可使用 Markdown。";
    let client = Client::builder().timeout(Duration::from_secs(30)).build()?;
    let text = if provider.eq_ignore_ascii_case("openai") {
        let Some(key) = config.openai_api_key.as_deref() else {
            tracing::warn!("自动回复已开启但 OPENAI_API_KEY 未设置");
            return Ok(None);
        };
        let url = format!(
            "{}/chat/completions",
            config.openai_base_url.trim_end_matches('/')
        );
        let response=client.post(url).bearer_auth(key).json(&json!({"model":model,"messages":[{"role":"system","content":format!("{rules}\n\n知识库：\n{knowledge}")},{"role":"user","content":user_message}]})).send().await.map_err(|_|anyhow::anyhow!("OpenAI network request failed"))?.error_for_status().map_err(|_|anyhow::anyhow!("OpenAI returned an unsuccessful status"))?;
        let body: Value = response
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("OpenAI returned an invalid response"))?;
        body.pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .map(str::to_owned)
    } else {
        let Some(key) = config.gemini_api_key.as_deref() else {
            tracing::warn!("自动回复已开启但 GEMINI_API_KEY 未设置");
            return Ok(None);
        };
        let url = gemini_url(config, &format!("models/{model}:generateContent"), key)?;
        let prompt =
            format!("{rules}\n\n--- 知识库 ---\n{knowledge}\n\n--- 用户问题 ---\n{user_message}");
        let response = client
            .post(url)
            .json(&json!({"contents":[{"parts":[{"text":prompt}]}]}))
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Gemini network request failed"))?
            .error_for_status()
            .map_err(|_| anyhow::anyhow!("Gemini returned an unsuccessful status"))?;
        let body: Value = response
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("Gemini returned an invalid response"))?;
        body.pointer("/candidates/0/content/parts/0/text")
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let Some(text) = text.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if !is_actionable_answer(&text) {
        return Ok(None);
    }
    Ok(Some(text))
}

fn is_actionable_answer(text: &str) -> bool {
    let text = text.trim();
    !text.is_empty()
        && !text.contains("无法根据现有知识库")
        && !text.contains("抱歉，我无法根据现有知识库")
}

pub async fn test_connection(config: &Config, provider: &str) -> Result<()> {
    let client = Client::builder().timeout(Duration::from_secs(15)).build()?;
    model_request(&client, config, provider, None).await?;
    Ok(())
}

async fn model_request(
    client: &Client,
    config: &Config,
    provider: &str,
    page_token: Option<&str>,
) -> Result<reqwest::Response> {
    let request = match provider {
        "openai" => client
            .get(format!(
                "{}/models",
                config.openai_base_url.trim_end_matches('/')
            ))
            .bearer_auth(
                config
                    .openai_api_key
                    .as_deref()
                    .context("OPENAI_API_KEY 未设置")?,
            ),
        "gemini" => {
            let key = config
                .gemini_api_key
                .as_deref()
                .context("GEMINI_API_KEY 未设置")?;
            let mut url = gemini_url(config, "models", key)?;
            if let Some(token) = page_token {
                url.query_pairs_mut().append_pair("pageToken", token);
            }
            client.get(url)
        }
        _ => anyhow::bail!("未知的 AI 提供商"),
    };
    request
        .send()
        .await
        .map_err(|_| anyhow::anyhow!("无法连接到 {provider} API"))?
        .error_for_status()
        .map_err(|error| {
            anyhow::anyhow!(
                "{provider} API 返回 {}",
                error.status().map_or(0, |status| status.as_u16())
            )
        })
}

pub(crate) async fn list_models(config: &Config, provider: &str) -> Result<Vec<String>> {
    let client = Client::builder().timeout(Duration::from_secs(10)).build()?;
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut models = Vec::new();
        let mut seen = HashSet::new();
        let mut seen_pages = HashSet::new();
        let mut page_token = None;
        loop {
            let body = model_request(&client, config, provider, page_token.as_deref())
                .await?
                .json::<Value>()
                .await
                .map_err(|_| anyhow::anyhow!("{provider} 模型列表响应无效"))?;
            let models_key = if provider == "gemini" {
                "models"
            } else {
                "data"
            };
            let model_list = body
                .get(models_key)
                .and_then(Value::as_array)
                .with_context(|| format!("{provider} 模型列表响应无效"))?;
            let fields = if provider == "gemini" {
                ["name", "id"]
            } else {
                ["id", "name"]
            };
            for item in model_list {
                let Some(name) = fields.iter().find_map(|field| {
                    item.get(field)
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                }) else {
                    continue;
                };
                let name = normalize_model_name(name);
                if !name.is_empty() && seen.insert(name.to_owned()) {
                    models.push(name.to_owned());
                }
            }
            if provider == "openai" {
                return Ok(models);
            }
            let Some(next) = body
                .get("nextPageToken")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                return Ok(models);
            };
            anyhow::ensure!(
                seen_pages.insert(next.to_owned()),
                "Gemini 返回了重复的模型列表分页"
            );
            page_token = Some(next.to_owned());
        }
    })
    .await
    .context("获取模型列表超时")?
}

fn normalize_model_name(name: &str) -> &str {
    let name = name.trim();
    name.rsplit_once("/models/")
        .map(|(_, model)| model)
        .or_else(|| name.strip_prefix("models/"))
        .unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use super::is_actionable_answer;
    #[test]
    fn identifies_unavailable_answer_without_calling_api() {
        assert!(!is_actionable_answer(
            "抱歉，我无法根据现有知识库回答您的问题"
        ));
        assert!(is_actionable_answer("请查看管理员回复的步骤。"));
        assert!(!is_actionable_answer(" \n "));
    }
}
