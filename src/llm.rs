// duration type for timeouts
use::std::time::Duration;
// .next() method for reading streams
use futures_util::StreamExt;
//drivers that convert structs to and from json
use serde::{Deserialize,Serialize};
//mpsc, a channel fo sending values between tasks
use tokio::sync::mpsc;

use crate::{
    config::Config,
    error::AppError,
    models::{Message, Role, StreamUpdate}
};

const API_BASE:&str="https://generativelanguage.googleapis.com/v1beta/models";
const MAX_HISTORY_MESSAGES:usize=40;


#[derive(Clone)]
pub struct LlmClient{
    http: reqwest::Client,
    config: Config
}

#[derive(Serialize)]
#[serde(rename_all= "camelCase")]
struct  ApiRequest<'a>{
    system_instruction: ApiContent<'a>,
    contents: Vec<ApiContent<'a>>,
    generation_config: GenerationConfig,
}

#[derive(Serialize)]
struct ApiContent<'a>{
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<&'static str>,
    parts: Vec<ApiPart<'a>>,
}

#[derive(Serialize)]
struct ApiPart<'a> {
    text: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all= "camelCase")]
struct GenerationConfig {
    max_output_tokens: u32,
}

#[derive(Deserialize)]
#[serde(rename_all= "camelCase")]
struct ApiResponse{
    #[serde(default)]
    candidates: Vec<Candidate>,
    prompt_feedback: Option<PromptFeedback>,
    error: Option<ApiErrorBody>
}

#[derive(Deserialize)]
struct Candidate{
    content: Option<CandidateContent>
}

#[derive(Deserialize)]
struct CandidateContent {
    #[serde(default)]
    parts: Vec<ResponsePart>
}

#[derive(Deserialize )]
struct ResponsePart{
    #[serde(default)]
    text: String,
    #[serde(default)]
    thought: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PromptFeedback{
    block_reason: Option<String>,
}

#[derive(Deserialize)]
struct ApiErrorEnvelope{
    error: ApiErrorBody
}


#[derive(Deserialize)]
struct  ApiErrorBody{
    message: String,
}

impl ApiResponse {
    fn text(&self) ->String{
        self.candidates
            .first()
            .and_then(|c| c.content.as_ref())
            .map(|content| {
                content
                    .parts
                    .iter()
                    .filter(|p| !p.thought)
                    .map(|p| p.text.as_str())
                    .collect::<String>()
            })
            .unwrap_or_default()
    }

    fn problem(&self) -> Option<String> {
        if let Some(error)=&self.error{
            return Some(error.message.clone())
        }
        self.prompt_feedback
            .as_ref()
            .and_then(|feedback| feedback.block_reason.clone())
            .map(|reason| format!("Gemini blocked this message ({}), try rephrasing",reason))
    }
}

fn api_role(role: Role) -> &'static str {
    match role {
        Role::User => "user",
        Role::Assistant => "model",
    }
}

impl LlmClient{
    pub fn new(config:Config) ->Self{
        let http=reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .expect("Failed to create HTTP client");

        Self {http, config}
    }

    fn build_request(&self, history: &[Message], stream: bool) -> reqwest::RequestBuilder{
        let start= history.len().saturating_sub(MAX_HISTORY_MESSAGES);
        let mut recent= &history[start..];
        if recent.first()
            .map(|m| m.role) == Some(Role::Assistant){
            recent = &recent[1..];
        }

        let contents=recent
            .iter()
            .map(|m| ApiContent {
                role: Some(api_role(m.role)),
                parts: vec![ApiPart {text: &m.content}]
            })
            .collect();

        let body =ApiRequest{
            system_instruction: ApiContent{
                role: None,
                parts: vec![ApiPart {text: &self.config.system_prompt}]
            },
            contents,
            generation_config: GenerationConfig{
                max_output_tokens: self.config.max_tokens,
            }

        };

        let action= if stream { "streamGenerateContent?alt=sse"} else { "generateContent" };
        let url= format!{"{API_BASE}/{}:{action}",self.config.model};

        self.http
            .post(url)
            .header("x-goog-api-key", &self.config.api_key)
            .json(&body)
    }

    pub async fn complete(&self , history: &[Message]) ->Result<String, AppError> {
        let resp=self.build_request(history,false).send().await?;

        let resp=check_status(resp).await?;
        let data:ApiResponse=resp.json().await?;

        if let Some(problem) = data.problem() {
            return  Err(AppError::Llm(problem))
        }

        let text=data.text();
        if text.is_empty(){
            return Err(AppError::Llm("empty response".to_string()))
        }
        Ok(text)
    }

    pub async fn stream(
        &self,
        history: &[Message],
        //per inviare chunk/eventi in tempo reale verso chi sta leggendo lo stream
        tx: &mpsc::Sender<StreamUpdate>
    ) -> Result<String, AppError> {
        let resp= self.build_request(history, true).send().await?;
        let resp=check_status(resp).await?;

        let mut bytes=resp.bytes_stream();
        let mut buffer: Vec<u8>=Vec::new();
        let mut full_text=String::new();

        while let Some(chunk)= bytes.next().await {
            buffer.extend_from_slice(&chunk?);

            while let Some((end, sep_len)) = find_event_end(&buffer) {
                let raw: Vec<u8> = buffer.drain(..end + sep_len).collect();
                if !handle_event(&raw, &mut full_text, tx).await? {
                    return Ok(full_text);
                }
            }
        }
        if !buffer.is_empty(){
                handle_event(&buffer, &mut full_text, tx).await?;
            }

            if full_text.is_empty() {
                return Err(AppError::Llm("empty response".to_string()))
            }

        Ok(full_text)
    }
}

async fn handle_event(raw: &[u8], full_text: &mut String, tx: &mpsc::Sender<StreamUpdate>) -> Result<bool, AppError>{

    let raw= String::from_utf8_lossy(raw);

    for line in raw.lines() {
        let Some(data)=line.strip_prefix("data:") else { continue };

        let chunk: ApiResponse=match serde_json::from_str(data.trim()) {
            Ok(chunk) => chunk,
            Err(err)=>{
                tracing::warn!("Skipping unreadable event :{err}");
                continue
            }
        };

        if let Some(problem)= chunk.problem(){
            return  Err(AppError::Llm(problem))
        }

        let text=chunk.text();
        if text.is_empty() {
            continue;
        }

        full_text.push_str(&text);

        if tx.send(StreamUpdate::Delta(text)).await.is_err() {
            tracing::info!("Client disconnected stopping stream");
            return Ok(false);
        }
    }
    Ok(true)
}

async  fn check_status(resp: reqwest::Response) -> Result<reqwest::Response, AppError>{
    let status=resp.status();
    if status.is_success() {
        return Ok(resp)
    }

    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(AppError::Llm("rate limit".to_string()))
    }

    let body =resp.text().await.unwrap_or_default();
    let message=serde_json::from_str::<ApiErrorEnvelope>(&body)
        .map(|e| e.error.message)
        .unwrap_or(body);

    Err(AppError::Llm(format!("{status} : {message}")))
}

//find where it is and how many bites is long
fn find_event_end(buf: &[u8])-> Option<(usize,usize)>{
    let lf =buf.windows(2).position(|w| w == b"\n\n")
        .map(|p| (p,2));

    let crlf= buf.windows(4).position(|w| w == b"\r\n\r\n")
        .map(|p| (p,4));

    match(lf,crlf) {
        (Some(a), Some(b)) => Some(if a.0 <b.0 {a} else {b}),
        (a,b)=> a.or(b)
    }
}

#[cfg(test)]

mod tests{
    use super::*;


    #[test]
    fn finds_lf_and_crlf_boundaries(){
        assert_eq!(find_event_end(b"data: x\n\nrest"),Some((7,2)));
        assert_eq!(find_event_end(b"data: x\r\n\r\nrest"),Some((7,4)));
        assert_eq!(find_event_end(b"partial"),None);
    }

    #[test]
    fn reads_text_and_skips_thoughts(){
        let json = r#"{
        "candidates": [
            {
                "content": {
                    "role": "model",
                    "parts": [
                        { "text": "thinking...", "thought": true },
                        { "text": "Hi" },
                        { "text": " there" }
                    ]
                }
            }
        ]
    }"#;
        let resp: ApiResponse =serde_json::from_str(json).unwrap();
        assert_eq!(resp.text(),"Hi there");
        assert!(resp.problem().is_none())
    }

    #[test]
    fn reports_blocked_prompts(){
        let json= r#"{"promptFeedback":{"blockReason":"SAFETY"}}"#;
        let resp: ApiResponse=serde_json::from_str(json).unwrap();
        assert!(resp.problem().unwrap().contains("SAFETY"));
    }

    #[test]
    fn assistant_becomes_model_role(){
        assert_eq!(api_role(Role::User),"user");
        assert_eq!(api_role(Role::Assistant),"model");
    }
}