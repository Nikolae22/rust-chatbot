use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid:: Uuid;

#[derive(Debug,Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all= "lowercase")]
pub enum Role{
    User,
    Assistant,
}

#[derive(Serialize,Deserialize,Clone)]
pub struct Message{
    pub role: Role,
    pub content:String,
    pub  created_at:DateTime<Utc>
}

impl Message{
    pub fn new(role: Role, content: impl Into<String>)->Self{
        Self{
            role,
            content:content.into(),
            created_at: Utc::now(),
        }
    }
}

#[derive(Deserialize,Serialize,Clone)]
pub struct Conversation {
    pub id: Uuid,
    pub title: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub message: Vec<Message>,
}

impl Conversation{
    pub fn new ()->Self{
        let now=Utc::now();
        Self{
            id: Uuid::new_v4(),
            title: "New chat".to_string(),
            created_at: now,
            updated_at: now,
            message: Vec::new(),
        }
    }

    pub fn push(&mut self, message: Message){
        if self.message.is_empty() && message.role == Role::User {
            self.title=make_title(&message.content);
        }

        self.updated_at=Utc::now();
        self.message.push(message);
    }
}

fn make_title(text:&str)->String{
    const MAX_CHARS:usize=40;
    let one_line=text.split_whitespace().collect::<Vec<_>>().join(" ");

    if one_line.chars().count() <=MAX_CHARS {
        one_line
    }else {
        let short: String =one_line.chars().take(MAX_CHARS).collect();
        format!("{}...",short.trim_end())
    }
}

#[derive(Debug, Serialize)]
pub struct ConversationSummary{
    pub id: Uuid,
    pub title: String,
    pub updated_at: DateTime<Utc>,
    pub message_count: usize,
}

impl From<&Conversation> for ConversationSummary {
    fn from(c: &Conversation) -> Self {
        Self{
            id: c.id,
            title: c.title.clone(),
            updated_at: c.updated_at,
            message_count: c.message.len(),
        }
    }
}

#[derive(Serialize)]
pub struct SendMessageResponse{
    pub reply: Message,
}

#[derive(Debug, Deserialize)]
pub struct SendMessageRequest {
    pub content: String,
}

pub enum StreamUpdate {
    Delta(String),
    Done,
    Error(String),
}

#[cfg(test)]
mod tests{
    use super::*;

    #[test]
    fn short_title_are_kept(){
        assert_eq!(make_title("Hello world"),"Hello world")
    }

    #[test]
    fn long_titles_are_truncated(){
        let title=make_title(&"a".repeat(100));
        assert_eq!(
            title.chars().count(), 43);
        assert!(title.ends_with("..."));
    }

    #[test]
    fn whitespace_is_collapsed(){
        assert_eq!(make_title("hi\n\n\t there"),"hi there");
    }

    #[test]
    fn first_user_message_sets_title(){
        let mut convo=Conversation::new();
        convo.push(Message::new(Role::User,"What is rust"));
        convo.push(Message::new(Role::User,"What is axum"));
        assert_eq!(convo.title,"What is rust");
        assert_eq!(convo.message.len(), 2)
    }
}