
use std::{collections::HashMap, fmt::Display, path::PathBuf, sync::Arc};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::{
    //our error type
    error::AppError,
    //our data shapes
    models::{Conversation, ConversationSummary,Message}
};

#[derive(Clone)]
pub struct Store{
    inner: Arc<RwLock<HashMap<Uuid, Conversation>>>,
    path: PathBuf,
    save_lock:Arc<Mutex<()>>
}

fn storage_err(e: impl Display)-> AppError{
    AppError::Storage(format!("Storage error {}",e.to_string()))
}

impl Store {
    //load from disk or start empty
    pub  async fn load(path: impl Into<PathBuf>) -> Self{
        let path=path.into();
        let conversations: Vec<Conversation> = match tokio::fs::read_to_string(&path).await {
            Ok(text)=>serde_json::from_str(&text).unwrap_or_else(|err| {
                tracing::warn!("could not read {} : {err}",path.display());
                Vec::new()
            }),
            Err(_)=>Vec::new()
        };

        tracing::info!("Loaded {} conversations",conversations.len());

        let map =conversations.into_iter()
            .map(|c| (c.id, c))
            .collect();

        Self {
            inner: Arc::new(RwLock::new(map)),
            path,
            save_lock: Arc::new(Mutex::new(()))
        }
    }

    //write to disk safely
    async fn persist(&self) -> Result<(), AppError> {
        let _guard=self.save_lock.lock().await;

        let json = {
            let map=self.inner.read().await;
            let all: Vec<&Conversation> = map.values().collect();
            serde_json::to_string_pretty(&all).map_err(storage_err)?
        };

        if let Some(parent)= self.path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await.map_err(storage_err)?
            }
        }

        let tmp=self.path.with_extension("json.tmp");
        tokio::fs::write(&tmp, json).await.map_err(storage_err)?;
        tokio::fs::rename(&tmp, &self.path).await.map_err(storage_err)?;
        Ok(())
    }

    //list every chat for out sidebar
    pub async fn list(&self) -> Vec<ConversationSummary> {
        let map =self.inner.read().await;
        let mut list:Vec<ConversationSummary> = map.values()
            .map(ConversationSummary::from).collect();
        list.sort_by(|a,b| b.updated_at.cmp(&a.updated_at));
        list
    }

    //create an empty caht
    pub async fn create(&self) -> Result<Conversation, AppError> {
        let convo=Conversation::new();
        self.inner.write().await.insert(convo.id, convo.clone());
        self.persist().await?;
        Ok(convo)
    }

    //get chat by id
    pub async fn get(&self, id:Uuid)->Result<Conversation, AppError> {
        self.inner
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or(storage_err("Conversation not found"))
    }

    //delete acaht
    pub  async fn delete(&self, id:Uuid) -> Result<(), AppError> {
        let removed=self.inner.write().await.remove(&id);
        if removed.is_none() {
            return Err(AppError::NotFound)
        }
        self.persist().await
    }

    //add message to chat
    pub async fn add_message(&self, id:Uuid, message: Message)-> Result<Conversation, AppError>{
        let updated={
            let mut map=self.inner.write().await;
            let convo=(map).get_mut(&id).ok_or(AppError::NotFound)?;
            convo.push(message);
            convo.clone()
        };
        self.persist().await?;
        Ok(updated)
    }

    //remove last message if gemine failed
    pub async fn pop_last_message(&self, id:Uuid) ->Result<(), AppError>{
        {
            let mut map=self.inner.write().await;
            let convo=(map).get_mut(&id).ok_or(AppError::NotFound)?;
            convo.message.pop();
        }
        self.persist().await
    }
}