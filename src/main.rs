mod config;
mod error;
mod models;
mod llm;
mod store;
mod routes;

use std::net::SocketAddr;
//file server and the request logger
use tower_http::{services::ServeDir, trace::TraceLayer};
//filter that decides how much gets logged
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {

    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
       // .with_env_filter(EnvFilter::from_default_env())
        .init();

    let config=match config::Config::from_env() {
        Ok(cfg)=> cfg,
        Err(err)=>{
            eprintln!("Failed to load configuration: {}",err);
            std::process::exit(1);
        }
    };

    let store=store::Store::load(&config.data_file.clone()).await;
    let llm=llm::LlmClient::new(config.clone());
    let state=routes::AppState{ store, llm};

    let app= routes::router(state)
        .fallback_service(ServeDir::new("./static"))
        .layer(TraceLayer::new_for_http());

    let addr=SocketAddr::from(([127,0,0,1],config.port));

    let listener=tokio::net::TcpListener::bind(addr)
        .await
        .expect("Could not bind to port is something else using it");

    tracing::info!("Chatbot is running at http://{}",addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("Server crashed")

}

async fn shutdown_signal(){
    tokio::signal::ctrl_c()
        .await
        .expect("Failed to receive shutdown signal");
    tracing::info!("Shutting down server")
}