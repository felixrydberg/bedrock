//! Thin entry point: `bedrock_analytics::run` holds the node so `bedrock-sim` runs the same code (B-23a).

#[tokio::main]
async fn main() -> Result<(), bedrock_lib::node::ConfigError> {
    bedrock_lib::node::init_tracing();
    bedrock_analytics::run(bedrock_lib::node::load::<bedrock_analytics::AnalyticsConfig>()?).await
}
