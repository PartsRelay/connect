//! The gRPC link between connect and the core. `buf generate` writes `gen`
//! from the proto files of PartsRelay/protobuf.
//!
//! The two services sit in the same private network and talk standard gRPC
//! over cleartext HTTP/2. No key is exchanged: the network protects the calls.

use std::collections::HashMap;
use std::future::Future;

use tokio::net::TcpListener;
use tonic::metadata::MetadataMap;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Error, Server};
use tonic::{Request, Response, Status};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

/// The messages, the server and the client of `connect_api.v1`.
pub mod v1 {
    include!("../gen/connect_api.v1.rs");
}

use v1::article_service_server::{ArticleService, ArticleServiceServer};

/// The metadata that tells which company a call is for.
pub const WORKSPACE_METADATA: &str = "workspace-id";

/// The metadata that names the management system of that company.
pub const SOURCE_METADATA: &str = "connect-source";

/// A management system, as the core asks about it.
#[tonic::async_trait]
pub trait Connector: Send + Sync + 'static {
    /// The articles of the company `workspace_id`.
    async fn list_articles(
        &self,
        workspace_id: i64,
        request: v1::ListArticlesRequest,
    ) -> Result<v1::ListArticlesResponse, Status>;
}

/// The management systems connect speaks to. Each one is a folder of connect
/// and goes by the name of that folder, which the core keeps for a company.
#[derive(Default)]
pub struct Sources(HashMap<&'static str, Box<dyn Connector>>);

impl Sources {
    /// Adds the management system of the folder `name`.
    pub fn with(mut self, name: &'static str, connector: impl Connector) -> Self {
        self.0.insert(name, Box::new(connector));
        self
    }

    fn named(&self, metadata: &MetadataMap) -> Result<&dyn Connector, Status> {
        let name = metadata
            .get(SOURCE_METADATA)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Status::invalid_argument("The connect-source metadata is missing"))?;

        self.0
            .get(name)
            .map(Box::as_ref)
            .ok_or_else(|| Status::not_found(format!("No management system is named {name}")))
    }
}

struct Articles(Sources);

#[tonic::async_trait]
impl ArticleService for Articles {
    async fn list_articles(
        &self,
        request: Request<v1::ListArticlesRequest>,
    ) -> Result<Response<v1::ListArticlesResponse>, Status> {
        let workspace_id = workspace_of(request.metadata())?;
        let connector = self.0.named(request.metadata())?;
        let listed = connector
            .list_articles(workspace_id, request.into_inner())
            .await?;

        Ok(Response::new(listed))
    }
}

fn workspace_of(metadata: &MetadataMap) -> Result<i64, Status> {
    metadata
        .get(WORKSPACE_METADATA)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| Status::invalid_argument("The workspace-id metadata must be a number"))
}

/// Answers the calls of the core on `listener` until `shutdown` ends, each
/// with the management system its metadata names.
pub async fn serve(
    listener: TcpListener,
    sources: Sources,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Error> {
    let (health, health_service) = tonic_health::server::health_reporter();
    health.set_serving::<ArticleServiceServer<Articles>>().await;

    Server::builder()
        .add_service(health_service)
        .add_service(ArticleServiceServer::new(Articles(sources)))
        .serve_with_incoming_shutdown(TcpIncoming::from(listener), shutdown)
        .await
}

/// The core, as connect calls it: today only its health.
pub struct Core {
    health: HealthClient<Channel>,
}

impl Core {
    /// `url` is the gRPC port of the core, like `http://core:50051`.
    pub fn new(url: &str) -> Result<Self, Error> {
        let channel = Endpoint::new(url.to_owned())?.connect_lazy();

        Ok(Self {
            health: HealthClient::new(channel),
        })
    }

    /// Whether the core answers and says it is serving.
    pub async fn is_serving(&mut self) -> Result<bool, Status> {
        let checked = self.health.check(HealthCheckRequest::default()).await?;

        Ok(checked.into_inner().status() == ServingStatus::Serving)
    }
}
