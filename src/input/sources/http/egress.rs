use super::{AudioStreamError, Client, Duration, HttpClient};
use reqwest::{
    dns::{Addrs, Name, Resolve, Resolving},
    redirect::Policy,
    Url,
};
use std::{fmt::Debug, io, net::IpAddr, sync::Arc};

/// Destination checks shared by playback, range reopens and redirects.
pub trait HttpEgressPolicy: Debug + Send + Sync + 'static {
    /// Check the URL including any literal address before opening a connection.
    fn check_url(&self, scope: Option<&Url>, url: &Url) -> io::Result<()>;
    /// Check each address returned by the connector's DNS lookup.
    fn check_address(&self, scope: Option<&Url>, host: &str, ip: IpAddr) -> io::Result<()>;
    /// Check the next destination, including its URL, and enforce a hop limit.
    fn check_redirect(&self, scope: Option<&Url>, previous: &[Url], next: &Url) -> io::Result<()>;
}

/// Marks a DNS answer the policy rejected, so it is never retried.
#[derive(Debug)]
pub(super) struct Denied(io::Error);

impl std::fmt::Display for Denied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for Denied {}

#[derive(Debug)]
pub(super) struct Routes {
    public: Client,
    policy: Arc<dyn HttpEgressPolicy>,
    scoped: Vec<(Url, Client)>,
}

impl Routes {
    pub(super) fn select(&self, url: &Url) -> io::Result<&Client> {
        let (scope, client) = self
            .scoped
            .iter()
            .find(|(origin, _)| same_origin(origin, url))
            .map_or((None, &self.public), |(origin, client)| {
                (Some(origin), client)
            });
        self.policy.check_url(scope, url)?;
        Ok(client)
    }
}

impl HttpClient {
    /// Isolate each trusted origin in its own connection pool and resolver.
    pub fn with_policy(
        timeout: Duration,
        policy: Arc<dyn HttpEgressPolicy>,
        scoped_origins: Vec<Url>,
    ) -> Result<Self, AudioStreamError> {
        Self::with_policy_and_proxy(timeout, policy, scoped_origins, None)
    }

    /// Use the configured proxy for public streams, including range reopens.
    pub fn with_policy_and_proxy(
        timeout: Duration,
        policy: Arc<dyn HttpEgressPolicy>,
        scoped_origins: Vec<Url>,
        proxy: Option<&Url>,
    ) -> Result<Self, AudioStreamError> {
        let build = |scope: Option<Url>| {
            let resolver = Resolver {
                scope: scope.clone(),
                policy: policy.clone(),
            };
            let guard = policy.clone();
            let builder = Self::builder(timeout).no_proxy().referer(false);
            let builder = match proxy.filter(|_| scope.is_none()) {
                Some(url) => builder.proxy(
                    reqwest::Proxy::all(url.as_str())
                        .map_err(|e| AudioStreamError::Fail(Box::new(e.without_url())))?,
                ),
                None => builder.dns_resolver(Arc::new(resolver)),
            };
            builder
                .redirect(Policy::custom(move |attempt| {
                    match guard.check_redirect(scope.as_ref(), attempt.previous(), attempt.url()) {
                        Ok(()) => attempt.follow(),
                        Err(err) => attempt.error(err),
                    }
                }))
                .build()
                .map_err(|e| AudioStreamError::Fail(Box::new(e)))
        };
        let public = build(None)?;
        let mut scoped = Vec::with_capacity(scoped_origins.len());
        for origin in scoped_origins {
            let client = build(Some(origin.clone()))?;
            scoped.push((origin, client));
        }
        Ok(Self(
            public.clone(),
            Some(Arc::new(Routes {
                public,
                policy,
                scoped,
            })),
        ))
    }
}

#[derive(Clone)]
struct Resolver {
    scope: Option<Url>,
    policy: Arc<dyn HttpEgressPolicy>,
}

impl Resolve for Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        let guard = self.clone();
        Box::pin(async move {
            let addresses = tokio::net::lookup_host((name.as_str(), 0)).await?;
            let mut checked = Vec::new();
            for address in addresses {
                guard
                    .policy
                    .check_address(guard.scope.as_ref(), name.as_str(), address.ip())
                    .map_err(Denied)?;
                checked.push(address);
            }
            Ok(Box::new(checked.into_iter()) as Addrs)
        })
    }
}

fn same_origin(origin: &Url, url: &Url) -> bool {
    origin.origin() == url.origin()
}

#[test]
fn playback_exception_matches_only_the_configured_origin() {
    let origin = Url::parse("https://example.test:8888").unwrap();
    for (request, approved) in [
        ("https://example.test:8888/audio", true),
        ("https://example.test:8889/audio", false),
        ("http://example.test:8888/audio", false),
        ("https://cdn.example.test:8888/audio", false),
    ] {
        assert_eq!(
            same_origin(&origin, &Url::parse(request).unwrap()),
            approved
        );
    }
}
