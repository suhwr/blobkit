//! Router and resilience tests (Namespace, Capability, Weighted, Failover, CircuitBreaker,
//! Tiered, Fleet, and CLM-010 permanent-error immunity under FaultDriver).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use blobkit::provider::memory::{Config as MemConfig, MemoryDriver};
use blobkit::testutil::{FaultConfig, FaultDriver};
use blobkit::{
    CapabilityRouter, CircuitBreakerConfig, CircuitBreakerRouter, CircuitState, Client, Clock,
    Driver, Error, FailoverConfig, FailoverRouter, FleetCircuitSpec, FleetConfig,
    FleetProviderSpec, FleetRoutingConfig, Kind, ManualClock, NamespaceRouter, Operation,
    PutOptions, RouteContext, Router, RoutingStrategy, SecretString, Tier, TierTarget,
    TieredRouter, WeightedRouter, WeightedTarget, build_fleet_router,
};

fn mem(name: &str) -> Arc<dyn Driver> {
    Arc::new(MemoryDriver::new(MemConfig {
        name: name.into(),
        ..MemConfig::default()
    }))
}

#[test]
fn namespace_capability_and_weighted_routers() {
    // Namespace longest prefix
    let d_def = mem("default");
    let d_av = mem("avatars-drv");
    let d_bot = mem("bots-drv");
    let nr = NamespaceRouter::new(Some(d_def));
    nr.register("avatars", d_av);
    nr.register("avatars/bots", d_bot);

    let sel1 = nr
        .select(&RouteContext {
            op: Operation::Put,
            namespace: "avatars/bots/v2".into(),
            ..RouteContext::new(Operation::Put)
        })
        .unwrap();
    assert_eq!(sel1.name(), "bots-drv");

    let sel2 = nr
        .select(&RouteContext {
            op: Operation::Put,
            namespace: "avatars/u1".into(),
            ..RouteContext::new(Operation::Put)
        })
        .unwrap();
    assert_eq!(sel2.name(), "avatars-drv");

    let sel3 = nr
        .select(&RouteContext {
            op: Operation::Put,
            namespace: "other".into(),
            ..RouteContext::new(Operation::Put)
        })
        .unwrap();
    assert_eq!(sel3.name(), "default");

    // CapabilityRouter rejects presign on MemoryDriver
    let cr = CapabilityRouter::new(vec![mem("m1")]);
    assert_eq!(
        cr.select(&RouteContext::new(Operation::PresignGet))
            .err()
            .unwrap()
            .kind,
        Kind::UnsupportedOperation
    );
    assert_eq!(
        cr.select(&RouteContext::new(Operation::Copy))
            .unwrap()
            .name(),
        "m1"
    );

    // WeightedRouter exact proportional distribution (3:1 over 40 selections)
    let wr = WeightedRouter::new(vec![
        WeightedTarget {
            driver: mem("a"),
            weight: 3,
        },
        WeightedTarget {
            driver: mem("b"),
            weight: 1,
        },
    ])
    .unwrap();
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for _ in 0..40 {
        let d = wr.select(&RouteContext::new(Operation::Put)).unwrap();
        *counts.entry(d.name().to_owned()).or_insert(0) += 1;
    }
    assert_eq!(counts.get("a"), Some(&30));
    assert_eq!(counts.get("b"), Some(&10));
}

#[tokio::test]
async fn failover_and_circuit_breaker_respect_permanent_vs_transient_clm010() {
    let p = mem("primary");
    let s = mem("secondary");

    // FailoverRouter
    let fr = FailoverRouter::new(FailoverConfig {
        primary: Arc::clone(&p),
        secondary: Some(Arc::clone(&s)),
        max_consecutive_failures: 2,
        cooldown: Duration::from_millis(30),
    });
    // Permanent errors NEVER trip failover
    for _ in 0..10 {
        fr.report_failure("primary", &Error::from(Kind::ObjectNotFound));
        fr.report_failure("primary", &Error::from(Kind::InvalidKey));
    }
    assert_eq!(
        fr.select(&RouteContext::new(Operation::Get)).unwrap().name(),
        "primary"
    );

    // 2 transient errors trip failover to secondary
    fr.report_failure("primary", &Error::from(Kind::ProviderUnavailable));
    fr.report_failure("primary", &Error::from(Kind::RateLimited));
    assert_eq!(
        fr.select(&RouteContext::new(Operation::Get)).unwrap().name(),
        "secondary"
    );

    // After cooldown, canary probes primary again
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        fr.select(&RouteContext::new(Operation::Get)).unwrap().name(),
        "primary"
    );

    // CircuitBreakerRouter 3-state transitions with deterministic injectable ManualClock
    let clock = Arc::new(ManualClock::new());
    let cb = CircuitBreakerRouter::new(CircuitBreakerConfig {
        primary: Arc::clone(&p),
        fallback: Some(Arc::clone(&s)),
        failure_threshold: 2,
        success_threshold: 2,
        cooldown: Duration::from_secs(30),
        clock: Some(Arc::clone(&clock) as Arc<dyn Clock>),
    });
    assert_eq!(cb.state(), CircuitState::Closed);
    cb.report_failure("primary", &Error::from(Kind::ObjectNotFound));
    cb.report_failure("primary", &Error::from(Kind::SecurityViolation));
    assert_eq!(cb.state(), CircuitState::Closed);

    // CLM-010 + QuotaExceeded transient classification: QuotaExceeded DOES trip breaker
    cb.report_failure("primary", &Error::from(Kind::ProviderUnavailable));
    cb.report_failure("primary", &Error::from(Kind::QuotaExceeded));
    assert_eq!(cb.state(), CircuitState::Open);
    assert_eq!(
        cb.select(&RouteContext::new(Operation::Put)).unwrap().name(),
        "secondary"
    );

    // Advance ManualClock past cooldown deterministically (no sleep!)
    clock.advance(Duration::from_secs(31));
    assert_eq!(
        cb.select(&RouteContext::new(Operation::Put)).unwrap().name(),
        "primary"
    );
    assert_eq!(cb.state(), CircuitState::HalfOpen);
    // While probe is in-flight, concurrent request routes to fallback
    assert_eq!(
        cb.select(&RouteContext::new(Operation::Put)).unwrap().name(),
        "secondary"
    );
    cb.report_success("primary");
    assert_eq!(cb.state(), CircuitState::HalfOpen);
    cb.report_success("primary");
    assert_eq!(cb.state(), CircuitState::Closed);

    // Declarative FleetConfig validation with SecretString credentials
    let fcfg = FleetConfig {
        providers: vec![FleetProviderSpec {
            name: "primary".into(),
            kind: "s3".into(),
            endpoint: "https://s3.example.com".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            root_dir: String::new(),
            access_key: Some("AKIAEXAMPLE".into()),
            secret_key: Some(SecretString::new("super-secret-fleet")),
            bearer_token: None,
            options: BTreeMap::new(),
        }],
        routing: FleetRoutingConfig {
            strategy: RoutingStrategy::Fixed,
            default_provider: "primary".into(),
            ..FleetRoutingConfig::default()
        },
    };
    fcfg.validate().unwrap();
    assert!(!format!("{fcfg:?}").contains("super-secret-fleet"));
}

#[tokio::test]
async fn tiered_router_cascades_and_fleet_builder_integrates_with_client() {
    let t1_a = mem("r2-a");
    let t2_a = mem("s3-backup");
    let tr = TieredRouter::new(vec![
        Tier {
            name: "tier1".into(),
            targets: vec![TierTarget {
                driver: t1_a,
                weight: 1,
                max_failures: 1,
                cooldown: Duration::from_secs(60),
            }],
        },
        Tier {
            name: "tier2".into(),
            targets: vec![TierTarget {
                driver: t2_a,
                weight: 1,
                max_failures: 2,
                cooldown: Duration::from_secs(60),
            }],
        },
    ])
    .unwrap();

    assert_eq!(
        tr.select(&RouteContext::new(Operation::Put)).unwrap().name(),
        "r2-a"
    );
    tr.report_failure("r2-a", &Error::from(Kind::RateLimited));
    assert_eq!(
        tr.select(&RouteContext::new(Operation::Put)).unwrap().name(),
        "s3-backup"
    );

    // Fleet builder + FaultDriver end-to-end with Client
    let primary_fault = Arc::new(FaultDriver::new(
        MemoryDriver::new(MemConfig {
            name: "p1".into(),
            ..MemConfig::default()
        }),
        FaultConfig {
            put_err: Some(Error::from(Kind::ProviderUnavailable)),
            ..FaultConfig::default()
        },
    ));
    let fallback = mem("fb1");
    let mut drivers: HashMap<String, Arc<dyn Driver>> = HashMap::new();
    drivers.insert("p1".into(), primary_fault);
    drivers.insert("fb1".into(), fallback);

    let cfg = FleetRoutingConfig {
        strategy: RoutingStrategy::CircuitBreaker,
        circuit_breaker: Some(FleetCircuitSpec {
            primary: "p1".into(),
            fallback: Some("fb1".into()),
            failure_threshold: 1,
            success_threshold: 1,
            cooldown_secs: 60,
        }),
        ..FleetRoutingConfig::default()
    };
    let router = build_fleet_router(&cfg, &drivers).unwrap();
    let client = Client::builder().router(router).build().unwrap();

    // First put hits p1 and trips circuit
    assert!(
        client
            .put_bytes(b"a".to_vec(), PutOptions { key: "k1.txt".into(), ..PutOptions::default() })
            .await
            .is_err()
    );
    // Second put automatically falls over to fb1 and succeeds!
    let ok = client
        .put_bytes(b"b".to_vec(), PutOptions { key: "k2.txt".into(), ..PutOptions::default() })
        .await
        .unwrap();
    assert_eq!(ok.provider, "fb1");
}
