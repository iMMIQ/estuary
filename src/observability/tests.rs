use super::*;

#[test]
fn final_outcomes_are_independent_of_logging_and_http_success() {
    let hub = Observability::new();
    for (upstream, status, delivered, streaming) in [
        (Some(Outcome::Success), 200, true, true),
        (Some(Outcome::Failed), 200, true, true),
        (None, 200, false, true),
        (None, 200, true, true),
        (None, 400, true, false),
    ] {
        let observation = hub.begin();
        observation.model("m");
        observation.assign("node", 1);
        observation.headers(status, streaming);
        if let Some(outcome) = upstream {
            observation.upstream(
                outcome,
                crate::inference_stats::Usage {
                    output_tokens: Some(2),
                    ..Default::default()
                },
                None,
                1,
                None,
            );
        }
        let mut delivery = Delivery::new(observation);
        delivery.complete = delivered;
        drop(delivery);
    }
    let snapshot = hub.snapshot("model", "m", 300);
    assert_eq!(snapshot.fleet.total.started, 5);
    assert_eq!(snapshot.fleet.total.success, 1);
    assert_eq!(snapshot.fleet.total.failed, 2);
    assert_eq!(snapshot.fleet.total.failed_client, 1);
    assert_eq!(snapshot.fleet.total.failed_upstream, 1);
    assert_eq!(snapshot.fleet.total.failed_overloaded, 0);
    assert_eq!(snapshot.fleet.total.cancelled, 1);
    assert_eq!(snapshot.fleet.total.unknown, 1);
    assert_eq!(snapshot.selected.unwrap().total.started, 5);
    assert_eq!(snapshot.fleet.latency["duration"].samples, 5);
    assert_eq!(snapshot.fleet.usage_coverage, Some(0.4));
}

#[test]
fn cancelled_before_headers_and_retried_requests_count_once() {
    let hub = Observability::new();
    drop(Delivery::new(hub.begin()));
    let observation = hub.begin();
    observation.model("m");
    observation.assign("old", 1);
    observation.retry();
    observation.assign("new", 2);
    observation.headers(200, false);
    let mut delivery = Delivery::new(observation);
    delivery.complete = true;
    drop(delivery);
    let snapshot = hub.snapshot("fleet", "", 300);
    assert_eq!(snapshot.fleet.total.started, 2);
    assert_eq!(snapshot.fleet.total.completed(), 2);
    assert_eq!(snapshot.fleet.total.retries, 1);
    assert_eq!(
        snapshot
            .nodes
            .iter()
            .find(|node| node.id == "old")
            .unwrap()
            .total
            .failed,
        1
    );
    assert_eq!(snapshot.models[0].total.completed(), 1);
}

#[test]
fn histories_and_dimensions_remain_bounded() {
    let hub = Observability::new();
    for index in 0..200 {
        let observation = hub.begin();
        observation.model(&format!("model-{index}"));
        observation.headers(200, false);
        let mut delivery = Delivery::new(observation);
        delivery.complete = true;
        drop(delivery);
    }
    let mut fleet = hub.fleet.lock();
    for tick in 1..4000 {
        fleet.sample(f64::from(tick), u64::try_from(tick).unwrap() * 1000);
    }
    assert!(fleet.history_short.points.len() <= 60);
    assert!(fleet.history_medium.points.len() <= 180);
    assert!(fleet.history_long.points.len() <= 240);
    drop(fleet);
    let snapshot = hub.snapshot("fleet", "", 300);
    assert_eq!(snapshot.models.len(), MAX_SCOPES_PER_KIND);
    assert!(snapshot.limited_events > 0);
    assert_eq!(snapshot.fleet.total.success, 200);
    assert!(snapshot.fleet.cache_hit_ratio.is_none());
}

#[test]
fn merged_percentiles_weight_observations_and_metrics_escape_labels() {
    let hub = Observability::new();
    for index in 0..100 {
        hub.record(
            Some("model\"\n\\"),
            None,
            true,
            Counts {
                success: 1,
                ..Counts::default()
            },
            [Some(if index == 99 { 10.0 } else { 0.1 }); LATENCY_COUNT],
        );
    }
    let snapshot = hub.snapshot("fleet", "", 300);
    assert!(snapshot.fleet.latency["ttft"].p95.unwrap() < 0.2);
    assert!(snapshot.fleet.latency["ttft"].p99.unwrap() < 0.2);
    let scheduler =
        crate::scheduler::Scheduler::new(Vec::new(), crate::config::RoutingConfig::default());
    let encoded = crate::metrics::Metrics::new()
        .encode(&scheduler, Some(&hub), None)
        .unwrap();
    assert!(encoded.contains("model\\\"\\n\\\\"));
    assert_eq!(encoded.matches("# EOF").count(), 1);
    assert!(encoded.contains("estuary_gateway_success_total{scope=\"fleet\",name=\"\"} 100"));
}

#[test]
fn node_replacement_ignores_old_completions_but_keeps_fleet_results() {
    let hub = Observability::new();
    let old = hub.begin();
    old.assign("node", 1);
    let new = hub.begin();
    new.assign("node", 2);
    for observation in [new, old] {
        observation.headers(200, false);
        let mut delivery = Delivery::new(observation);
        delivery.complete = true;
    }
    let snapshot = hub.snapshot("node", "node", 300);
    assert_eq!(snapshot.fleet.total.success, 2);
    let node = snapshot.selected.unwrap();
    assert_eq!(node.instance, Some(2));
    assert_eq!(node.total.started, 1);
    assert_eq!(node.total.success, 1);
    assert_eq!(node.pressure.active, 0);
}

#[test]
fn embeddings_do_not_lower_output_coverage_and_cache_denominators_are_paired() {
    let hub = Observability::new();
    for (generating, usage) in [
        (
            false,
            crate::inference_stats::Usage {
                input_tokens: Some(900),
                ..Default::default()
            },
        ),
        (
            true,
            crate::inference_stats::Usage {
                input_tokens: Some(100),
                output_tokens: Some(10),
                cached_tokens: Some(75),
                ..Default::default()
            },
        ),
        (
            true,
            crate::inference_stats::Usage {
                input_tokens: Some(900),
                output_tokens: Some(10),
                ..Default::default()
            },
        ),
    ] {
        let observation = hub.begin();
        if !generating {
            observation.non_generating();
        }
        observation.headers(200, false);
        observation.upstream(Outcome::Success, usage, None, 1, None);
        let mut delivery = Delivery::new(observation);
        delivery.complete = true;
    }
    let scope = hub.snapshot("fleet", "", 300).fleet;
    assert_eq!(scope.usage_coverage, Some(1.0));
    assert_eq!(scope.window.generation_requests, 2);
    assert_eq!(scope.cache_hit_ratio, Some(0.75));
}

#[test]
fn short_requests_preserve_peak_inflight_and_missing_usage_stays_unknown() {
    let hub = Observability::new();
    let deliveries = (0..4)
        .map(|_| Delivery::new(hub.begin()))
        .collect::<Vec<_>>();
    drop(deliveries);
    let mut fleet = hub.fleet.lock();
    fleet.sample(1.0, 1000);
    assert_eq!(fleet.pressure.active, 0);
    assert_eq!(fleet.history_medium.points.back().unwrap().peaks.active, 4);
    assert_eq!(fleet.history_short.points.back().unwrap().peaks.active, 4);
    assert_eq!(fleet.rates.output.raw, None);
    fleet.sample(2.0, 2000);
    assert_eq!(fleet.history_medium.points.back().unwrap().peaks.active, 4);
}

#[test]
fn first_burst_uses_the_known_zero_baseline_for_new_scopes() {
    let mut fleet = Series::new(0.0);
    fleet.sample(0.1, 100);
    let mut model = Series::new(0.1);
    let burst = Counts {
        started: 100,
        success: 100,
        ..Counts::default()
    };
    fleet.record(0, burst, [None; LATENCY_COUNT]);
    model.record(0, burst, [None; LATENCY_COUNT]);
    fleet.sample(1.0, 1000);
    model.sample(1.0, 1000);
    assert_eq!(
        fleet.rates.completed.smoothed,
        model.rates.completed.smoothed
    );
    assert!(model.rates.completed.smoothed.unwrap() < model.rates.completed.raw.unwrap() / 10.0);
}

#[test]
fn retry_without_reassignment_does_not_double_count_previous_node() {
    let hub = Observability::new();
    let failed_retry = hub.begin();
    failed_retry.model("m");
    failed_retry.assign("node-a", 1);
    failed_retry.retry();
    failed_retry.headers(503, false);
    let mut delivery = Delivery::new(failed_retry);
    delivery.complete = true;
    drop(delivery);

    let after_retry = hub.snapshot("node", "node-a", 300).selected.unwrap();
    assert_eq!(after_retry.total.started, 1);
    assert_eq!(after_retry.total.failed, 1);
    assert_eq!(after_retry.total.completed(), 1);
    assert_eq!(after_retry.pressure.active, 0);

    // Subsequent in-flight request on node-a must report active == 1 (no negative drift).
    let inflight = hub.begin();
    inflight.assign("node-a", 1);
    let _delivery = Delivery::new(inflight);
    let during_next = hub.snapshot("node", "node-a", 300).selected.unwrap();
    assert_eq!(during_next.total.started, 2);
    assert_eq!(during_next.total.completed(), 1);
    assert_eq!(during_next.pressure.active, 1);
}

#[test]
fn sync_and_retire_node_immediately_update_instance_and_retirement_state() {
    let hub = Observability::new();
    let config = crate::config::NodeConfig {
        id: "node-sync".to_owned(),
        base_url: "http://127.0.0.1:8000/v1".to_owned(),
        ..crate::config::NodeConfig::default()
    };
    let first = crate::node::Node::from_config(&config).unwrap();
    hub.sync_node(first.snapshot(), false);
    let initial = hub.snapshot("node", "node-sync", 300).selected.unwrap();
    assert_eq!(initial.instance, Some(first.instance_id()));
    assert!(!initial.retired);

    let second = crate::node::Node::from_config(&config).unwrap();
    hub.sync_node(second.snapshot(), false);
    let replaced = hub.snapshot("node", "node-sync", 300).selected.unwrap();
    assert_eq!(replaced.instance, Some(second.instance_id()));
    assert!(!replaced.retired);

    hub.retire_node("node-sync");
    let retired = hub.snapshot("node", "node-sync", 300).selected.unwrap();
    assert!(retired.retired);
}

#[test]
fn failure_kinds_tokenization_and_multi_resolution_windows_work() {
    let hub = Observability::new();
    let overloaded = hub.begin();
    overloaded.failure_kind(FailureKind::Overloaded);
    overloaded.headers(503, false);
    overloaded.tokenization(Duration::from_millis(12));
    drop(Delivery::new(overloaded));

    let client_err = hub.begin();
    client_err.headers(400, false);
    drop(Delivery::new(client_err));

    let minute_snap = hub.snapshot("fleet", "", 60);
    assert_eq!(minute_snap.step_seconds, 1);
    assert_eq!(minute_snap.retention_seconds, 60);
    assert_eq!(minute_snap.fleet.total.failed, 2);
    assert_eq!(minute_snap.fleet.total.failed_overloaded, 1);
    assert_eq!(minute_snap.fleet.total.failed_client, 1);
    assert_eq!(minute_snap.fleet.total.failed_upstream, 0);
    assert_eq!(minute_snap.fleet.latency["tokenization"].samples, 1);

    let hour_snap = hub.snapshot("fleet", "", 3600);
    assert_eq!(hour_snap.step_seconds, 15);
    assert_eq!(hour_snap.retention_seconds, 3600);
}
