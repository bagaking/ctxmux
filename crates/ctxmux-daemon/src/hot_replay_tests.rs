//! Real output-owner regressions; fleet size is a cost counterexample, not policy.
use super::*;

fn run(budget: &RetentionBudget, native: &NativeRuntimeOwner) -> Arc<Run> {
    let id = RunId::new();
    Run::new_native_for_owner_test_with_budget(
        id,
        NativeControlOwner::new_for_wait_test(id, native.owner_wake()),
        native.clone(),
        NativeWaitFailure::default(),
        budget.clone(),
    )
}

#[test]
fn empty_history_and_retired_high_water_do_not_amplify_reclamation() {
    let native = NativeRuntimeOwner::default();
    for population in [0, 256] {
        let budget = RetentionBudget::with_limit(64);
        let history: Vec<_> = (0..population).map(|_| run(&budget, &native)).collect();
        for value in &history {
            value.record_output(b"old".to_vec());
            assert_eq!(value.reclaim_output(3), 3);
            *mutex_lock(&value.state) = RunState::Exited {
                code: 0,
                signal: None,
            };
        }
        let quiet = run(&budget, &native);
        quiet.record_output(vec![b'q'; 64]);
        *mutex_lock(&quiet.state) = RunState::Exited {
            code: 0,
            signal: None,
        };
        let busy = run(&budget, &native);
        let before = budget.ranked_candidates();
        busy.record_output(vec![b'b'; 32]);
        assert_eq!(
            budget.ranked_candidates() - before,
            2,
            "only the two payload owners are ranked"
        );
        assert_eq!(
            quiet.output.snapshot().retained_bytes,
            32,
            "terminal history still participates"
        );
        assert_eq!(busy.output.snapshot().retained_bytes, 32);
        assert_eq!(budget.retained_total(), 64);
        assert_eq!(budget.participant_count(), 2);
        assert_eq!(budget.available_for_read(busy.id, 32, 0), 32);
        let retained = quiet.lock_owner(&quiet.output).replay(32);
        assert_eq!(retained.first_available_byte, 32);
        assert_eq!(retained.latest_output_bytes, 64);
        assert_eq!(
            retained
                .chunks
                .iter()
                .flat_map(|c| c.data.clone())
                .collect::<Vec<_>>(),
            vec![b'q'; 32]
        );
        drop((quiet, busy, history));
        assert_eq!(budget.retained_total(), 0);
        assert_eq!(budget.participant_count(), 0);
    }
}

#[test]
fn emptied_original_owner_rejoins_on_its_next_output() {
    let native = NativeRuntimeOwner::default();
    let budget = RetentionBudget::with_limit(8);
    let original = run(&budget, &native);
    let id = original.id;
    assert_eq!(budget.participant_count(), 0);
    original.record_output(b"original".to_vec());
    assert_eq!(budget.participant_count(), 1);
    assert_eq!(original.reclaim_output(8), 8);
    assert_eq!(budget.participant_count(), 0);
    original.record_output(b"next".to_vec());
    assert_eq!(original.id, id);
    assert_eq!(
        budget.participant_count(),
        1,
        "a cleared owner is not permanently forgotten"
    );
    let neighbor = run(&budget, &native);
    neighbor.record_output(b"neighbor".to_vec());
    assert_eq!(budget.retained_total(), 8);
    assert_eq!(original.output.snapshot().retained_bytes, 0);
    assert_eq!(original.output.snapshot().latest_output_bytes, 12);
    assert_eq!(budget.participant_count(), 1);
    let weak = Arc::downgrade(&neighbor);
    drop(neighbor);
    assert!(
        weak.upgrade().is_none(),
        "the participant index never owns the Run"
    );
    assert_eq!(budget.participant_count(), 0);
    assert_eq!(budget.retained_total(), 0);
}

#[test]
fn ranking_uses_published_facts_without_touching_a_busy_terminal() {
    let native = NativeRuntimeOwner::default();
    let budget = RetentionBudget::with_limit(64);
    let original = run(&budget, &native);
    original.record_output(b"known".to_vec());
    let _held = original.lock_owner(&original.output);
    assert_eq!(original.retained_output_bytes(), Some(5));
    assert!(
        !original.output_deferrals.output.load(Ordering::Acquire),
        "a size observation must not create an owner wake dependency"
    );
}
