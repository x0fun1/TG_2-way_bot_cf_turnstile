use super::*;
use proptest::prelude::*;

#[derive(Clone)]
struct Session {
    code: String,
    purpose: VerificationPurpose,
    passed: bool,
    expired: bool,
}

#[derive(Default)]
struct Model {
    verified: bool,
    banned: Option<bool>,
    strikes: i64,
    thread: Option<i64>,
    session: Option<Session>,
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn verification_and_moderation_match_state_machine(
        operations in prop::collection::vec((0u8..18, 0usize..3, any::<bool>(), any::<bool>()), 1..60),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let file = directory.path().join("model.db");
            let mut db = connect(file.to_str().unwrap()).await.unwrap();
            let mut users: Vec<Model> = (0..3).map(|_| Model::default()).collect();
            for id in 1..=3 {
                upsert_user(&db, id, None, "Example", None, None).await.unwrap();
            }
            for (step, &(operation, index, admission, unblock)) in operations.iter().enumerate() {
                let id = index as i64 + 1;
                if operation <= 1 {
                    for model in &mut users {
                        if model.session.as_ref().is_some_and(|session| session.expired) {
                            model.session = None;
                        }
                    }
                }
                let model = &mut users[index];
                match operation {
                    0 | 1 => {
                        let purpose = if operation == 0 { VerificationPurpose::Admission } else { VerificationPurpose::Unblock };
                        let code = issue_verification(&db, id, purpose, 300).await.unwrap();
                        if let Some(previous) = &model.session {
                            if previous.purpose == purpose {
                                assert_eq!(code, previous.code);
                            } else {
                                assert_ne!(code, previous.code);
                            }
                        }
                        if model.session.as_ref().is_none_or(|session| session.purpose != purpose) {
                            model.session = Some(Session { code, purpose, passed: false, expired: false });
                        }
                    }
                    2 => {
                        if let Some(session) = &mut model.session {
                            let expected = !session.expired && !session.passed;
                            assert_eq!(mark_browser_verified(&db, &session.code).await.unwrap(), expected);
                            session.passed |= expected;
                        }
                    }
                    3 | 4 => {
                        if let Some(session) = model.session.clone() {
                            let enabled = match session.purpose {
                                VerificationPurpose::Admission => admission,
                                VerificationPurpose::Unblock => unblock,
                            };
                            let consumes = operation == 3 && session.passed && !session.expired && enabled;
                            let accepted = consumes && match session.purpose {
                                VerificationPurpose::Admission => model.banned.is_none(),
                                VerificationPurpose::Unblock => model.banned == Some(false),
                            };
                            let actor = if operation == 3 { id } else { id % 3 + 1 };
                            assert_eq!(finish_verification(&db, actor, &session.code, admission, unblock).await.unwrap(), accepted.then_some(session.purpose));
                            if accepted {
                                match session.purpose {
                                    VerificationPurpose::Admission => model.verified = true,
                                    VerificationPurpose::Unblock => { model.banned = None; model.strikes = 0; }
                                }
                            }
                            if consumes { model.session = None; }
                        }
                    }
                    5 | 6 | 15 => {
                        let permanent = operation != 5;
                        if operation == 15 {
                            rate_limit_ban(&db, id, 99).await.unwrap();
                            model.strikes = 99;
                        } else {
                            blacklist(&db, id, "model", 99, permanent).await.unwrap();
                            model.strikes += 1;
                        }
                        model.banned = Some(permanent);
                        model.session = None;
                    }
                    7 => {
                        let expected = model.banned.is_none();
                        assert_eq!(set_card_blacklist(&db, id, 99, true).await.unwrap(), expected);
                        if expected {
                            model.banned = Some(true);
                            model.strikes += 1;
                            model.session = None;
                        }
                    }
                    8 | 9 => {
                        let changed = model.banned.is_some();
                        if operation == 8 {
                            assert_eq!(set_card_blacklist(&db, id, 99, false).await.unwrap(), changed);
                        } else {
                            unblacklist(&db, id).await.unwrap();
                        }
                        if changed || operation == 9 {
                            model.banned = None;
                            model.strikes = 0;
                            model.session = None;
                        }
                    }
                    10 => {
                        sqlx::query("UPDATE turnstile_sessions SET expires_at=0 WHERE user_id=?").bind(id).execute(&db).await.unwrap();
                        if let Some(session) = &mut model.session { session.expired = true; }
                    }
                    11 => {
                        if let Some(session) = &model.session {
                            sqlx::query("UPDATE turnstile_sessions SET next_submit_at=0 WHERE user_id=?").bind(id).execute(&db).await.unwrap();
                            let (first, second) = tokio::join!(reserve_verification_submit(&db, &session.code), reserve_verification_submit(&db, &session.code));
                            assert_eq!(usize::from(first.unwrap()) + usize::from(second.unwrap()), usize::from(!session.expired && !session.passed));
                        }
                    }
                    12 => {
                        let supplied_thread = if admission { model.thread.unwrap_or(100) } else { -1 };
                        let changed = model.thread == Some(supplied_thread);
                        assert_eq!(reset_deleted_topic(&db, id, supplied_thread).await.unwrap(), changed);
                        if changed { model.thread = None; model.verified = false; model.session = None; }
                    }
                    13 => {
                        let thread = 100 + id;
                        let expected = model.thread.is_none();
                        assert_eq!(assign_thread(&db, id, thread).await.unwrap(), expected);
                        if expected { model.thread = Some(thread); }
                    }
                    14 => {
                        db.close().await;
                        db = connect(file.to_str().unwrap()).await.unwrap();
                    }
                    16 => {
                        upsert_user(&db, id, admission.then_some("example"), "名字 🦀", None, Some("zh")).await.unwrap();
                    }
                    17 => {
                        sqlx::query("DELETE FROM users WHERE user_id=?").bind(id).execute(&db).await.unwrap();
                        upsert_user(&db, id, None, "Recreated", None, None).await.unwrap();
                        *model = Model::default();
                    }
                    _ => unreachable!(),
                }
                for (index, model) in users.iter().enumerate() {
                    let id = index as i64 + 1;
                    let user = get_user(&db, id).await.unwrap().unwrap();
                    assert_eq!((user.is_verified, user.thread_id), (model.verified, model.thread), "step {step}, op {operation}");
                    assert_eq!(blacklist_status(&db, id).await.unwrap().map(|ban| ban.0), model.banned);
                    let flags: (bool, i64) = sqlx::query_as("SELECT is_blacklisted,blacklist_strikes FROM users WHERE user_id=?").bind(id).fetch_one(&db).await.unwrap();
                    assert_eq!(flags, (model.banned.is_some(), model.strikes));
                    if let Some(session) = &model.session {
                        assert_eq!(browser_verification(&db, &session.code).await.unwrap(), (!session.expired).then_some(session.passed));
                    } else {
                        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM turnstile_sessions WHERE user_id=?").bind(id).fetch_one(&db).await.unwrap(), 0);
                    }
                }
            }
            db.close().await;
        });
    }

    #[test]
    fn mapping_batches_are_atomic_idempotent_and_never_reassign_endpoints(
        batches in prop::collection::vec(prop::collection::vec((1i32..8, 1i32..8, any::<bool>(), 0u8..5), 0..12), 1..12),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let file = directory.path().join("mappings.db");
            let db = connect(file.to_str().unwrap()).await.unwrap();
            upsert_user(&db, 1, None, "Example", None, None).await.unwrap();
            assert!(assign_thread(&db, 1, 10).await.unwrap());
            let mut expected: Vec<Mapping> = Vec::new();
            for batch in batches {
                let mappings: Vec<_> = batch.into_iter().map(|(source, target, admin, kind)| Mapping {
                    user_id: if kind == 2 { 2 } else { 1 },
                    user_chat_id: 1,
                    user_message_id: source,
                    admin_chat_id: -100,
                    admin_message_id: target,
                    thread_id: if kind == 0 { 11 } else { 10 },
                    origin_side: if kind == 1 { "invalid" } else if admin { "admin" } else { "user" }.into(),
                }).collect();
                let mut candidate = expected.clone();
                let mut valid = true;
                for mapping in &mappings {
                    if mapping.user_id != 1 || mapping.thread_id != 10 || mapping.origin_side == "invalid" {
                        valid = false;
                    }
                    if let Some(existing) = candidate.iter().find(|existing| existing.user_message_id == mapping.user_message_id || existing.admin_message_id == mapping.admin_message_id) {
                        valid &= existing == mapping;
                    } else {
                        candidate.push(mapping.clone());
                    }
                }
                assert_eq!(save_mappings(&db, &mappings).await.is_ok(), valid);
                if valid { expected = candidate; }
                let rows = sqlx::query_as::<_, (i64, i64, i32, i64, i32, i64, String)>("SELECT user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side FROM message_mappings ORDER BY user_message_id").fetch_all(&db).await.unwrap();
                let actual: Vec<_> = rows.into_iter().map(mapping_from_tuple).collect();
                expected.sort_by_key(|mapping| mapping.user_message_id);
                assert_eq!(actual, expected);
                assert!(mappings_persisted(&db, &expected).await.unwrap());
            }
            db.close().await;
            let db = connect(file.to_str().unwrap()).await.unwrap();
            assert!(mappings_persisted(&db, &expected).await.unwrap());
            db.close().await;
        });
    }

    #[test]
    fn arbitrary_profiles_preserve_verification_and_topic(
        first in ".{0,50}", last in prop::option::of(".{0,50}"), username in prop::option::of("[a-zA-Z0-9_]{1,32}"),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let db = connect(directory.path().join("profile.db").to_str().unwrap()).await.unwrap();
            upsert_user(&db, 42, None, "Example", None, None).await.unwrap();
            set_verified(&db, 42, true).await.unwrap();
            assign_thread(&db, 42, 100).await.unwrap();
            let user = upsert_user(&db, 42, username.as_deref(), &first, last.as_deref(), None).await.unwrap();
            assert_eq!((user.first_name, user.last_name, user.username), (first, last, username));
            assert!(user.is_verified);
            assert_eq!(user.thread_id, Some(100));
            db.close().await;
        });
    }

    #[test]
    fn pagination_offsets_never_wrap(page in any::<usize>(), per_page in 1i64..1000) {
        let expected = ((page.saturating_sub(1) as u128) * per_page as u128).min(i64::MAX as u128) as i64;
        prop_assert_eq!(page_offset(page, per_page).unwrap(), expected);
    }

    #[test]
    fn legacy_blacklist_flags_are_reconciled(records in prop::collection::vec((any::<bool>(), any::<bool>()), 1..20)) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let file = directory.path().join("flags.db");
            let db = connect(file.to_str().unwrap()).await.unwrap();
            for (index, &(flag, banned)) in records.iter().enumerate() {
                let id = index as i64 + 1;
                upsert_user(&db, id, None, "Legacy", None, None).await.unwrap();
                if banned { blacklist(&db, id, "legacy", 99, false).await.unwrap(); }
                sqlx::query("UPDATE users SET is_blacklisted=? WHERE user_id=?").bind(flag).bind(id).execute(&db).await.unwrap();
            }
            db.close().await;
            let db = connect(file.to_str().unwrap()).await.unwrap();
            for (index, &(_, banned)) in records.iter().enumerate() {
                let id = index as i64 + 1;
                let flag: bool = sqlx::query_scalar("SELECT is_blacklisted FROM users WHERE user_id=?").bind(id).fetch_one(&db).await.unwrap();
                assert_eq!(flag, banned);
                assert_eq!(blacklist_status(&db, id).await.unwrap().is_some(), banned);
            }
            db.close().await;
        });
    }

    #[test]
    fn concurrent_confirmations_consume_a_session_once(
        user in 1i64..1_000_000,
        unblock in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let directory = tempfile::tempdir().unwrap();
                let db = connect(directory.path().join("concurrent.db").to_str().unwrap()).await.unwrap();
                upsert_user(&db, user, None, "Example", None, None).await.unwrap();
                let purpose = if unblock {
                    blacklist(&db, user, "temporary", 99, false).await.unwrap();
                    VerificationPurpose::Unblock
                } else {
                    VerificationPurpose::Admission
                };
                let code = issue_verification(&db, user, purpose, 300).await.unwrap();
                assert!(mark_browser_verified(&db, &code).await.unwrap());
                let (first, second) = tokio::join!(
                    finish_verification(&db, user, &code, true, true),
                    finish_verification(&db, user, &code, true, true),
                );
                let results = [first.unwrap(), second.unwrap()];
                assert_eq!(results.iter().filter(|result| **result == Some(purpose)).count(), 1);
                assert_eq!(browser_verification(&db, &code).await.unwrap(), None);
                assert_eq!(blacklist_status(&db, user).await.unwrap(), None);
                db.close().await;
            });
    }
}

#[tokio::test]
async fn counterexample_topic_ownership_is_not_globally_unique() {
    let directory = tempfile::tempdir().unwrap();
    let db = connect(
        directory
            .path()
            .join("duplicate-topics.db")
            .to_str()
            .unwrap(),
    )
    .await
    .unwrap();
    for user in [1, 2] {
        upsert_user(&db, user, None, "Example", None, None)
            .await
            .unwrap();
        assert!(assign_thread(&db, user, 10).await.unwrap());
    }
    let owners: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE thread_id=10")
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(
        owners, 2,
        "this is an executable witness to the documented limitation"
    );
    db.close().await;
}

#[tokio::test]
async fn mapping_conflict_rolls_back_every_chunk() {
    let directory = tempfile::tempdir().unwrap();
    let db = connect(directory.path().join("chunks.db").to_str().unwrap())
        .await
        .unwrap();
    upsert_user(&db, 1, None, "Example", None, None)
        .await
        .unwrap();
    assign_thread(&db, 1, 10).await.unwrap();
    let mappings: Vec<_> = (1..=300)
        .map(|id| Mapping {
            user_id: 1,
            user_chat_id: 1,
            user_message_id: id,
            admin_chat_id: -100,
            admin_message_id: id,
            thread_id: 10,
            origin_side: "user".into(),
        })
        .collect();
    let mut conflicting = mappings.clone();
    conflicting.push(Mapping {
        user_message_id: 301,
        ..mappings[0].clone()
    });
    assert!(save_mappings(&db, &conflicting).await.is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM message_mappings")
            .fetch_one(&db)
            .await
            .unwrap(),
        0
    );
    save_mappings(&db, &mappings).await.unwrap();
    save_mappings(&db, &mappings).await.unwrap();
    assert!(mappings_persisted(&db, &mappings).await.unwrap());
    sqlx::query("DELETE FROM users WHERE user_id=1")
        .execute(&db)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM message_mappings")
            .fetch_one(&db)
            .await
            .unwrap(),
        0
    );
    db.close().await;
}

#[tokio::test]
async fn exhaustive_verification_transition_table() {
    let directory = tempfile::tempdir().unwrap();
    let db = connect(directory.path().join("truth-table.db").to_str().unwrap())
        .await
        .unwrap();
    let mut id = 0;
    for verified in [false, true] {
        for ban in [None, Some(false), Some(true)] {
            for purpose in [VerificationPurpose::Admission, VerificationPurpose::Unblock] {
                for passed in [false, true] {
                    for expired in [false, true] {
                        for owner in [false, true] {
                            for admission in [false, true] {
                                for unblock in [false, true] {
                                    id += 1;
                                    upsert_user(&db, id, None, "Example", None, None)
                                        .await
                                        .unwrap();
                                    set_verified(&db, id, verified).await.unwrap();
                                    if let Some(permanent) = ban {
                                        blacklist(&db, id, "table", 99, permanent).await.unwrap();
                                    }
                                    let code =
                                        issue_verification(&db, id, purpose, 300).await.unwrap();
                                    sqlx::query("UPDATE turnstile_sessions SET passed=?,expires_at=? WHERE user_id=?")
                                        .bind(passed).bind(if expired { 0i64 } else { 4_000_000_000 }).bind(id).execute(&db).await.unwrap();
                                    let enabled = match purpose {
                                        VerificationPurpose::Admission => admission,
                                        VerificationPurpose::Unblock => unblock,
                                    };
                                    let consumes = owner && passed && !expired && enabled;
                                    let accepted = consumes
                                        && match purpose {
                                            VerificationPurpose::Admission => ban.is_none(),
                                            VerificationPurpose::Unblock => ban == Some(false),
                                        };
                                    let actor = if owner { id } else { -1 };
                                    assert_eq!(
                                        finish_verification(&db, actor, &code, admission, unblock)
                                            .await
                                            .unwrap(),
                                        accepted.then_some(purpose)
                                    );
                                    let user = get_user(&db, id).await.unwrap().unwrap();
                                    assert_eq!(
                                        user.is_verified,
                                        verified
                                            || (accepted
                                                && purpose == VerificationPurpose::Admission)
                                    );
                                    assert_eq!(
                                        blacklist_status(&db, id)
                                            .await
                                            .unwrap()
                                            .map(|status| status.0),
                                        if accepted && purpose == VerificationPurpose::Unblock {
                                            None
                                        } else {
                                            ban
                                        }
                                    );
                                    assert_eq!(
                                        browser_verification(&db, &code).await.unwrap(),
                                        if consumes || expired {
                                            None
                                        } else {
                                            Some(passed)
                                        }
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    assert_eq!(id, 384);
    db.close().await;
}
