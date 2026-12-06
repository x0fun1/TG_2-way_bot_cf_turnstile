use super::{
    tests::{test_message, test_state},
    *,
};
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State as HttpState},
    routing::post,
};
use proptest::prelude::*;
use serde_json::{Value, json};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn mapping_failures_remove_only_uncommitted_copies(
        committed in any::<bool>(),
        admin in any::<bool>(),
        count in 1i32..11,
        first_id in 1i32..1_000_000,
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let directory = tempfile::tempdir().unwrap();
                let mut state = test_state();
                state.db = database::connect(directory.path().join("copies.db").to_str().unwrap())
                    .await
                    .unwrap();
                database::upsert_user(&state.db, 1, None, "Example", None, None).await.unwrap();
                database::assign_thread(&state.db, 1, 10).await.unwrap();
                let mappings: Vec<_> = (first_id..first_id + count)
                    .map(|id| Mapping {
                        user_id: 1,
                        user_chat_id: 1,
                        user_message_id: id,
                        admin_chat_id: -100,
                        admin_message_id: id + 1_000_000,
                        thread_id: 10,
                        origin_side: if admin { "admin" } else { "user" }.into(),
                    })
                    .collect();
                if committed {
                    database::save_mappings(&state.db, &mappings).await.unwrap();
                }
                // A write error with already-present mappings models a lost commit acknowledgement.
                sqlx::query("CREATE TRIGGER reject_mapping BEFORE INSERT ON message_mappings BEGIN SELECT RAISE(FAIL,'injected mapping write failure'); END")
                    .execute(&state.db)
                    .await
                    .unwrap();
                let deleted = Arc::new(Mutex::new(Vec::<Value>::new()));
                let api = Router::new()
                    .route("/bot9000:fixture/{method}", post(record_deletion))
                    .with_state(deleted.clone());
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
                let server = tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
                let bot = Bot::new("9000:fixture").set_api_url(url);

                assert_eq!(persist_copies(&bot, &state, &mappings).await.is_ok(), committed);
                let expected: Vec<_> = if committed {
                    Vec::new()
                } else {
                    mappings.iter().map(|mapping| {
                        if admin {
                            json!({"chat_id": 1, "message_id": mapping.user_message_id})
                        } else {
                            json!({"chat_id": -100, "message_id": mapping.admin_message_id})
                        }
                    }).collect()
                };
                assert_eq!(*deleted.lock().unwrap(), expected);
                assert_eq!(database::mappings_persisted(&state.db, &mappings).await.unwrap(), committed);
                server.abort();
                state.db.close().await;
            });
    }

    #[test]
    fn buffered_album_edits_match_both_chat_and_message(
        id in 1i32..1_000_000,
        same_chat in any::<bool>(),
        same_message in any::<bool>(),
        text in ".{0,80}",
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let _guard = runtime.enter();
        let state = test_state();
        let mut original = test_message();
        original.id = MessageId(id);
        state.albums.lock().unwrap().groups.insert(
            (original.chat.id.0, "album".into()),
            AlbumBatch { items: vec![original.clone()], updated: Instant::now() },
        );
        let mut edited = original.clone();
        if !same_chat { edited.chat.id = ChatId(2); }
        if !same_message { edited.id = MessageId(id + 1); }
        let MessageKind::Common(common) = &mut edited.kind else { unreachable!() };
        common.media_kind = MediaKind::Text(teloxide::types::MediaText {
            text: text.clone(), entities: Vec::new(), link_preview_options: None,
        });

        prop_assert_eq!(replace_album_edit(&state, &edited), same_chat && same_message);
        let buffers = state.albums.lock().unwrap();
        let batch = &buffers.groups[&(1, "album".into())];
        prop_assert_eq!(batch.items.len(), 1);
        prop_assert_eq!(batch.items[0].id, original.id);
        let expected = if same_chat && same_message { text.as_str() } else { original.text().unwrap() };
        prop_assert_eq!(batch.items[0].text(), Some(expected));
    }

    #[test]
    fn media_edits_preserve_caption_flags_and_video_metadata(
        caption in ".{1,80}",
        above in any::<bool>(),
        spoiler in any::<bool>(),
        video in any::<bool>(),
        width in 1u16..4096,
        height in 1u16..4096,
        duration in 1u16..3600,
        start in 0u32..100,
    ) {
        let mut message = json!({
            "message_id": 1, "date": 1,
            "chat": {"id": 1, "type": "private", "first_name": "Example"},
            "caption": caption,
            "caption_entities": [{"type": "bold", "offset": 0, "length": caption.encode_utf16().count()}],
            "show_caption_above_media": above,
            "has_media_spoiler": spoiler,
        });
        let photo = json!({"file_id": "photo", "file_unique_id": "photo-unique", "width": width, "height": height});
        if video {
            message["video"] = json!({
                "file_id": "video", "file_unique_id": "video-unique", "width": width, "height": height,
                "duration": duration, "cover": [photo], "start_timestamp": start,
                "mime_type": "video/mp4",
            });
        } else {
            message["photo"] = json!([photo]);
        }
        let source: Message = serde_json::from_value(message).unwrap();
        let media = serde_json::to_value(editable_media(&source).unwrap()).unwrap();
        prop_assert_eq!(media["caption"].as_str(), Some(caption.as_str()));
        prop_assert_eq!(&media["caption_entities"], &serde_json::to_value(source.caption_entities().unwrap()).unwrap());
        prop_assert_eq!(media["show_caption_above_media"].as_bool().unwrap_or(false), above);
        prop_assert_eq!(media["has_spoiler"].as_bool().unwrap_or(false), spoiler);
        if video {
            prop_assert_eq!(&media["width"], &json!(width));
            prop_assert_eq!(&media["height"], &json!(height));
            prop_assert_eq!(&media["duration"], &json!(duration));
            prop_assert_eq!(&media["start_timestamp"], &json!(start));
            prop_assert_eq!(&media["cover"], &json!("photo"));
        }
    }

    #[test]
    fn page_navigation_keeps_callbacks_in_the_same_list(
        page in 0usize..1000,
        pages in 1usize..1000,
        users in any::<bool>(),
    ) {
        let list = if users { "users" } else { "blacklist" };
        let mut keyboard = Vec::new();
        add_page_navigation(&mut keyboard, list, page, pages);
        let actual: Vec<_> = keyboard.into_iter().flatten().map(|button| {
            let InlineKeyboardButtonKind::CallbackData(data) = button.kind else { unreachable!() };
            data
        }).collect();
        let mut expected = Vec::new();
        if page > 1 { expected.push(format!("panel:{list}:{}", page - 1)); }
        if page < pages { expected.push(format!("panel:{list}:{}", page + 1)); }
        expected.push("panel:menu".to_owned());
        prop_assert_eq!(actual, expected);
    }
}

async fn record_deletion(
    HttpState(deleted): HttpState<Arc<Mutex<Vec<Value>>>>,
    Path(method): Path<String>,
    body: Bytes,
) -> ([(axum::http::HeaderName, &'static str); 1], String) {
    assert!(method.eq_ignore_ascii_case("deletemessage"));
    deleted
        .lock()
        .unwrap()
        .push(serde_json::from_slice(&body).unwrap());
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        json!({"ok": true, "result": true}).to_string(),
    )
}
